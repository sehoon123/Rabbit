from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import logging
import os
import re
import shutil
import stat
import sys
import tarfile
import tempfile
import time
import uuid
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from docker.errors import APIError, DockerException, NotFound

LOG = logging.getLogger(__name__)

CONTAINER_SESSION_ROOT = "/cairn/local-sessions"
ARCHIVE_ROOT_ENV = "CAIRN_PI_SESSION_ROOT"
DEFAULT_ARCHIVE_ROOT = "/cairn/sessions"

# One shared validator for PiDriver, export, and the server viewer.
# Leading dots are rejected so hidden control/staging paths are never writable
# as session segments or viewable as session paths.
_SAFE_SESSION_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

MAX_EXPORT_BYTES = 128 * 1024 * 1024
MAX_EXPORT_MEMBER_BYTES = 64 * 1024 * 1024
MAX_EXPORT_MEMBERS = 5000
_COPY_CHUNK = 64 * 1024

CONTROL_DIRNAME = ".control"
PENDING_DIRNAME = "pending"
DEAD_LETTER_DIRNAME = "dead-letter"
PENDING_STATE_ACTIVE = "active"
PENDING_STATE_READY = "ready"

STATUS_OK = "ok"
STATUS_ALREADY_PUBLISHED = "already_published"
STATUS_CONTAINER_GONE = "container_gone"
STATUS_INVALID = "invalid"
STATUS_TARGET_CONFLICT = "target_conflict"
STATUS_FAILED = "failed"

LIVE_DIRNAME = ".live"
LIVE_STAGING_PREFIX = ".live-staging-"
LIVE_OLD_PREFIX = ".live-old-"
LIVE_SNAPSHOT_DEADLINE_SECONDS = 20.0
LIVE_SNAPSHOT_FREE_RESERVE_BYTES = 2 * MAX_EXPORT_BYTES
LIVE_STAGING_STALE_SECONDS = 3600
LIVE_SNAPSHOT_MIN_REFRESH_SECONDS = 5.0
LIVE_SNAPSHOT_SOURCE_RETRY_SECONDS = 2.0
LIVE_SNAPSHOT_FAILURE_BACKOFF_SECONDS = 10.0
LIVE_SNAPSHOT_MAX_BACKOFF_SECONDS = 60.0
_LIVE_STAGING_RE = re.compile(r"^\.live-staging-[0-9a-f]{32}$")
_LIVE_OLD_RE = re.compile(r"^\.live-old-[0-9a-f]{32}$")


def is_safe_session_segment(value: object) -> bool:
    return (
        isinstance(value, str)
        and value not in {"", ".", ".."}
        and not value.startswith(".")
        and "\\" not in value
        and _SAFE_SESSION_SEGMENT_RE.fullmatch(value) is not None
    )


def archive_root() -> Path:
    configured = (os.environ.get(ARCHIVE_ROOT_ENV) or "").strip()
    return Path(configured or DEFAULT_ARCHIVE_ROOT).expanduser()


def canonical_container_session_dir(project_id: str, execution_id: str) -> str:
    if not is_safe_session_segment(project_id) or not is_safe_session_segment(execution_id):
        raise ValueError("unsafe project_id or execution_id for container session path")
    return f"{CONTAINER_SESSION_ROOT}/{project_id}/{execution_id}"


# ── Safe archive filesystem helpers ────────────────────────────────────────


def _lstat(path: Path) -> os.stat_result | None:
    try:
        return os.lstat(path)
    except FileNotFoundError:
        return None


def _ensure_real_dir(path: Path, *, root: Path | None = None, anchor: Path | None = None) -> None:
    """Create a directory tree under an anchor, rejecting symlink components."""
    base = anchor or root or path.parent
    if root is not None:
        try:
            relative = path.relative_to(root)
        except ValueError as exc:
            raise ValueError(f"path escapes archive root: {path}") from exc
        current = root
        try:
            root_stat = os.stat(root)
        except FileNotFoundError:
            root.mkdir(parents=True, exist_ok=True)
            root_stat = os.stat(root)
        if not stat.S_ISDIR(root_stat.st_mode):
            raise ValueError(f"archive root is not a directory: {root}")
        parts = relative.parts
    else:
        current = base
        parts = path.relative_to(base).parts if path != base else ()
    for part in parts:
        if part in {"", ".", ".."}:
            raise ValueError(f"invalid archive path component: {part!r}")
        current = current / part
        existing = _lstat(current)
        if existing is None:
            os.mkdir(current, 0o755)
            try:
                os.chmod(current, 0o755)
            except OSError:
                pass
            continue
        if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
            raise ValueError(f"archive path component is not a real directory: {current}")


def _control_dir(root: Path, subdir: str) -> Path:
    control = root / CONTROL_DIRNAME
    target = control / subdir
    _ensure_real_dir(target, root=root)
    return target


def _project_dir(root: Path, project_id: str) -> Path:
    if not is_safe_session_segment(project_id):
        raise ValueError("unsafe project id")
    target = root / project_id
    _ensure_real_dir(target, root=root)
    return target


def _validate_archive_project(root: Path, project_id: str) -> Path:
    if not is_safe_session_segment(project_id):
        raise ValueError("unsafe project id")
    current = root
    try:
        root_stat = os.stat(root)
    except FileNotFoundError as exc:
        raise ValueError("archive root missing") from exc
    if not stat.S_ISDIR(root_stat.st_mode):
        raise ValueError("archive root is not a directory")
    for part in (project_id,):
        current = current / part
        existing = _lstat(current)
        if existing is None:
            raise FileNotFoundError(current)
        if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
            raise ValueError(f"archive project path is not a real directory: {current}")
    return current


# ── Pending / dead-letter ledger ───────────────────────────────────────────


def _record_filename(project_id: str, execution_id: str) -> str:
    if not is_safe_session_segment(project_id) or not is_safe_session_segment(execution_id):
        raise ValueError("unsafe project or execution id")
    # Length-prefixed framing prevents pair-encoding ambiguity (a, b__c) vs (a__b, c).
    framed = json.dumps([project_id, execution_id], ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(framed.encode("utf-8")).hexdigest() + ".json"


def _write_json_atomic(directory: Path, root: Path, filename: str, payload: dict[str, Any]) -> Path:
    _ensure_real_dir(directory, root=root)
    target = directory / filename
    existing = _lstat(target)
    if existing is not None and (stat.S_ISLNK(existing.st_mode) or not stat.S_ISREG(existing.st_mode)):
        raise ValueError(f"ledger path is not a regular file: {target}")
    temp_name = f".{filename}.{uuid.uuid4().hex}.tmp"
    temp_path = directory / temp_name
    encoded = json.dumps(payload, ensure_ascii=True, sort_keys=True).encode("utf-8")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(temp_path, flags, 0o644)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(encoded)
        os.replace(temp_path, target)
    except Exception:
        try:
            os.unlink(temp_path)
        except OSError:
            pass
        raise
    return target


def _read_json_file(path: Path) -> dict[str, Any] | None:
    existing = _lstat(path)
    if existing is None:
        return None
    if stat.S_ISLNK(existing.st_mode) or not stat.S_ISREG(existing.st_mode):
        raise ValueError(f"session ledger path is not a regular file: {path}")
    try:
        with open(path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"failed to read session ledger path={path}: {type(exc).__name__}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"session ledger record is not an object: {path}")
    return payload


def write_pending(
    project_id: str,
    execution_id: str,
    container_name: str,
    container_id: str,
    *,
    state: str = PENDING_STATE_ACTIVE,
    root: Path | None = None,
    extra: dict[str, Any] | None = None,
) -> Path:
    archive = root or archive_root()
    directory = _control_dir(archive, PENDING_DIRNAME)
    filename = _record_filename(project_id, execution_id)
    payload: dict[str, Any] = {
        "project_id": project_id,
        "execution_id": execution_id,
        "container_name": container_name,
        "container_id": container_id,
        "state": state,
        "created_at": time.time(),
    }
    if extra:
        payload.update(extra)
    return _write_json_atomic(directory, archive, filename, payload)


def read_pending(
    project_id: str, execution_id: str, *, root: Path | None = None,
) -> dict[str, Any] | None:
    archive = root or archive_root()
    directory = archive / CONTROL_DIRNAME / PENDING_DIRNAME
    try:
        filename = _record_filename(project_id, execution_id)
    except ValueError:
        return None
    return _read_json_file(directory / filename)


def update_pending_state(
    project_id: str,
    execution_id: str,
    state: str,
    *,
    root: Path | None = None,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    archive = root or archive_root()
    pending = read_pending(project_id, execution_id, root=archive)
    if pending is None:
        return None
    pending = dict(pending)
    pending["state"] = state
    pending["updated_at"] = time.time()
    if extra:
        pending.update(extra)
    directory = _control_dir(archive, PENDING_DIRNAME)
    _write_json_atomic(directory, archive, _record_filename(project_id, execution_id), pending)
    return pending


def delete_pending(project_id: str, execution_id: str, *, root: Path | None = None) -> None:
    archive = root or archive_root()
    directory = archive / CONTROL_DIRNAME / PENDING_DIRNAME
    try:
        filename = _record_filename(project_id, execution_id)
    except ValueError:
        return
    target = directory / filename
    existing = _lstat(target)
    if existing is None:
        return
    if stat.S_ISLNK(existing.st_mode) or not stat.S_ISREG(existing.st_mode):
        raise ValueError(f"pending record is not a regular file: {target}")
    target.unlink()


def move_to_dead_letter(
    project_id: str,
    execution_id: str,
    reason: str,
    *,
    root: Path | None = None,
    extra: dict[str, Any] | None = None,
) -> Path | None:
    archive = root or archive_root()
    pending = read_pending(project_id, execution_id, root=archive)
    if pending is None:
        return None
    payload = dict(pending)
    payload["state"] = "dead-letter"
    payload["reason"] = reason
    payload["dead_lettered_at"] = time.time()
    if extra:
        payload.update(extra)
    directory = _control_dir(archive, DEAD_LETTER_DIRNAME)
    filename = _record_filename(project_id, execution_id)
    target = _write_json_atomic(directory, archive, filename, payload)
    delete_pending(project_id, execution_id, root=archive)
    return target


def list_records(kind: str, *, root: Path | None = None) -> list[dict[str, Any]]:
    archive = root or archive_root()
    subdir = PENDING_DIRNAME if kind == "pending" else DEAD_LETTER_DIRNAME if kind == "dead-letter" else None
    if subdir is None:
        raise ValueError("kind must be pending or dead-letter")
    directory = archive / CONTROL_DIRNAME / subdir
    existing = _lstat(directory)
    if existing is None:
        return []
    if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
        raise ValueError(f"session ledger dir is not a real directory: {directory}")
    records: list[dict[str, Any]] = []
    with os.scandir(directory) as entries:
        for entry in entries:
            if not entry.name.endswith(".json") or entry.name.startswith("."):
                continue
            if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                raise ValueError(f"session ledger entry is not a regular file: {entry.path}")
            payload = _read_json_file(Path(entry.path))
            if payload is not None:
                records.append(payload)
    return records


def has_pending_or_dead_letter(
    *,
    project_id: str | None = None,
    container_id: str | None = None,
    container_name: str | None = None,
    root: Path | None = None,
) -> bool:
    for kind in ("pending", "dead-letter"):
        for record in list_records(kind, root=root):
            if project_id is not None and record.get("project_id") == project_id:
                return True
            if container_id is not None and record.get("container_id") == container_id:
                return True
            if container_name is not None and record.get("container_name") == container_name:
                return True
    return False


# ── Archive export ─────────────────────────────────────────────────────────


class _SourceMissing(Exception):
    pass


class _SnapshotCancelled(Exception):
    pass


class _SnapshotDeadlineExceeded(Exception):
    pass


class _CappedReader:
    def __init__(
        self,
        chunks: Any,
        max_bytes: int,
        *,
        deadline: float | None = None,
        cancel_event: Any | None = None,
    ):
        self._iterator = iter(chunks)
        self._buffer = bytearray()
        self._exhausted = False
        self._max_bytes = max_bytes
        self._deadline = deadline
        self._cancel_event = cancel_event
        self.total_bytes = 0

    def _check_abort(self) -> None:
        if self._cancel_event is not None and self._cancel_event.is_set():
            raise _SnapshotCancelled()
        if self._deadline is not None and time.monotonic() > self._deadline:
            raise _SnapshotDeadlineExceeded()

    def _fill(self, desired: int) -> None:
        while not self._exhausted and (desired < 0 or len(self._buffer) < desired):
            self._check_abort()
            try:
                chunk = next(self._iterator)
            except StopIteration:
                self._exhausted = True
                break
            self._check_abort()
            if not isinstance(chunk, (bytes, bytearray, memoryview)):
                chunk = bytes(chunk)
            self.total_bytes += len(chunk)
            if self.total_bytes > self._max_bytes:
                raise ValueError("session archive exceeds total size cap")
            self._buffer.extend(chunk)

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            self._fill(-1)
            out = bytes(self._buffer)
            self._buffer.clear()
            return out
        if size == 0:
            return b""
        self._fill(size)
        out = bytes(self._buffer[:size])
        del self._buffer[:size]
        return out


def _validate_tar_member_name(name: str, execution_id: str) -> tuple[str, ...] | None:
    if not name or "\\" in name:
        raise ValueError("unsafe tar member name")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in name):
        raise ValueError("tar member name has control characters")
    stripped = name.rstrip("/")
    if not stripped or stripped.startswith("/"):
        raise ValueError("absolute or empty tar member path")
    parts = stripped.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise ValueError("tar member path contains unsafe segment")
    for part in parts:
        if ":" in part or part.endswith((" ", ".")):
            raise ValueError("tar member path contains unsafe platform component")
    if parts[0] != execution_id:
        raise ValueError("tar member root component does not match execution id")
    rest = tuple(parts[1:])
    if any(part.startswith(".") for part in rest):
        raise ValueError("tar member contains hidden/reserved path component")
    return rest or None


def _close_archive_stream(chunks: Any, response: Any | None = None) -> None:
    """Best-effort close of Docker archive iterator and underlying response."""
    if chunks is None and response is None:
        return
    if response is None and chunks is not None:
        try:
            response = getattr(chunks, "response", None)
            if response is None:
                frame = getattr(chunks, "gi_frame", None)
                if frame is not None:
                    response = frame.f_locals.get("response")
        except Exception:
            response = None
    close = getattr(chunks, "close", None) if chunks is not None else None
    if callable(close):
        try:
            close()
        except Exception:
            pass
    if response is not None:
        rclose = getattr(response, "close", None)
        if callable(rclose):
            try:
                rclose()
            except Exception:
                pass


def _extract_archive_to_staging(
    container: Any,
    source_path: str,
    staging: Path,
    execution_id: str,
    *,
    deadline: float | None = None,
    cancel_event: Any | None = None,
) -> None:
    chunks = None
    archive_response = None
    try:
        try:
            chunks, _stat = container.get_archive(source_path)
            archive_response = getattr(chunks, "response", None)
            if archive_response is None:
                frame = getattr(chunks, "gi_frame", None)
                if frame is not None:
                    archive_response = frame.f_locals.get("response")
        except NotFound as exc:
            raise _SourceMissing() from exc
        except APIError as exc:
            status_code = getattr(getattr(exc, "response", None), "status_code", None)
            if status_code == 404:
                raise _SourceMissing() from exc
            raise
        except DockerException as exc:
            raise RuntimeError(f"docker archive read failed: {exc}") from exc

        reader = _CappedReader(
            chunks, MAX_EXPORT_BYTES, deadline=deadline, cancel_event=cancel_event,
        )
        staging_resolved = staging.resolve()
        seen: set[tuple[str, ...]] = set()
        dirs: set[tuple[str, ...]] = set()
        files: set[tuple[str, ...]] = set()
        dir_mtimes: list[tuple[Path, float]] = []
        member_count = 0
        try:
            archive = tarfile.open(fileobj=reader, mode="r|*")
        except (tarfile.TarError, ValueError) as exc:
            raise ValueError("invalid session tar archive") from exc
        with archive:
            for member in archive:
                reader._check_abort()
                member_count += 1
                if member_count > MAX_EXPORT_MEMBERS:
                    raise ValueError("session archive exceeds member count cap")
                relative_parts = _validate_tar_member_name(member.name, execution_id)
                if relative_parts is None:
                    if not member.isdir():
                        raise ValueError("tar root component must be a directory")
                    continue
                if member.size > MAX_EXPORT_MEMBER_BYTES:
                    raise ValueError("tar member exceeds size cap")
                if not (member.isdir() or member.isfile()):
                    raise ValueError("unsupported tar member type")
                if relative_parts in seen:
                    raise ValueError("duplicate tar member path")
                if member.isfile():
                    if any(relative_parts[:idx] in files for idx in range(1, len(relative_parts))):
                        raise ValueError("tar path conflicts with a file")
                elif member.isdir() and relative_parts in files:
                    raise ValueError("tar directory conflicts with a file")
                seen.add(relative_parts)

                destination = staging.joinpath(*relative_parts)
                try:
                    if not destination.resolve(strict=False).is_relative_to(staging_resolved):
                        raise ValueError("tar destination escapes staging")
                    if member.isdir():
                        destination.mkdir(mode=0o755, parents=True, exist_ok=True)
                        os.chmod(destination, 0o755)
                        dir_mtimes.append((destination, member.mtime))
                        dirs.add(relative_parts)
                        continue
                    destination.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
                    files.add(relative_parts)
                    extracted = archive.extractfile(member)
                    if extracted is None:
                        raise ValueError("tar member could not be read")
                    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
                    if hasattr(os, "O_NOFOLLOW"):
                        flags |= os.O_NOFOLLOW
                    fd = os.open(destination, flags, 0o644)
                    written = 0
                    try:
                        with os.fdopen(fd, "wb") as out:
                            while True:
                                reader._check_abort()
                                chunk = extracted.read(_COPY_CHUNK)
                                if not chunk:
                                    break
                                written += len(chunk)
                                if written > MAX_EXPORT_MEMBER_BYTES:
                                    raise ValueError("tar member stream exceeds size cap")
                                out.write(chunk)
                    finally:
                        if os.name == "posix":
                            try:
                                os.chmod(destination, 0o644)
                            except OSError:
                                pass
                    if written != member.size:
                        raise ValueError("tar member size mismatch")
                    try:
                        os.utime(destination, (member.mtime, member.mtime))
                    except OSError:
                        pass
                except (OSError, ValueError, _SnapshotCancelled, _SnapshotDeadlineExceeded):
                    raise
                except Exception as exc:
                    raise ValueError(f"tar extraction failed: {type(exc).__name__}") from exc
        for directory, mtime in sorted(dir_mtimes, key=lambda item: len(item[0].parts), reverse=True):
            try:
                os.utime(directory, (mtime, mtime))
            except OSError:
                pass
    finally:
        _close_archive_stream(chunks, archive_response)


def _write_complete_marker(staging: Path) -> None:
    marker = staging / ".complete"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(marker, flags, 0o644)
    with os.fdopen(fd, "wb") as handle:
        handle.write(b"complete\n")


def _target_has_complete_marker(target: Path) -> bool:
    existing = _lstat(target)
    if existing is None:
        return False
    if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
        raise ValueError("canonical target is not a real directory")
    marker = target / ".complete"
    marker_stat = _lstat(marker)
    if marker_stat is None:
        return False
    if stat.S_ISLNK(marker_stat.st_mode) or not stat.S_ISREG(marker_stat.st_mode):
        raise ValueError("canonical marker is not a regular file")
    return True


def _rename_noreplace(src: Path, dst: Path) -> None:
    """Atomically publish src as dst without replacing an existing directory."""
    if os.name == "nt":
        os.rename(src, dst)
        return
    if not sys.platform.startswith("linux"):
        raise OSError(errno.ENOSYS, "renameat2(RENAME_NOREPLACE) unavailable")
    libc = ctypes.CDLL(None, use_errno=True)
    renameat2 = getattr(libc, "renameat2", None)
    if renameat2 is None:
        raise OSError(errno.ENOSYS, "renameat2 unavailable")
    renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    renameat2.restype = ctypes.c_int
    at_fdcwd = -100
    rename_noreplace = 1
    result = renameat2(
        at_fdcwd, os.fsencode(src), at_fdcwd, os.fsencode(dst), rename_noreplace,
    )
    if result != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), str(dst))


def _rename_exchange(src: Path, dst: Path) -> None:
    """Atomically exchange two directory entries (Linux renameat2 RENAME_EXCHANGE)."""
    if not sys.platform.startswith("linux"):
        raise OSError(errno.ENOSYS, "renameat2(RENAME_EXCHANGE) unavailable")
    libc = ctypes.CDLL(None, use_errno=True)
    renameat2 = getattr(libc, "renameat2", None)
    if renameat2 is None:
        raise OSError(errno.ENOSYS, "renameat2 unavailable")
    renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    renameat2.restype = ctypes.c_int
    at_fdcwd = -100
    rename_exchange = 2
    result = renameat2(
        at_fdcwd, os.fsencode(src), at_fdcwd, os.fsencode(dst), rename_exchange,
    )
    if result != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err), str(dst))


def canonical_complete_state(
    project_id: str, execution_id: str, *, root: Path | None = None,
) -> str:
    """Classify canonical archive state as complete|incomplete|absent|unsafe."""
    if not is_safe_session_segment(project_id) or not is_safe_session_segment(execution_id):
        return "unsafe"
    archive = root or archive_root()
    try:
        root_stat = _lstat(archive)
    except OSError:
        return "unsafe"
    if root_stat is None:
        return "absent"
    if stat.S_ISLNK(root_stat.st_mode) or not stat.S_ISDIR(root_stat.st_mode):
        return "unsafe"
    current = archive
    for part in (project_id, execution_id):
        current = current / part
        try:
            entry_stat = _lstat(current)
        except OSError:
            return "unsafe"
        if entry_stat is None:
            return "absent"
        if stat.S_ISLNK(entry_stat.st_mode) or not stat.S_ISDIR(entry_stat.st_mode):
            return "unsafe"
    marker = current / ".complete"
    try:
        marker_stat = _lstat(marker)
    except OSError:
        return "unsafe"
    if marker_stat is None:
        return "incomplete"
    if stat.S_ISLNK(marker_stat.st_mode) or not stat.S_ISREG(marker_stat.st_mode):
        return "unsafe"
    return "complete"


def _ensure_archive_root(archive: Path, *, create: bool) -> bool:
    try:
        root_stat = _lstat(archive)
    except OSError:
        return False
    if root_stat is None:
        if not create:
            return False
        try:
            archive.mkdir(parents=True, exist_ok=True)
            root_stat = os.lstat(archive)
        except OSError:
            return False
    return stat.S_ISDIR(root_stat.st_mode) and not stat.S_ISLNK(root_stat.st_mode)


def _ensure_live_project_dir(archive: Path, project_id: str, *, create: bool) -> Path | None:
    if not is_safe_session_segment(project_id) or not _ensure_archive_root(archive, create=create):
        return None
    current = archive
    for part in (LIVE_DIRNAME, project_id):
        current = current / part
        existing = _lstat(current)
        if existing is None:
            if not create:
                return None
            os.mkdir(current, 0o755)
            try:
                os.chmod(current, 0o755)
            except OSError:
                pass
            continue
        if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
            raise ValueError(f"live path component is not a real directory: {current}")
    return current


def _retire_dir_to_old(archive: Path, path: Path) -> Path | None:
    try:
        existing = _lstat(path)
        if existing is None:
            return None
        if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
            raise ValueError(f"disposable path is not a real directory: {path}")
        old_path = archive / f"{LIVE_OLD_PREFIX}{uuid.uuid4().hex}"
        os.rename(path, old_path)
        return old_path
    except Exception as exc:
        LOG.warning("live_snapshot retire failed path=%s reason=%s", path, type(exc).__name__)
        return None


def _derive_container_name(manager: Any, project_id: str) -> str | None:
    factory = getattr(manager, "container_name", None)
    if not callable(factory):
        return None
    try:
        name = factory(project_id)
    except Exception:
        return None
    return name if isinstance(name, str) and name else None


def _detach_live_if_canonical_complete(
    project_id: str,
    execution_id: str,
    *,
    manager: Any,
    container_name: str,
    root: Path | None = None,
) -> Path | None:
    """Detach live target to .live-old-* only when canonical .complete exists.

    Caller must hold the exact project container interlock. Never deletes recursively.
    """
    archive = root or archive_root()
    if not is_safe_session_segment(project_id) or not is_safe_session_segment(execution_id):
        return None
    derived = _derive_container_name(manager, project_id)
    if derived is None or derived != container_name:
        LOG.warning(
            "live_snapshot detach refused project=%s execution=%s reason=interlock_key_mismatch",
            project_id, execution_id,
        )
        return None
    try:
        if canonical_complete_state(project_id, execution_id, root=archive) != "complete":
            return None
        project_dir = _ensure_live_project_dir(archive, project_id, create=False)
        if project_dir is None:
            return None
        target = project_dir / execution_id
        existing = _lstat(target)
        if existing is None:
            return None
        if stat.S_ISLNK(existing.st_mode) or not stat.S_ISDIR(existing.st_mode):
            LOG.warning(
                "live_snapshot detach refused project=%s execution=%s reason=target_not_real_dir",
                project_id, execution_id,
            )
            return None
        old_path = archive / f"{LIVE_OLD_PREFIX}{uuid.uuid4().hex}"
        os.rename(target, old_path)
        return old_path
    except Exception as exc:
        LOG.warning(
            "live_snapshot detach failed project=%s execution=%s reason=%s",
            project_id, execution_id, type(exc).__name__,
        )
        return None


def _create_live_staging_dir(archive: Path) -> Path:
    for _ in range(4):
        staging = archive / f"{LIVE_STAGING_PREFIX}{uuid.uuid4().hex}"
        try:
            os.mkdir(staging, 0o700)
            return staging
        except FileExistsError:
            continue
    raise OSError(errno.EEXIST, "could not allocate live staging directory")


class LiveSnapshotState:
    def __init__(self) -> None:
        self.next_attempt: dict[tuple[str, str], float] = {}
        self.failures: dict[tuple[str, str], int] = {}
        self.sweep_cursor: str | None = None
        self.sweep_disposable_iter: Any | None = None
        self.sweep_live_iter: Any | None = None
        self.sweep_prefer_live: bool = True


def _snapshot_execution(
    manager: Any,
    record: dict[str, Any],
    *,
    archive: Path,
    cancel_event: Any | None = None,
) -> str:
    project_id = record.get("project_id")
    execution_id = record.get("execution_id")
    container_name = record.get("container_name")
    container_id = record.get("container_id")
    if not (
        isinstance(project_id, str)
        and isinstance(execution_id, str)
        and isinstance(container_name, str)
        and isinstance(container_id, str)
        and is_safe_session_segment(project_id)
        and is_safe_session_segment(execution_id)
    ):
        return "skipped"
    derived = _derive_container_name(manager, project_id)
    if derived is None or container_name != derived:
        LOG.warning(
            "live_snapshot skipped project=%s execution=%s reason=interlock_key_mismatch",
            project_id, execution_id,
        )
        return "skipped"
    get_container = getattr(manager, "get_container_by_id", None)
    if not callable(get_container):
        return "skipped"
    deadline = time.monotonic() + LIVE_SNAPSHOT_DEADLINE_SECONDS
    if cancel_event is not None and cancel_event.is_set():
        return "cancelled"
    try:
        state = canonical_complete_state(project_id, execution_id, root=archive)
    except Exception:
        return "failed"
    if state in {"complete", "unsafe"}:
        return "skipped"
    if not _ensure_archive_root(archive, create=True):
        return "failed"
    try:
        free_bytes = shutil.disk_usage(archive).free
    except OSError:
        LOG.warning("live_snapshot skipped project=%s reason=free_space_probe_failed", project_id)
        return "failed"
    if free_bytes < LIVE_SNAPSHOT_FREE_RESERVE_BYTES:
        LOG.warning(
            "live_snapshot skipped project=%s reason=free_space_low free=%d reserve=%d",
            project_id, free_bytes, LIVE_SNAPSHOT_FREE_RESERVE_BYTES,
        )
        return "failed"
    try:
        container = get_container(container_id)
    except Exception:
        return "failed"
    if container is None:
        return "skipped"
    if str(getattr(container, "id", "") or "") != container_id:
        return "skipped"
    try:
        source_path = canonical_container_session_dir(project_id, execution_id)
    except ValueError:
        return "skipped"
    try:
        staging: Path | None = _create_live_staging_dir(archive)
    except OSError:
        return "failed"
    try:
        try:
            _extract_archive_to_staging(
                container, source_path, staging, execution_id,
                deadline=deadline, cancel_event=cancel_event,
            )
        except _SourceMissing:
            try:
                os.rmdir(staging)
                staging = None
            except OSError:
                pass
            return "not_started"
        except _SnapshotCancelled:
            return "cancelled"
        except _SnapshotDeadlineExceeded:
            LOG.warning(
                "live_snapshot timeout project=%s execution=%s", project_id, execution_id,
            )
            return "failed"
        except Exception as exc:
            LOG.warning(
                "live_snapshot extract failed project=%s execution=%s reason=%s",
                project_id, execution_id, type(exc).__name__,
            )
            return "failed"
        try:
            os.chmod(staging, 0o755)
        except OSError:
            pass
        try:
            with _interlock_for(manager, derived):
                if cancel_event is not None and cancel_event.is_set():
                    return "cancelled"
                if time.monotonic() > deadline:
                    return "failed"
                try:
                    pending = read_pending(project_id, execution_id, root=archive)
                except Exception:
                    return "failed"
                if (
                    pending is None
                    or pending.get("project_id") != project_id
                    or pending.get("execution_id") != execution_id
                    or pending.get("state") != PENDING_STATE_ACTIVE
                    or pending.get("container_id") != container_id
                    or pending.get("container_name") != derived
                ):
                    return "skipped"
                canonical_state = canonical_complete_state(project_id, execution_id, root=archive)
                if canonical_state not in {"incomplete", "absent"}:
                    return "skipped"
                try:
                    project_dir = _ensure_live_project_dir(archive, project_id, create=True)
                except ValueError:
                    return "skipped"
                if project_dir is None:
                    return "failed"
                target = project_dir / execution_id
                target_stat = _lstat(target)
                published = False
                if target_stat is None:
                    try:
                        _rename_noreplace(staging, target)
                    except OSError:
                        return "skipped"
                    staging = None
                    published = True
                else:
                    if stat.S_ISLNK(target_stat.st_mode) or not stat.S_ISDIR(target_stat.st_mode):
                        return "skipped"
                    try:
                        _rename_exchange(staging, target)
                    except OSError as exc:
                        if exc.errno in {
                            errno.ENOSYS, errno.EINVAL, getattr(errno, "EOPNOTSUPP", 95),
                            getattr(errno, "ENOTSUP", 95),
                        }:
                            LOG.warning(
                                "live_snapshot refresh skipped project=%s execution=%s reason=exchange_unsupported",
                                project_id, execution_id,
                            )
                            return "failed"
                        raise
                    old_path = staging
                    staging = None
                    _retire_dir_to_old(archive, old_path)
                    published = True
                if canonical_complete_state(project_id, execution_id, root=archive) == "complete":
                    _detach_live_if_canonical_complete(
                        project_id, execution_id, manager=manager,
                        container_name=derived, root=archive,
                    )
                return "ok" if published else "skipped"
        except _SnapshotCancelled:
            return "cancelled"
        except _SnapshotDeadlineExceeded:
            return "failed"
        except Exception as exc:
            LOG.warning(
                "live_snapshot publish failed project=%s execution=%s reason=%s",
                project_id, execution_id, type(exc).__name__,
            )
            return "failed"
    finally:
        if staging is not None:
            _retire_dir_to_old(archive, staging)


def snapshot_active_exports(
    manager: Any,
    *,
    root: Path | None = None,
    state: LiveSnapshotState | None = None,
    max_records: int = 2,
    min_interval: float = LIVE_SNAPSHOT_MIN_REFRESH_SECONDS,
    cancel_event: Any | None = None,
    now_fn: Any | None = None,
) -> int:
    if not (
        callable(getattr(manager, "get_container_by_id", None))
        and callable(getattr(manager, "container_name", None))
        and callable(getattr(manager, "container_interlock", None))
    ):
        return 0
    archive = root or archive_root()
    state = state or LiveSnapshotState()
    clock = now_fn or time.monotonic
    now = clock()
    try:
        records = list_records("pending", root=archive)
    except Exception as exc:
        LOG.warning("live_snapshot list failed reason=%s", type(exc).__name__)
        return 0
    active: dict[tuple[str, str], dict[str, Any]] = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        project_id = record.get("project_id")
        execution_id = record.get("execution_id")
        if not (
            isinstance(project_id, str)
            and isinstance(execution_id, str)
            and is_safe_session_segment(project_id)
            and is_safe_session_segment(execution_id)
        ):
            continue
        if record.get("state") == PENDING_STATE_ACTIVE:
            active.setdefault((project_id, execution_id), record)
    active_keys = set(active)
    for key in list(state.next_attempt):
        if key not in active_keys:
            state.next_attempt.pop(key, None)
            state.failures.pop(key, None)
    eligible: list[tuple[float, tuple[str, str]]] = []
    for key in active_keys:
        due = state.next_attempt.get(key, 0.0)
        if now >= due:
            eligible.append((due, key))
    eligible.sort(key=lambda item: (item[0], item[1]))
    attempted = 0
    for _due, key in eligible[:max_records]:
        if cancel_event is not None and cancel_event.is_set():
            break
        attempted += 1
        status = _snapshot_execution(
            manager, active[key], archive=archive, cancel_event=cancel_event,
        )
        after = clock()
        if status == "ok":
            state.failures.pop(key, None)
            state.next_attempt[key] = after + min_interval
        elif status == "not_started":
            state.failures.pop(key, None)
            state.next_attempt[key] = after + LIVE_SNAPSHOT_SOURCE_RETRY_SECONDS
        elif status in {"cancelled", "skipped"}:
            state.next_attempt[key] = after + min_interval
        else:
            count = min(state.failures.get(key, 0) + 1, 1000)
            state.failures[key] = count
            exponent = min(count - 1, 6)
            backoff = min(
                LIVE_SNAPSHOT_MAX_BACKOFF_SECONDS,
                LIVE_SNAPSHOT_FAILURE_BACKOFF_SECONDS * (2 ** exponent),
            )
            state.next_attempt[key] = after + backoff
    return attempted


def _iter_disposable_sweep_items(archive: Path):
    try:
        with os.scandir(archive) as entries:
            scanned = 0
            for entry in entries:
                name = entry.name
                scanned += 1
                if _LIVE_OLD_RE.fullmatch(name) or _LIVE_STAGING_RE.fullmatch(name):
                    yield "disposable", Path(entry.path), name
                elif scanned % 32 == 0:
                    yield "skip", None, ""
    except OSError:
        return


def _iter_live_sweep_items(live_root: Path):
    try:
        with os.scandir(live_root) as project_entries:
            for project_entry in project_entries:
                project_id = project_entry.name
                if not is_safe_session_segment(project_id):
                    yield "skip", None, ""
                    continue
                try:
                    pst = os.lstat(project_entry.path)
                except OSError:
                    yield "skip", None, ""
                    continue
                if stat.S_ISLNK(pst.st_mode) or not stat.S_ISDIR(pst.st_mode):
                    yield "skip", None, ""
                    continue
                yield "skip", None, ""
                try:
                    with os.scandir(project_entry.path) as execution_entries:
                        for execution_entry in execution_entries:
                            execution_id = execution_entry.name
                            if not is_safe_session_segment(execution_id):
                                yield "skip", None, ""
                                continue
                            try:
                                est = os.lstat(execution_entry.path)
                            except OSError:
                                yield "skip", None, ""
                                continue
                            if stat.S_ISLNK(est.st_mode) or not stat.S_ISDIR(est.st_mode):
                                yield "skip", None, ""
                                continue
                            yield "live", (project_id, execution_id), ""
                except OSError:
                    yield "skip", None, ""
                    continue
    except OSError:
        return


def sweep_live_snapshots(
    manager: Any,
    *,
    root: Path | None = None,
    state: LiveSnapshotState | None = None,
    max_entries: int = 8,
    max_seconds: float = 1.0,
    cancel_event: Any | None = None,
    now_fn: Any | None = None,
) -> int:
    if not (
        callable(getattr(manager, "container_name", None))
        and callable(getattr(manager, "container_interlock", None))
    ):
        return 0
    archive = root or archive_root()
    if not _ensure_archive_root(archive, create=False):
        return 0
    state = state or LiveSnapshotState()
    clock = now_fn or time.monotonic
    started = clock()
    processed = 0
    actions = 0
    live_limit = max(1, (max_entries + 1) // 2)
    disposable_limit = max(0, max_entries - live_limit)
    if max_entries <= 1:
        if state.sweep_prefer_live:
            live_limit, disposable_limit = 1, 0
        else:
            live_limit, disposable_limit = 0, 1
        state.sweep_prefer_live = not state.sweep_prefer_live

    def budget_left() -> bool:
        if cancel_event is not None and cancel_event.is_set():
            return False
        if processed >= max_entries:
            return False
        return clock() - started <= max_seconds

    if disposable_limit > 0:
        if state.sweep_disposable_iter is None:
            state.sweep_disposable_iter = _iter_disposable_sweep_items(archive)
        disposable_count = 0
        while disposable_count < disposable_limit and budget_left():
            try:
                kind, path, name = next(state.sweep_disposable_iter)
            except StopIteration:
                state.sweep_disposable_iter = None
                break
            disposable_count += 1
            processed += 1
            if kind != "disposable" or path is None:
                continue
            try:
                st = os.lstat(path)
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                    continue
                if name.startswith(LIVE_STAGING_PREFIX) and time.time() - st.st_mtime < LIVE_STAGING_STALE_SECONDS:
                    continue
                shutil.rmtree(path)
                actions += 1
            except OSError as exc:
                LOG.warning("live_snapshot sweep disposable failed name=%s reason=%s", name, type(exc).__name__)

    remaining_budget = max(0, max_entries - processed)
    effective_live_limit = min(live_limit, remaining_budget) if live_limit > 0 else remaining_budget
    if effective_live_limit > 0 and budget_left():
        if state.sweep_live_iter is None:
            live_root = archive / LIVE_DIRNAME
            try:
                live_stat = _lstat(live_root)
            except OSError:
                live_stat = None
            if live_stat is None:
                state.sweep_live_iter = iter(())
            elif stat.S_ISLNK(live_stat.st_mode) or not stat.S_ISDIR(live_stat.st_mode):
                LOG.warning("live_snapshot sweep skipped reason=unsafe_live_root")
                state.sweep_live_iter = iter(())
            else:
                state.sweep_live_iter = _iter_live_sweep_items(live_root)
        live_count = 0
        while live_count < effective_live_limit and budget_left():
            try:
                kind, value, _name = next(state.sweep_live_iter)
            except StopIteration:
                state.sweep_live_iter = None
                break
            live_count += 1
            processed += 1
            if kind != "live" or not isinstance(value, tuple):
                continue
            project_id, execution_id = value
            try:
                if canonical_complete_state(project_id, execution_id, root=archive) != "complete":
                    continue
                derived = _derive_container_name(manager, project_id)
                if derived is None:
                    continue
                detached: Path | None = None
                with _interlock_for(manager, derived):
                    try:
                        pending = read_pending(project_id, execution_id, root=archive)
                    except Exception as exc:
                        LOG.warning(
                            "live_snapshot sweep ledger failed project=%s execution=%s reason=%s",
                            project_id, execution_id, type(exc).__name__,
                        )
                        pending = False  # sentinel: fail closed
                    if pending is not False:
                        if pending is not None and (
                            not isinstance(pending, dict)
                            or pending.get("project_id") != project_id
                            or pending.get("execution_id") != execution_id
                            or pending.get("container_name") != derived
                        ):
                            pending = False
                    if pending is not False:
                        detached = _detach_live_if_canonical_complete(
                            project_id, execution_id, manager=manager,
                            container_name=derived, root=archive,
                        )
                if detached is not None:
                    actions += 1
                    try:
                        shutil.rmtree(detached)
                    except OSError as exc:
                        LOG.warning(
                            "live_snapshot sweep delete failed project=%s execution=%s reason=%s",
                            project_id, execution_id, type(exc).__name__,
                        )
            except Exception as exc:
                LOG.warning(
                    "live_snapshot sweep entry failed project=%s execution=%s reason=%s",
                    project_id, execution_id, type(exc).__name__,
                )
    return actions


def export_execution_sessions(
    manager: Any,
    project_id: str,
    execution_id: str,
    container_name: str,
    container_id: str,
    *,
    root: Path | None = None,
) -> str:
    """Export one execution's container-local sessions to the archive.

    Returns an export status string; never raises into task paths.
    """
    archive = root or archive_root()
    try:
        if not is_safe_session_segment(project_id) or not is_safe_session_segment(execution_id):
            LOG.warning(
                "session_export status=invalid project=%s execution=%s reason=unsafe_ids",
                project_id, execution_id,
            )
            return STATUS_INVALID
        get_container = getattr(manager, "get_container_by_id", None)
        if not callable(get_container):
            LOG.warning("session_export status=failed project=%s reason=no_container_lookup", project_id)
            return STATUS_FAILED
        container = get_container(container_id)
        if container is None:
            LOG.warning(
                "session_export status=container_gone project=%s execution=%s container=%s container_id=%s",
                project_id, execution_id, container_name, container_id,
            )
            return STATUS_CONTAINER_GONE
        try:
            container.reload()
        except NotFound:
            return STATUS_CONTAINER_GONE
        except DockerException as exc:
            LOG.warning(
                "session_export status=failed project=%s execution=%s reason=reload:%s",
                project_id, execution_id, type(exc).__name__,
            )
            return STATUS_FAILED
        actual_id = str(getattr(container, "id", "") or "")
        if actual_id != str(container_id):
            LOG.warning(
                "session_export status=invalid project=%s execution=%s reason=container_id_mismatch",
                project_id, execution_id,
            )
            return STATUS_INVALID

        source_path = canonical_container_session_dir(project_id, execution_id)
        _ensure_real_dir(archive, root=archive)
        project_dir = _project_dir(archive, project_id)
        target = project_dir / execution_id
        existing_target = _lstat(target)
        if existing_target is not None:
            try:
                if _target_has_complete_marker(target):
                    LOG.info(
                        "session_export status=already_published project=%s execution=%s",
                        project_id, execution_id,
                    )
                    return STATUS_ALREADY_PUBLISHED
            except ValueError:
                pass
            LOG.warning(
                "session_export status=target_conflict project=%s execution=%s reason=existing_incomplete_target",
                project_id, execution_id,
            )
            return STATUS_TARGET_CONFLICT

        staging = Path(tempfile.mkdtemp(prefix=".staging-", dir=str(archive)))
        try:
            try:
                _extract_archive_to_staging(container, source_path, staging, execution_id)
            except _SourceMissing:
                # Confirm whether the recorded container itself vanished while
                # reading, otherwise an absent session directory is an empty export.
                try:
                    still_there = get_container(container_id)
                    if still_there is None:
                        return STATUS_CONTAINER_GONE
                    still_there.reload()
                except NotFound:
                    return STATUS_CONTAINER_GONE
                except DockerException as exc:
                    LOG.warning(
                        "session_export status=failed project=%s execution=%s reason=post_missing_inspect:%s",
                        project_id, execution_id, type(exc).__name__,
                    )
                    return STATUS_FAILED
                LOG.info(
                    "session_export status=ok_empty project=%s execution=%s reason=source_absent",
                    project_id, execution_id,
                )
            _write_complete_marker(staging)
            try:
                os.chmod(staging, 0o755)
            except OSError:
                pass
            try:
                _rename_noreplace(staging, target)
            except OSError as exc:
                if exc.errno in {errno.EEXIST, errno.ENOTEMPTY, errno.ENOTDIR}:
                    LOG.warning(
                        "session_export status=target_conflict project=%s execution=%s reason=publish_exists",
                        project_id, execution_id,
                    )
                    return STATUS_TARGET_CONFLICT
                LOG.warning(
                    "session_export status=failed project=%s execution=%s reason=publish:%s",
                    project_id, execution_id, type(exc).__name__,
                )
                return STATUS_FAILED
            staging = None  # type: ignore[assignment]
            LOG.info("session_export status=ok project=%s execution=%s", project_id, execution_id)
            return STATUS_OK
        except ValueError as exc:
            LOG.warning(
                "session_export status=invalid project=%s execution=%s reason=%s",
                project_id, execution_id, str(exc)[:160],
            )
            return STATUS_INVALID
        except DockerException as exc:
            LOG.warning(
                "session_export status=failed project=%s execution=%s reason=%s",
                project_id, execution_id, type(exc).__name__,
            )
            return STATUS_FAILED
        except Exception as exc:
            LOG.warning(
                "session_export status=failed project=%s execution=%s reason=%s",
                project_id, execution_id, type(exc).__name__,
            )
            return STATUS_FAILED
        finally:
            if staging is not None:
                shutil.rmtree(staging, ignore_errors=True)
    except Exception as exc:
        LOG.warning(
            "session_export status=failed project=%s execution=%s reason=%s",
            project_id, execution_id, type(exc).__name__,
        )
        return STATUS_FAILED


def _interlock_for(manager: Any, container_name: str):
    factory = getattr(manager, "container_interlock", None)
    if callable(factory):
        try:
            return factory(container_name)
        except Exception:
            return nullcontext()
    return nullcontext()


def complete_task_export(
    manager: Any,
    project_id: str,
    execution_id: str,
    container_name: str,
    container_id: str,
    *,
    termination_confirmed: bool,
    root: Path | None = None,
) -> None:
    """Finish the task-finally export for one execution.

    Runs outside the interlock lock while the pending record remains active so
    concurrent cleanup cannot remove the container. The lock is reacquired only
    for the brief ledger state transition.
    """
    archive = root or archive_root()
    try:
        pending = read_pending(project_id, execution_id, root=archive)
        if pending is None:
            LOG.warning(
                "session_export status=failed project=%s execution=%s reason=missing_pending",
                project_id, execution_id,
            )
            return
        if not termination_confirmed:
            LOG.warning(
                "session_export status=active_retained project=%s execution=%s reason=termination_unconfirmed",
                project_id, execution_id,
            )
            return
        status = export_execution_sessions(
            manager, project_id, execution_id, container_name, container_id, root=archive,
        )
        has_deriver = callable(getattr(manager, "container_name", None))
        derived = _derive_container_name(manager, project_id) if has_deriver else None
        if has_deriver and derived is None:
            LOG.warning(
                "session_export status=failed project=%s execution=%s reason=interlock_key_unavailable",
                project_id, execution_id,
            )
            return
        lock_key = derived if has_deriver else container_name
        with _interlock_for(manager, lock_key):
            current = read_pending(project_id, execution_id, root=archive)
            if current is None:
                return
            if status in {STATUS_OK, STATUS_ALREADY_PUBLISHED}:
                if (
                    derived is not None
                    and derived == container_name
                    and isinstance(current, dict)
                    and current.get("project_id") == project_id
                    and current.get("execution_id") == execution_id
                    and current.get("container_name") == derived
                ):
                    _detach_live_if_canonical_complete(
                        project_id, execution_id, manager=manager,
                        container_name=derived, root=archive,
                    )
                delete_pending(project_id, execution_id, root=archive)
            elif status in {STATUS_CONTAINER_GONE, STATUS_INVALID, STATUS_TARGET_CONFLICT}:
                move_to_dead_letter(project_id, execution_id, status, root=archive)
            else:
                update_pending_state(
                    project_id, execution_id, PENDING_STATE_READY, root=archive,
                    extra={"last_status": status},
                )
    except Exception as exc:
        LOG.warning(
            "session_export status=failed project=%s execution=%s reason=finalize:%s",
            project_id, execution_id, type(exc).__name__,
        )


def retry_pending_exports(
    manager: Any, *, root: Path | None = None, max_records: int = 8,
) -> int:
    """Retry only state=ready pending exports. Active records are never retried."""
    if not callable(getattr(manager, "get_container_by_id", None)):
        return 0
    archive = root or archive_root()
    attempted = 0
    for record in list_records("pending", root=archive):
        if attempted >= max_records:
            break
        if record.get("state") != PENDING_STATE_READY:
            continue
        project_id = record.get("project_id")
        execution_id = record.get("execution_id")
        container_name = record.get("container_name")
        container_id = record.get("container_id")
        if not (
            isinstance(project_id, str)
            and isinstance(execution_id, str)
            and isinstance(container_name, str)
            and isinstance(container_id, str)
            and is_safe_session_segment(project_id)
            and is_safe_session_segment(execution_id)
        ):
            LOG.warning("session_export retry skipped invalid record")
            continue
        has_deriver = callable(getattr(manager, "container_name", None))
        derived = _derive_container_name(manager, project_id) if has_deriver else None
        if has_deriver and derived is None:
            LOG.warning(
                "session_export retry skipped project=%s execution=%s reason=interlock_key_unavailable",
                project_id, execution_id,
            )
            continue
        attempted += 1
        status = export_execution_sessions(
            manager, project_id, execution_id, container_name, container_id, root=archive,
        )
        lock_key = derived if has_deriver else container_name
        with _interlock_for(manager, lock_key):
            current = read_pending(project_id, execution_id, root=archive)
            if current is None:
                continue
            if status in {STATUS_OK, STATUS_ALREADY_PUBLISHED}:
                if (
                    derived is not None
                    and derived == container_name
                    and isinstance(current, dict)
                    and current.get("project_id") == project_id
                    and current.get("execution_id") == execution_id
                    and current.get("container_name") == derived
                ):
                    _detach_live_if_canonical_complete(
                        project_id, execution_id, manager=manager,
                        container_name=derived, root=archive,
                    )
                delete_pending(project_id, execution_id, root=archive)
            elif status in {STATUS_CONTAINER_GONE, STATUS_INVALID, STATUS_TARGET_CONFLICT}:
                move_to_dead_letter(project_id, execution_id, status, root=archive)
            elif status == STATUS_FAILED:
                update_pending_state(
                    project_id, execution_id, PENDING_STATE_READY, root=archive,
                    extra={"last_status": status},
                )
    if attempted:
        LOG.info("session_export retry attempted=%d pending=%d", attempted, len(list_records("pending", root=archive)))
    return attempted


def recover_active_pending(
    project_id: str,
    execution_id: str,
    manager: Any,
    *,
    dispatcher_quiesced: bool,
    target_state: str = PENDING_STATE_READY,
    reason: str = "operator_recovery",
    root: Path | None = None,
) -> dict[str, Any] | None:
    """Operator recovery for an active pending record.

    Requires both (a) the operator attesting the dispatcher is stopped/quiesced
    so no task/finalize/salvage can run or restart the container, and (b) a
    bounded inspect confirming the recorded immutable container ID is stopped/
    exited. Merely observing a stopped container without dispatcher quiescence
    is refused because a helper could still restart it.
    """
    archive = root or archive_root()
    if not dispatcher_quiesced:
        raise RuntimeError("recovery refused: dispatcher/task helpers are not quiesced")
    if target_state not in {PENDING_STATE_READY, "dead-letter"}:
        raise ValueError("target_state must be ready or dead-letter")
    pending = read_pending(project_id, execution_id, root=archive)
    if pending is None:
        return None
    if pending.get("state") != PENDING_STATE_ACTIVE:
        raise RuntimeError(f"recovery only applies to active records (got {pending.get('state')!r})")
    container_name = pending.get("container_name")
    container_id = pending.get("container_id")
    if not isinstance(container_name, str) or not isinstance(container_id, str):
        raise RuntimeError("recovery refused: pending record lacks container identity")
    get_container = getattr(manager, "get_container_by_id", None)
    if not callable(get_container):
        raise RuntimeError("recovery refused: manager cannot inspect by immutable container id")
    container = get_container(container_id)
    if container is None:
        raise RuntimeError("recovery refused: recorded container id is not present/confirmable")
    try:
        container.reload()
    except NotFound as exc:
        raise RuntimeError("recovery refused: recorded container id disappeared during inspect") from exc
    except DockerException as exc:
        raise RuntimeError(f"recovery refused: container inspect failed: {exc}") from exc
    if str(getattr(container, "id", "") or "") != container_id:
        raise RuntimeError("recovery refused: container id mismatch")
    status = str((getattr(container, "attrs", {}) or {}).get("State", {}).get("Status") or "")
    if status not in {"exited", "stopped"}:
        raise RuntimeError(f"recovery refused: recorded container is not stopped/exited (status={status!r})")
    with _interlock_for(manager, container_name):
        current = read_pending(project_id, execution_id, root=archive)
        if current is None or current.get("state") != PENDING_STATE_ACTIVE:
            raise RuntimeError("recovery refused: pending record changed during recovery")
        if target_state == PENDING_STATE_READY:
            return update_pending_state(
                project_id, execution_id, PENDING_STATE_READY, root=archive,
                extra={"recovered_by": "operator", "recovery_reason": reason},
            )
        move_to_dead_letter(
            project_id, execution_id, reason, root=archive,
            extra={"recovered_by": "operator"},
        )
        return read_pending(project_id, execution_id, root=archive)
