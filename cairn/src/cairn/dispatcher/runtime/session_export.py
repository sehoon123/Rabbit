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


class _CappedReader:
    def __init__(self, chunks: Any, max_bytes: int):
        self._iterator = iter(chunks)
        self._buffer = bytearray()
        self._exhausted = False
        self._max_bytes = max_bytes
        self.total_bytes = 0

    def _fill(self, desired: int) -> None:
        while not self._exhausted and (desired < 0 or len(self._buffer) < desired):
            try:
                chunk = next(self._iterator)
            except StopIteration:
                self._exhausted = True
                break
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


def _extract_archive_to_staging(
    container: Any,
    source_path: str,
    staging: Path,
    execution_id: str,
) -> None:
    try:
        chunks, _stat = container.get_archive(source_path)
    except NotFound as exc:
        raise _SourceMissing() from exc
    except APIError as exc:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
        if status_code == 404:
            raise _SourceMissing() from exc
        raise
    except DockerException as exc:
        raise RuntimeError(f"docker archive read failed: {exc}") from exc

    reader = _CappedReader(chunks, MAX_EXPORT_BYTES)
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
            except (OSError, ValueError):
                raise
            except Exception as exc:
                raise ValueError(f"tar extraction failed: {type(exc).__name__}") from exc
    for directory, mtime in sorted(dir_mtimes, key=lambda item: len(item[0].parts), reverse=True):
        try:
            os.utime(directory, (mtime, mtime))
        except OSError:
            pass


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
        with _interlock_for(manager, container_name):
            current = read_pending(project_id, execution_id, root=archive)
            if current is None:
                return
            if status in {STATUS_OK, STATUS_ALREADY_PUBLISHED}:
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
        attempted += 1
        status = export_execution_sessions(
            manager, project_id, execution_id, container_name, container_id, root=archive,
        )
        with _interlock_for(manager, container_name):
            current = read_pending(project_id, execution_id, root=archive)
            if current is None:
                continue
            if status in {STATUS_OK, STATUS_ALREADY_PUBLISHED}:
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
