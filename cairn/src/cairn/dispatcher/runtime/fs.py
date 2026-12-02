from __future__ import annotations

import codecs
from contextlib import contextmanager
import errno
import json
import locale
import math
import os
from pathlib import Path
import stat
import threading
from typing import Any


PLATFORM_NAME = os.name


class RecoveryNamespaceLock:
    """Process-wide and OS-wide exclusive lock for one recovery namespace."""

    def __init__(self, root: Path):
        self._path = root / ".recovery.lock"
        self._thread_lock = threading.RLock()
        self._local = threading.local()

    def __enter__(self) -> RecoveryNamespaceLock:
        self._thread_lock.acquire()
        depth = getattr(self._local, "depth", 0)
        if depth:
            self._local.depth = depth + 1
            return self
        handle = None
        try:
            handle = self._path.open("a+b")
            if PLATFORM_NAME == "posix":
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            else:
                import msvcrt

                handle.seek(0, os.SEEK_END)
                if handle.tell() == 0:
                    handle.write(b"\0")
                    handle.flush()
                    os.fsync(handle.fileno())
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        except BaseException:
            try:
                if handle is not None:
                    handle.close()
            finally:
                self._thread_lock.release()
            raise
        self._local.handle = handle
        self._local.depth = 1
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        depth = self._local.depth - 1
        self._local.depth = depth
        if depth:
            self._thread_lock.release()
            return
        handle = self._local.handle
        try:
            try:
                if PLATFORM_NAME == "posix":
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                else:
                    import msvcrt

                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            finally:
                try:
                    handle.close()
                finally:
                    del self._local.handle
        finally:
            self._thread_lock.release()


@contextmanager
def local_dispatcher_lock(runtime_root: Path):
    """Hold exclusive local Dispatcher ownership without waiting for a peer."""
    root = runtime_root / "dispatcher-instance"
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    restrict_private_directory(root)
    path = root / ".lock"
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    descriptor = os.open(path, flags, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise RuntimeError("Local Dispatcher lock is not a regular file")
        try:
            if PLATFORM_NAME == "posix":
                import fcntl

                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt

                msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            raise RuntimeError(f"A local Dispatcher already owns runtime root {runtime_root}") from exc
        yield
    finally:
        os.close(descriptor)


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON object member")
    return value


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def _finite_json_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError(f"invalid JSON number: {value}")
    return parsed


def load_unique_json(source: str | bytes, *, reject_nonfinite: bool = False) -> Any:
    """Decode JSON only when every object has unambiguous member names."""
    strict_numbers = {
        "parse_constant": _reject_json_constant,
        "parse_float": _finite_json_float,
    } if reject_nonfinite else {}
    return json.loads(source, object_pairs_hook=_unique_json_object, **strict_numbers)


def decode_recovery_json(
    encoded: bytes,
    *,
    allow_legacy_execute_codec: bool,
    reject_nonfinite: bool,
) -> Any:
    """Decode recovery bytes once, falling back only after codec failures.

    Historical Execute checkpoints used the process locale.  JSON/schema errors
    after a successful decode are authoritative and must not trigger another
    codec attempt.
    """
    encodings = ["utf-8"]
    if allow_legacy_execute_codec:
        encodings.extend((locale.getpreferredencoding(False), "cp1252"))
    decoded: str | None = None
    attempted: set[str] = set()
    last_error: UnicodeDecodeError | None = None
    for encoding in encodings:
        canonical = codecs.lookup(encoding).name
        if canonical in attempted:
            continue
        attempted.add(canonical)
        try:
            decoded = encoded.decode(canonical)
        except UnicodeDecodeError as exc:
            last_error = exc
            continue
        break
    if decoded is None:
        if last_error is not None:
            raise last_error
        raise UnicodeDecodeError("utf-8", encoded, 0, len(encoded), "cannot decode recovery JSON")
    return load_unique_json(decoded, reject_nonfinite=reject_nonfinite)


def restrict_private_directory(path: Path) -> None:
    """Apply owner-only POSIX permissions when the platform supports them.

    Windows privacy is enforced by the launcher ACL on the runtime root. Python's
    chmod implementation on Windows only toggles the read-only bit, so it must not
    be treated as an ACL boundary.
    """
    if PLATFORM_NAME == "posix":
        path.chmod(0o700)


def restrict_private_file_descriptor(descriptor: int) -> None:
    """Apply owner-only POSIX permissions without assuming ``fchmod`` on Windows."""
    if PLATFORM_NAME == "posix":
        os.fchmod(descriptor, 0o600)


def fsync_directory_if_supported(path: Path) -> None:
    """Durably flush a directory entry on POSIX; skip unsupported Windows opens.

    File contents are always flushed by callers before atomic replacement. Windows
    does not support the directory-descriptor pattern used by POSIX, while the
    replacement itself remains atomic on one volume.
    """
    if PLATFORM_NAME != "posix":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def read_bounded_regular_file(path: Path, *, minimum: int, maximum: int) -> bytes:
    """Read a single regular file without following its final path component."""
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    if not nofollow and path.is_symlink():
        raise ValueError("private file symlink is invalid")
    descriptor = os.open(path, os.O_RDONLY | nofollow | getattr(os, "O_NONBLOCK", 0))
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode) or not minimum <= metadata.st_size <= maximum:
            raise ValueError("private file size or type is invalid")
        with os.fdopen(descriptor, "rb", closefd=False) as handle:
            data = handle.read(metadata.st_size + 1)
        if len(data) != metadata.st_size:
            raise ValueError("private file changed while reading")
        return data
    finally:
        os.close(descriptor)
