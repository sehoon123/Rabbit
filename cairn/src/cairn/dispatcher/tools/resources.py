from __future__ import annotations

import errno
import os
from pathlib import Path
import stat

from cairn.dispatcher.tools.domain import HostObservationResource

_TASK_INPUT_PARTS = (".rabbit", "observations", "task-input.json")
_MAX_TASK_INPUT_BYTES = 64 * 1024


class HostObservationLoadError(RuntimeError):
    """A configured host observation exists but cannot be snapshotted safely."""


def _supports_posix_snapshot() -> bool:
    required_flags = ("O_NOFOLLOW", "O_DIRECTORY", "O_NONBLOCK")
    return (
        os.name == "posix"
        and hasattr(os, "getuid")
        and all(
            type(getattr(os, name, None)) is int and getattr(os, name) != 0
            for name in required_flags
        )
        and os.open in getattr(os, "supports_dir_fd", ())
        and os.stat in getattr(os, "supports_dir_fd", ())
        and os.stat in getattr(os, "supports_follow_symlinks", ())
    )


def _absence_without_snapshot(project_cwd: str | Path) -> tuple[HostObservationResource, ...]:
    try:
        root = Path(project_cwd).expanduser().absolute()
    except OSError as exc:
        raise HostObservationLoadError(
            "task input root cannot be established safely on this platform"
        ) from exc
    checked: list[tuple[Path, tuple[int, ...]]] = []
    components = (root,) + tuple(
        root.joinpath(*_TASK_INPUT_PARTS[:index])
        for index in range(1, len(_TASK_INPUT_PARTS) + 1)
    )
    for index, component in enumerate(components):
        try:
            current = os.lstat(component)
        except OSError as exc:
            if exc.errno != errno.ENOENT or index == 0:
                raise HostObservationLoadError(
                    "task input absence cannot be established safely on this platform"
                ) from exc
            for ancestor, identity in checked:
                try:
                    verified = os.lstat(ancestor)
                except OSError as verify_exc:
                    raise HostObservationLoadError(
                        "task input ancestor vanished while establishing absence"
                    ) from verify_exc
                if _absence_identity(verified) != identity:
                    raise HostObservationLoadError(
                        "task input ancestor changed while establishing absence"
                    )
            return ()
        identity = _absence_identity(current)
        if index < len(components) - 1:
            if not stat.S_ISDIR(current.st_mode):
                raise HostObservationLoadError("task input path is unsafe")
            checked.append((component, identity))
            continue
        for ancestor, expected in checked:
            try:
                verified = os.lstat(ancestor)
            except OSError as exc:
                raise HostObservationLoadError(
                    "task input ancestor vanished while establishing presence"
                ) from exc
            if _absence_identity(verified) != expected:
                raise HostObservationLoadError(
                    "task input ancestor changed while establishing presence"
                )
        raise HostObservationLoadError(
            "present task input cannot be snapshotted safely on this platform"
        )
    raise AssertionError("unreachable")


def _absence_identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        value.st_dev,
        value.st_ino,
        value.st_mode,
        value.st_uid,
        value.st_gid,
        value.st_nlink,
        value.st_size,
        value.st_mtime_ns,
        value.st_ctime_ns,
    )


def snapshot_task_input_resource(project_cwd: str | Path) -> tuple[HostObservationResource, ...]:
    """Safely preload the sole SDK host observation; absence is not an error."""

    if not _supports_posix_snapshot():
        return _absence_without_snapshot(project_cwd)

    try:
        root = Path(project_cwd).expanduser().absolute()
        root_path = os.lstat(root)
        if not root.is_absolute() or not stat.S_ISDIR(root_path.st_mode):
            raise HostObservationLoadError("project cwd is not a directory")
        flags = (
            os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | os.O_DIRECTORY | os.O_NOFOLLOW
        )
        root_fd = os.open(root, flags)
        try:
            opened_root = os.fstat(root_fd)
            if (
                (root_path.st_dev, root_path.st_ino)
                != (opened_root.st_dev, opened_root.st_ino)
                or not stat.S_ISDIR(opened_root.st_mode)
                or (opened_root.st_uid, opened_root.st_gid)
                != (root_path.st_uid, root_path.st_gid)
            ):
                raise HostObservationLoadError("project cwd changed while opening")
        except Exception:
            os.close(root_fd)
            raise
    except HostObservationLoadError:
        raise
    except OSError as exc:
        raise HostObservationLoadError("project cwd cannot be opened safely") from exc

    opened = [root_fd]
    try:
        directory_flags = flags | os.O_NOFOLLOW
        parent_fd = root_fd
        for part in _TASK_INPUT_PARTS[:-1]:
            try:
                before_path = os.stat(part, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                return ()
            except OSError as exc:
                if exc.errno == errno.ENOENT:
                    return ()
                raise HostObservationLoadError("task input path is unsafe") from exc
            if not stat.S_ISDIR(before_path.st_mode):
                raise HostObservationLoadError("task input path is unsafe")
            try:
                next_fd = os.open(part, directory_flags, dir_fd=parent_fd)
            except OSError as exc:
                raise HostObservationLoadError(
                    "task input path disappeared or became unsafe while opening"
                ) from exc
            opened.append(next_fd)
            opened_path = os.fstat(next_fd)
            if (before_path.st_dev, before_path.st_ino) != (
                opened_path.st_dev, opened_path.st_ino,
            ):
                raise HostObservationLoadError("task input path changed while opening")
            parent_fd = next_fd

        try:
            path_stat = os.stat(
                _TASK_INPUT_PARTS[-1], dir_fd=parent_fd, follow_symlinks=False,
            )
        except FileNotFoundError:
            return ()
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                return ()
            raise HostObservationLoadError("task input file cannot be inspected safely") from exc
        if not stat.S_ISREG(path_stat.st_mode):
            raise HostObservationLoadError("task input file is not regular")
        file_flags = (
            os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | os.O_NOFOLLOW | os.O_NONBLOCK
        )
        try:
            fd = os.open(_TASK_INPUT_PARTS[-1], file_flags, dir_fd=parent_fd)
        except OSError as exc:
            raise HostObservationLoadError(
                "task input file disappeared or became unsafe while opening"
            ) from exc
        opened.append(fd)

        before = os.fstat(fd)
        if (
            (path_stat.st_dev, path_stat.st_ino) != (before.st_dev, before.st_ino)
            or not stat.S_ISREG(before.st_mode)
            or before.st_uid != os.getuid()
            or before.st_nlink != 1
            or before.st_mode & 0o077
            or before.st_size < 0
            or before.st_size > _MAX_TASK_INPUT_BYTES
        ):
            raise HostObservationLoadError("task input file is not a bounded private regular file")
        content = os.read(fd, _MAX_TASK_INPUT_BYTES + 1)
        after = os.fstat(fd)
        identity_before = (
            before.st_dev, before.st_ino, before.st_mode, before.st_uid, before.st_size,
            before.st_mtime_ns, before.st_ctime_ns,
        )
        identity_after = (
            after.st_dev, after.st_ino, after.st_mode, after.st_uid, after.st_size,
            after.st_mtime_ns, after.st_ctime_ns,
        )
        if identity_before != identity_after or len(content) != before.st_size:
            raise HostObservationLoadError("task input file changed while being snapshotted")
        return (
            HostObservationResource(
                resource_id="task-input",
                content=content,
                kind="tool_output",
                media_type="application/json",
                redaction="none",
                max_length=_MAX_TASK_INPUT_BYTES,
            ),
        )
    except HostObservationLoadError:
        raise
    except OSError as exc:
        raise HostObservationLoadError("task input snapshot failed") from exc
    finally:
        for fd in reversed(opened):
            try:
                os.close(fd)
            except OSError:
                pass
