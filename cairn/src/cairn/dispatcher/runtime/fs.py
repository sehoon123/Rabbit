from __future__ import annotations

import os
from pathlib import Path


PLATFORM_NAME = os.name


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
