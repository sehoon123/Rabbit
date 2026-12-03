from __future__ import annotations

from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat

from click.testing import CliRunner
from fastapi import HTTPException
from fastapi.testclient import TestClient
import pytest

from cairn.cli import main
from cairn.dispatcher.runtime import local_process_absence
from cairn.dispatcher.runtime.fs import local_dispatcher_lock

from cairn.server import cleanup_recovery
from cairn.server.app import app
from cairn.server.cleanup_recovery import (
    CleanupRecoveryError,
    HostBoot,
    attest_host_reboot,
    scan_cleanup_candidates,
)
from cairn.server.db import get_conn
from cairn.server.executions import reconcile_step_retry_safe_command
from cairn.server.models import ReconcileStepRequest
from cairn.server.routers.projects import _lifecycle_resume_blockers, get_project_lifecycle
from conftest import configure_authenticated_test_client, make_config


EXECUTION_ID = "11111111-1111-4111-8111-111111111111"
SECOND_EXECUTION_ID = "22222222-2222-4222-8222-222222222222"


def _seed() -> None:
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO projects "
            "(id,title,status,bootstrap_enabled,created_at,protocol_mode,project_epoch,event_seq,"
            "authority_commitment_cutover_status,"
            "authority_commitment_cutover_project_epoch) "
            "VALUES ('p1','project','stopped',1,'2019-01-01T00:00:00Z',"
            "'strict_v1',1,0,'stopped',1)"
        )
        conn.execute(
            "INSERT INTO steps "
            "(id,project_id,description,creator,created_at,generation,reconciliation_required) "
            "VALUES ('s1','p1','step','operator','2019-01-01T00:00:00Z',2,1)"
        )
        conn.execute(
            "INSERT INTO executions "
            "(execution_id,project_id,kind,step_id,worker,owner_actor,project_epoch,generation,"
            "status,finished_at,cleanup_confirmed) "
            "VALUES (?,'p1','execute','s1','worker','dispatcher',1,1,"
            "'cancelled','2020-01-01T00:00:00Z',0)", (EXECUTION_ID,)
        )


def _source_snapshot(path: Path) -> tuple[tuple[str, ...], dict[str, tuple[bytes, int, int]], int]:
    relevant = (path, Path(str(path) + "-wal"), Path(str(path) + "-shm"))
    return (
        tuple(sorted(entry.name for entry in path.parent.iterdir())),
        {
            entry.name: (entry.read_bytes(), entry.stat().st_size, entry.stat().st_mtime_ns)
            for entry in relevant if entry.exists()
        },
        path.parent.stat().st_mtime_ns,
    )


def _observe_scratch_parents(monkeypatch, observed: list[Path]) -> None:
    if cleanup_recovery.sys.platform.startswith("linux"):
        real_create = cleanup_recovery._create_descriptor_snapshot_directory

        def observe_descriptor_create(parent_descriptor, **kwargs):
            observed.append(Path(f"/proc/self/fd/{parent_descriptor}").resolve())
            return real_create(parent_descriptor, **kwargs)

        monkeypatch.setattr(
            cleanup_recovery,
            "_create_descriptor_snapshot_directory",
            observe_descriptor_create,
        )
        return

    real_temporary_directory = cleanup_recovery.tempfile.TemporaryDirectory

    def observe_temporary_directory(*args, **kwargs):
        observed.append(Path(kwargs["dir"]).resolve())
        return real_temporary_directory(*args, **kwargs)

    monkeypatch.setattr(
        cleanup_recovery.tempfile, "TemporaryDirectory", observe_temporary_directory,
    )


def test_cli_scan_uses_explicit_database_b_without_effects_on_a_or_b(
    temp_db, tmp_path,
) -> None:
    _seed()
    selected_b = tmp_path / "selected-b.db"
    with sqlite3.connect(str(temp_db)) as source, sqlite3.connect(str(selected_b)) as target:
        source.execute("PRAGMA journal_mode=DELETE")
        source.backup(target)
        target.execute(
            "UPDATE executions SET cleanup_confirmed=1 WHERE execution_id=?", (EXECUTION_ID,),
        )
    before_a = _source_snapshot(temp_db)
    before_b = _source_snapshot(selected_b)

    result = CliRunner().invoke(
        main, ["recover-linux-cleanup", "scan", "--db-path", str(selected_b)],
    )

    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == []
    assert _source_snapshot(temp_db) == before_a
    assert _source_snapshot(selected_b) == before_b
    missing = tmp_path / "missing.db"
    failed = CliRunner().invoke(
        main, ["recover-linux-cleanup", "scan", "--db-path", str(missing)],
    )
    assert failed.exit_code != 0
    assert not missing.exists()


def _assert_swapped_copy_is_rejected(tmp_path, monkeypatch, suffix: str) -> None:
    source = tmp_path / "source" / "cairn.db"
    source.parent.mkdir()
    source.write_bytes(b"main-original")
    if suffix:
        Path(str(source) + suffix).write_bytes(b"wal-original")
    victim = Path(str(source) + suffix)
    original = victim.read_bytes()
    swapped = b"x" * len(original)
    destination = tmp_path / "private" / "cairn.db"
    destination.parent.mkdir()
    real_open = Path.open
    reads = 0

    def swapped_copy_open(path, mode="r", *args, **kwargs):
        nonlocal reads
        if path == victim and mode == "rb":
            reads += 1
            if reads == 2:
                return io.BytesIO(swapped)
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", swapped_copy_open)

    with pytest.raises(CleanupRecoveryError, match="changed during private copy"):
        cleanup_recovery._copy_stable_source_image(source, destination)
    assert real_open(victim, "rb").read() == original


def test_private_copy_digest_rejects_swapped_then_restored_main_database(
    tmp_path, monkeypatch,
) -> None:
    _assert_swapped_copy_is_rejected(tmp_path, monkeypatch, "")


def test_private_copy_digest_rejects_swapped_then_restored_wal(
    tmp_path, monkeypatch,
) -> None:
    _assert_swapped_copy_is_rejected(tmp_path, monkeypatch, "-wal")


@pytest.mark.skipif(
    not cleanup_recovery.sys.platform.startswith("linux"),
    reason="descriptor-anchored Linux scratch requires procfs mount evidence",
)
def test_scan_descriptor_anchored_scratch_rejects_parent_relocated_below_source(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    candidate = tmp_path.parent / f"{tmp_path.name}-scratch-candidate"
    nested = temp_db.parent / "existing"
    moved_candidate = nested / "moved-parent"
    candidate.mkdir()
    nested.mkdir()
    before = _source_snapshot(temp_db)
    real_create = cleanup_recovery._create_descriptor_snapshot_directory
    create_calls = 0

    monkeypatch.setattr(
        cleanup_recovery, "_scratch_parent_candidates", lambda _source: (candidate.resolve(),),
    )
    monkeypatch.setattr(
        cleanup_recovery.tempfile, "TemporaryDirectory",
        lambda *_args, **_kwargs: pytest.fail("Linux scratch must not reopen a pathname"),
    )

    def relocate_before_allocation(parent_descriptor, **kwargs):
        nonlocal create_calls
        create_calls += 1
        candidate.rename(moved_candidate)
        return real_create(parent_descriptor, **kwargs)

    monkeypatch.setattr(
        cleanup_recovery, "_create_descriptor_snapshot_directory", relocate_before_allocation,
    )
    monkeypatch.setattr(
        cleanup_recovery, "_copy_stable_source_image",
        lambda *_args, **_kwargs: pytest.fail("relocated scratch must not copy"),
    )
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("relocated scratch must not open SQLite"),
    )

    with pytest.raises(CleanupRecoveryError, match="scratch parent moved"):
        scan_cleanup_candidates(temp_db)
    assert create_calls == 1
    assert moved_candidate.is_dir() and list(moved_candidate.iterdir()) == []
    assert _source_snapshot(temp_db) == before


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="safe descriptor-relative directory operations required",
)
def test_descriptor_snapshot_rejects_replacement_before_first_use(
    tmp_path, monkeypatch,
) -> None:
    parent = tmp_path / "parent"
    parent.mkdir(mode=0o777)
    parent.chmod(0o777)
    parent_descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    real_mkdir = cleanup_recovery.os.mkdir
    mkdir_calls = 0

    def replace_before_mkdir_returns(path, mode=0o777, *, dir_fd=None):
        nonlocal mkdir_calls
        mkdir_calls += 1
        real_mkdir(path, mode=mode, dir_fd=dir_fd)
        created = parent / os.fsdecode(path)
        created.rename(parent / "moved-original")
        created.mkdir()

    monkeypatch.setattr(cleanup_recovery, "_linux_descriptor_mount_id", lambda *_args: 7)
    monkeypatch.setattr(cleanup_recovery.os, "mkdir", replace_before_mkdir_returns)
    try:
        with pytest.raises(OSError, match="protection changed"):
            cleanup_recovery._create_descriptor_snapshot_directory(
                parent_descriptor, parent_entries_protected=True,
            )
    finally:
        os.close(parent_descriptor)

    # The allocator rejects the unprotected boundary before mkdir, so no late
    # identity learned from a replacement can become scan authority.
    assert mkdir_calls == 0
    assert list(parent.iterdir()) == []


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="safe descriptor-relative directory operations required",
)
def test_descriptor_snapshot_cleanup_never_traverses_replacement_name(
    tmp_path, monkeypatch,
) -> None:
    parent = tmp_path / "parent"
    parent.mkdir()
    name = "rabbit-cleanup-snapshot-controlled"
    original = parent / name
    original.mkdir(mode=0o700)
    (original / "cairn.db").write_bytes(b"private snapshot")
    parent_descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    descriptor = os.open(original, os.O_RDONLY | os.O_DIRECTORY)
    metadata = os.fstat(descriptor)
    identity = (metadata.st_dev, metadata.st_ino)
    moved = parent / "moved-original"
    original.rename(moved)
    original.mkdir()
    (original / "sentinel").write_text("replacement", encoding="ascii")
    monkeypatch.setattr(cleanup_recovery, "_linux_descriptor_mount_id", lambda *_args: 7)

    try:
        cleanup_recovery._cleanup_descriptor_snapshot_directory(
            parent_descriptor,
            name,
            descriptor,
            identity,
            7,
            "cairn.db",
            parent_entries_protected=True,
        )
    finally:
        os.close(descriptor)
        os.close(parent_descriptor)

    assert list(moved.iterdir()) == []
    assert (original / "sentinel").read_text(encoding="ascii") == "replacement"


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="safe descriptor-relative directory operations required",
)
def test_rejected_scratch_mount_identity_is_leaked_without_rmdir(
    tmp_path, monkeypatch,
) -> None:
    parent = tmp_path / "parent"
    parent.mkdir()
    parent_descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    real_mount_id = cleanup_recovery._linux_descriptor_mount_id

    def split_mount_id(descriptor, identity):
        if descriptor == parent_descriptor:
            return 7
        return 8

    monkeypatch.setattr(cleanup_recovery, "_linux_descriptor_mount_id", split_mount_id)
    monkeypatch.setattr(
        cleanup_recovery.os,
        "rmdir",
        lambda *_args, **_kwargs: pytest.fail("rejected identity must not authorize rmdir"),
    )
    try:
        with pytest.raises(OSError, match="changed before use"):
            cleanup_recovery._create_descriptor_snapshot_directory(
                parent_descriptor,
                expected_parent_mount_id=7,
                parent_entries_protected=True,
            )
    finally:
        monkeypatch.setattr(
            cleanup_recovery, "_linux_descriptor_mount_id", real_mount_id,
        )
        os.close(parent_descriptor)

    leaked = list(parent.iterdir())
    assert len(leaked) == 1 and leaked[0].is_dir()


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="safe descriptor-relative directory operations required",
)
def test_unprotected_parent_never_reaches_rmdir_replacement_window(
    tmp_path, monkeypatch,
) -> None:
    parent = tmp_path / "shared"
    parent.mkdir(mode=0o777)
    parent.chmod(0o777)
    original = parent / "rabbit-cleanup-snapshot-controlled"
    original.mkdir(mode=0o700)
    parent_descriptor = os.open(parent, os.O_RDONLY | os.O_DIRECTORY)
    descriptor = os.open(original, os.O_RDONLY | os.O_DIRECTORY)
    metadata = os.fstat(descriptor)
    identity = (metadata.st_dev, metadata.st_ino)
    real_rmdir = cleanup_recovery.os.rmdir
    rmdir_calls = 0

    def replace_empty_at_rmdir(path, *, dir_fd=None):
        nonlocal rmdir_calls
        rmdir_calls += 1
        original.rename(parent / "moved-original")
        original.mkdir()
        return real_rmdir(path, dir_fd=dir_fd)

    monkeypatch.setattr(cleanup_recovery, "_linux_descriptor_mount_id", lambda *_args: 7)
    monkeypatch.setattr(cleanup_recovery.os, "rmdir", replace_empty_at_rmdir)
    try:
        cleanup_recovery._remove_empty_original_directory(
            parent_descriptor,
            original.name,
            identity,
            7,
            parent_entries_protected=True,
        )
    finally:
        os.close(descriptor)
        os.close(parent_descriptor)

    assert rmdir_calls == 0
    assert original.is_dir()


@pytest.mark.parametrize(
    ("parent_mode", "parent_owner", "entry_owner", "accepted"),
    (
        (0o700, 1000, 1000, True),
        (0o755, 0, 2345, True),
        (0o1777, 0, 1000, True),
        (0o1770, 1000, 0, True),
        (0o777, 0, 1000, False),
        (0o1777, 0, 2345, False),
        (0o755, 2345, 1000, False),
        (0o1777, 2345, 1000, False),
    ),
    ids=(
        "private-same-uid",
        "root-owned-nonshared",
        "root-sticky-own-entry",
        "same-uid-sticky-trusted-entry",
        "nonsticky-shared",
        "sticky-foreign-entry",
        "foreign-owner-nonshared",
        "foreign-owner-sticky",
    ),
)
def test_linux_rename_boundary_policy_covers_every_accepted_mode(
    parent_mode, parent_owner, entry_owner, accepted,
) -> None:
    assert cleanup_recovery._linux_entry_boundary_is_protected(
        stat.S_IFDIR | parent_mode,
        parent_owner,
        entry_owner,
        effective_uid=1000,
    ) is accepted


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ) or not hasattr(os, "symlink"),
    reason="component-wise no-symlink directory opens required",
)
def test_linux_candidate_open_rejects_intermediate_symlink_swap(
    tmp_path, monkeypatch,
) -> None:
    safe = tmp_path / "safe"
    ancestor = safe / "ancestor"
    candidate = ancestor / "candidate"
    candidate.mkdir(parents=True)
    moved = safe / "opened-ancestor"
    source_candidate = tmp_path / "source" / "sub" / "candidate"
    source_candidate.mkdir(parents=True)
    real_open = cleanup_recovery.os.open
    swapped = False

    def swap_intermediate(path, flags, *args, dir_fd=None, **kwargs):
        nonlocal swapped
        if not swapped and path == "ancestor" and dir_fd is not None:
            swapped = True
            ancestor.rename(moved)
            ancestor.symlink_to(source_candidate.parent, target_is_directory=True)
        return real_open(path, flags, *args, dir_fd=dir_fd, **kwargs)

    monkeypatch.setattr(cleanup_recovery.os, "open", swap_intermediate)

    with pytest.raises(OSError):
        cleanup_recovery._open_linux_directory_components(candidate)
    assert swapped
    assert list(source_candidate.iterdir()) == []
    assert (moved / "candidate").is_dir()


def test_scan_scratch_root_equal_to_source_parent_has_zero_source_effects(
    temp_db, monkeypatch,
) -> None:
    _seed()
    before = _source_snapshot(temp_db)
    scratch_parents: list[Path] = []
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(temp_db.parent))
    _observe_scratch_parents(monkeypatch, scratch_parents)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert scratch_parents and temp_db.parent.resolve() not in scratch_parents
    assert _source_snapshot(temp_db) == before


def test_scan_rejects_identity_alias_before_scratch_creation_or_sqlite_open(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    alias = tmp_path.parent / f"{tmp_path.name}-identity-alias"
    alias.mkdir()
    before = _source_snapshot(temp_db)
    real_samefile = cleanup_recovery.os.path.samefile
    real_connect = cleanup_recovery.sqlite3.connect
    scratch_parents: list[Path] = []
    connected: list[Path] = []
    alias_pair = {alias.resolve(), temp_db.parent.resolve()}
    source_identity = cleanup_recovery._directory_identity(temp_db.parent.resolve())
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(alias))

    def identity_alias(first, second):
        if {Path(first).resolve(), Path(second).resolve()} == alias_pair:
            return True
        return real_samefile(first, second)

    def observe_connect(database, *args, **kwargs):
        connected.append(Path(database).resolve())
        return real_connect(database, *args, **kwargs)

    if cleanup_recovery.sys.platform.startswith("linux"):
        real_component_open = cleanup_recovery._open_linux_directory_components

        def open_identity_alias(path):
            opened = real_component_open(path)
            if path == alias.resolve():
                return cleanup_recovery._OpenedLinuxDirectory(
                    opened.path, opened.descriptor, opened.identity, opened.mount_id,
                    opened.ancestor_identities + (source_identity,),
                )
            return opened

        monkeypatch.setattr(
            cleanup_recovery, "_open_linux_directory_components", open_identity_alias,
        )
    else:
        monkeypatch.setattr(cleanup_recovery.os.path, "samefile", identity_alias)
    _observe_scratch_parents(monkeypatch, scratch_parents)
    monkeypatch.setattr(cleanup_recovery.sqlite3, "connect", observe_connect)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert scratch_parents and alias.resolve() not in scratch_parents
    assert len(connected) == 1
    assert connected[0] != temp_db.resolve()
    assert temp_db.parent.resolve() not in connected[0].parents
    assert _source_snapshot(temp_db) == before


@pytest.mark.skipif(
    not cleanup_recovery.sys.platform.startswith("linux")
    or not all(hasattr(cleanup_recovery.os, name) for name in ("major", "minor")),
    reason="Linux device and mount identity required",
)
def test_scan_rejects_linux_bind_backing_alias_before_scratch_creation(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    alias = tmp_path.parent / f"{tmp_path.name}-bind-alias"
    alias.mkdir()
    before = _source_snapshot(temp_db)
    real_connect = cleanup_recovery.sqlite3.connect
    scratch_parents: list[Path] = []
    connected: list[Path] = []
    device = temp_db.parent.stat().st_dev
    device_numbers = (cleanup_recovery.os.major(device), cleanup_recovery.os.minor(device))
    mounts = (
        cleanup_recovery._LinuxMount(1, device_numbers, Path("/"), Path("/")),
        cleanup_recovery._LinuxMount(
            2, device_numbers, Path("/backing/source-parent"), temp_db.parent.resolve(),
        ),
        cleanup_recovery._LinuxMount(
            3, device_numbers, Path("/backing/source-parent"), alias.resolve(),
        ),
    )
    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: mounts)
    monkeypatch.setattr(
        cleanup_recovery, "_linux_directory_mount_id",
        lambda path, _identity: (
            2 if path == temp_db.parent.resolve()
            else 3 if path == alias.resolve()
            else 1
        ),
    )
    source_identity = cleanup_recovery._directory_identity(temp_db.parent.resolve())
    alias_identity = cleanup_recovery._directory_identity(alias.resolve())
    monkeypatch.setattr(
        cleanup_recovery, "_linux_descriptor_mount_id",
        lambda _descriptor, identity: (
            2 if identity == source_identity else 3 if identity == alias_identity else 1
        ),
    )
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(alias))

    def observe_connect(database, *args, **kwargs):
        connected.append(Path(database).resolve())
        return real_connect(database, *args, **kwargs)

    _observe_scratch_parents(monkeypatch, scratch_parents)
    monkeypatch.setattr(cleanup_recovery.sqlite3, "connect", observe_connect)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert scratch_parents and alias.resolve() not in scratch_parents
    assert len(connected) == 1
    assert connected[0] != temp_db.resolve()
    assert temp_db.parent.resolve() not in connected[0].parents
    assert _source_snapshot(temp_db) == before


@pytest.mark.skipif(
    not cleanup_recovery.sys.platform.startswith("linux")
    or not all(hasattr(cleanup_recovery.os, name) for name in ("major", "minor", "makedev")),
    reason="Linux device and mount identity required",
)
def test_scan_rejects_alias_of_different_device_nested_mount_before_scratch_creation(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    nested_mount = temp_db.parent / "nested-mount"
    nested_mount.mkdir()
    alias = tmp_path.parent / f"{tmp_path.name}-nested-bind-alias"
    alias.mkdir()
    before = _source_snapshot(temp_db)
    real_identity = cleanup_recovery._directory_identity
    real_connect = cleanup_recovery.sqlite3.connect
    source_device = temp_db.parent.stat().st_dev
    source_numbers = (
        cleanup_recovery.os.major(source_device), cleanup_recovery.os.minor(source_device),
    )
    nested_numbers = (source_numbers[0], source_numbers[1] + 1)
    nested_device = cleanup_recovery.os.makedev(*nested_numbers)
    mounts = (
        cleanup_recovery._LinuxMount(1, source_numbers, Path("/"), Path("/")),
        cleanup_recovery._LinuxMount(
            2, nested_numbers, Path("/nested-volume"), nested_mount.resolve(),
        ),
        cleanup_recovery._LinuxMount(
            3, nested_numbers, Path("/nested-volume"), alias.resolve(),
        ),
    )
    scratch_parents: list[Path] = []
    connected: list[Path] = []

    def mounted_identity(path):
        device, inode = real_identity(path)
        if path in {alias.resolve(), nested_mount.resolve()}:
            return nested_device, inode
        return device, inode

    def observe_connect(database, *args, **kwargs):
        private = Path(database).resolve()
        connected.append(private)
        assert private != temp_db.resolve()
        assert alias.resolve() not in private.parents
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: mounts)
    monkeypatch.setattr(
        cleanup_recovery, "_linux_directory_mount_id",
        lambda path, _identity: 3 if path == alias.resolve() else 1,
    )
    monkeypatch.setattr(cleanup_recovery, "_linux_descriptor_mount_id", lambda *_args: 1)
    monkeypatch.setattr(cleanup_recovery, "_directory_identity", mounted_identity)
    real_component_open = cleanup_recovery._open_linux_directory_components

    def open_mounted_alias(path):
        opened = real_component_open(path)
        if path == alias.resolve():
            return cleanup_recovery._OpenedLinuxDirectory(
                opened.path, opened.descriptor,
                (nested_device, opened.identity[1]), opened.mount_id,
                opened.ancestor_identities,
            )
        return opened

    monkeypatch.setattr(
        cleanup_recovery, "_open_linux_directory_components", open_mounted_alias,
    )
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(alias))
    _observe_scratch_parents(monkeypatch, scratch_parents)
    monkeypatch.setattr(cleanup_recovery.sqlite3, "connect", observe_connect)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert scratch_parents and alias.resolve() not in scratch_parents
    assert len(connected) == 1
    assert _source_snapshot(temp_db) == before


@pytest.mark.skipif(
    not cleanup_recovery.sys.platform.startswith("linux")
    or not all(hasattr(cleanup_recovery.os, name) for name in ("major", "minor")),
    reason="Linux device and mount identity required",
)
def test_scan_rejects_backing_alias_hidden_beneath_visible_overmount_before_effects(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    alias = tmp_path.parent / f"{tmp_path.name}-hidden-overmount-alias"
    candidate = alias / "hidden-child" / "candidate"
    candidate.mkdir(parents=True)
    before = _source_snapshot(temp_db)
    device = temp_db.parent.stat().st_dev
    device_numbers = (cleanup_recovery.os.major(device), cleanup_recovery.os.minor(device))
    source_backing = Path("/source-backing")
    mounts = (
        cleanup_recovery._LinuxMount(2, device_numbers, source_backing, temp_db.parent.resolve()),
        cleanup_recovery._LinuxMount(
            4, device_numbers, source_backing / "visible-descendant", alias.resolve(),
        ),
        # This lexically deeper mount is hidden by mount 4, but remains in mountinfo.
        cleanup_recovery._LinuxMount(
            5, device_numbers, Path("/unrelated"), alias.resolve() / "hidden-child",
        ),
    )

    def visible_mount_id(path, _identity):
        if path == temp_db.parent.resolve():
            return 2
        if path == candidate.resolve():
            return 4
        return None

    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: mounts)
    monkeypatch.setattr(cleanup_recovery, "_linux_directory_mount_id", visible_mount_id)
    source_identity = cleanup_recovery._directory_identity(temp_db.parent.resolve())
    candidate_identity = cleanup_recovery._directory_identity(candidate.resolve())
    monkeypatch.setattr(
        cleanup_recovery, "_linux_descriptor_mount_id",
        lambda _descriptor, identity: (
            2 if identity == source_identity else 4 if identity == candidate_identity else None
        ),
    )
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(candidate))
    monkeypatch.setattr(
        cleanup_recovery.tempfile, "TemporaryDirectory",
        lambda *_args, **_kwargs: pytest.fail("backing alias must not create scratch"),
    )
    monkeypatch.setattr(
        cleanup_recovery, "_create_descriptor_snapshot_directory",
        lambda *_args, **_kwargs: pytest.fail("backing alias must not create scratch"),
    )
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("backing alias must not open SQLite"),
    )

    with pytest.raises(CleanupRecoveryError, match="no safe writable scratch"):
        scan_cleanup_candidates(temp_db)
    assert _source_snapshot(temp_db) == before


@pytest.mark.skipif(
    not all(hasattr(cleanup_recovery.os, name) for name in ("major", "minor")),
    reason="POSIX device-number conversion required",
)
def test_linux_backing_location_requires_one_exact_mount_id(tmp_path, monkeypatch) -> None:
    identity = cleanup_recovery._directory_identity(tmp_path)
    device = (cleanup_recovery.os.major(identity[0]), cleanup_recovery.os.minor(identity[0]))
    mount = cleanup_recovery._LinuxMount(17, device, Path("/backing"), tmp_path)
    monkeypatch.setattr(cleanup_recovery, "_linux_directory_mount_id", lambda *_args: 17)

    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: ())
    assert cleanup_recovery._linux_backing_location(tmp_path, identity, ()) is None
    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: (mount, mount))
    assert cleanup_recovery._linux_backing_location(tmp_path, identity, (mount, mount)) is None


def _scan_proc_evidence_allocation_count(
    temp_db: Path,
    tmp_path: Path,
    monkeypatch,
    mountinfo: bytes,
    fdinfo: bytes = b"pos:\t0\nmnt_id:\t17\n",
) -> int:
    candidate = tmp_path.parent / f"{tmp_path.name}-proc-evidence-scratch"
    candidate.mkdir(exist_ok=True)
    before = _source_snapshot(temp_db)
    allocations = 0

    def read_proc(path: Path, _limit: int) -> bytes:
        if path == Path("/proc/self/mountinfo"):
            return mountinfo
        if str(path).startswith("/proc/self/fdinfo/"):
            return fdinfo
        raise AssertionError(f"unexpected proc evidence path: {path}")

    def observe_allocation(_parent_descriptor, **_kwargs):
        nonlocal allocations
        allocations += 1
        raise PermissionError("stop after proving allocation was reached")

    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(cleanup_recovery, "_read_bounded_bytes", read_proc)
    monkeypatch.setattr(
        cleanup_recovery, "_linux_descriptor_path", lambda _descriptor: candidate.resolve(),
    )
    monkeypatch.setattr(
        cleanup_recovery, "_scratch_parent_candidates", lambda _source: (candidate.resolve(),),
    )
    monkeypatch.setattr(
        cleanup_recovery, "_create_descriptor_snapshot_directory", observe_allocation,
    )
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("proc-evidence test stops before SQLite"),
    )

    with pytest.raises(CleanupRecoveryError, match="no safe writable scratch"):
        scan_cleanup_candidates(temp_db)
    assert _source_snapshot(temp_db) == before
    return allocations


def _valid_mountinfo_for(path: Path) -> bytes:
    device = path.stat().st_dev
    return (
        f"17 1 {os.major(device)}:{os.minor(device)} / / rw,nosuid "
        "shared:1 future-optional-tag - ext4 /dev/root rw,errors=remount-ro\n"
    ).encode("ascii")


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("major", "minor", "O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="POSIX descriptor and device evidence required",
)
def test_valid_raw_proc_control_reaches_scratch_allocation(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    assert _scan_proc_evidence_allocation_count(
        temp_db,
        tmp_path,
        monkeypatch,
        _valid_mountinfo_for(temp_db),
        b"pos:\t0\nmnt_id: \t17\t \nfuture_field:\tvalue\n",
    ) == 1


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("major", "minor", "O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="POSIX descriptor and device evidence required",
)
@pytest.mark.parametrize(
    "mutation",
    (
        lambda row: row.replace(b"17 1 ", b"1_7 1 ", 1),
        lambda row: row.replace(b"17 1 ", b"17 0 ", 1),
        lambda row: row.replace(b"17 1 ", b"123456789012345678901 1 ", 1),
        lambda row: row.replace(b":", b"::", 1),
        lambda row: row.replace(b" / / rw,nosuid", b" relative / rw,nosuid", 1),
        lambda row: row.replace(b" / / rw,nosuid", b" / relative rw,nosuid", 1),
        lambda row: row.replace(b"rw,nosuid", b"bogus,nosuid", 1),
        lambda row: row.replace(b" - ext4", b" ext4", 1),
        lambda row: row.replace(b"rw,errors=remount-ro", b"bogus,errors=remount-ro", 1),
        lambda row: row + row.replace(b"17 1 ", b"17 2 ", 1),
        lambda row: row + row.replace(b"17 1 ", b"18 1 ", 1).replace(
            b" / / rw,nosuid", b" / /impossible\0mount rw,nosuid", 1,
        ),
    ),
    ids=(
        "mount-id", "zero-parent-id", "bounded-mount-id", "major-minor",
        "relative-root", "relative-mountpoint", "mount-options", "separator",
        "super-options", "duplicate-mount-id", "nul-mountpoint",
    ),
)
def test_each_malformed_mountinfo_field_blocks_the_control_before_allocation(
    temp_db, tmp_path, monkeypatch, mutation,
) -> None:
    _seed()
    valid = _valid_mountinfo_for(temp_db)
    assert _scan_proc_evidence_allocation_count(
        temp_db, tmp_path, monkeypatch, mutation(valid),
    ) == 0


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("major", "minor", "O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="POSIX descriptor and device evidence required",
)
@pytest.mark.parametrize(
    "fdinfo",
    (
        b"pos:\t0\n",
        b"mnt_id:\n",
        b"mnt_id:\tnot-a-number\n",
        b"mnt_id:\t1_7\n",
        b"mnt_id:\t+17\n",
        b"mnt_id:\t-17\n",
        "mnt_id:\t١٧\n".encode("utf-8"),
        b"mnt_id:\t0\n",
        b"mnt_id:\t123456789012345678901\n",
        b"mnt_id:\t17\nmnt_id:\t17\n",
        b"mnt_id:\t17\r\n",
        b"mnt_id:\v17\n",
        b"mnt_id:\t17\f\n",
    ),
)
def test_each_malformed_fdinfo_field_blocks_the_control_before_allocation(
    temp_db, tmp_path, monkeypatch, fdinfo,
) -> None:
    _seed()
    assert _scan_proc_evidence_allocation_count(
        temp_db, tmp_path, monkeypatch, _valid_mountinfo_for(temp_db), fdinfo,
    ) == 0


def test_proc_evidence_reader_enforces_byte_bound(tmp_path) -> None:
    evidence = tmp_path / "proc-evidence"
    evidence.write_bytes(b"12345")

    assert cleanup_recovery._read_bounded_bytes(evidence, 5) == b"12345"
    with pytest.raises(ValueError, match="exceeds its bound"):
        cleanup_recovery._read_bounded_bytes(evidence, 4)


def test_mountinfo_bytes_accept_non_utf8_cr_and_forward_optional_tags(
    monkeypatch,
) -> None:
    evidence = (
        b"17 1 0:1 /root/\xff\\040space\\134slash "
        b"/mnt/name\rpart\\011tab\\012line rw shared:1 master:2 future:tag "
        b"- ext4 /dev/root rw\n"
    )
    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(
        cleanup_recovery, "_read_bounded_bytes", lambda path, _limit: evidence,
    )

    mounts = cleanup_recovery._linux_mounts()

    assert mounts is not None and len(mounts) == 1
    assert os.fsencode(mounts[0].root) == b"/root/\xff space\\slash"
    assert os.fsencode(mounts[0].mountpoint) == b"/mnt/name\rpart\ttab\nline"


@pytest.mark.skipif(
    not all(
        hasattr(cleanup_recovery.os, name)
        for name in ("O_CLOEXEC", "O_DIRECTORY", "O_NOFOLLOW")
    ),
    reason="safe directory-open flags required",
)
@pytest.mark.parametrize(
    "fdinfo",
    (
        "pos:\t0\n",
        "mnt_id:\n",
        "mnt_id:\tnot-a-number\n",
        "mnt_id:\t1_7\n",
        "mnt_id:\t+17\n",
        "mnt_id:\t-17\n",
        "mnt_id:\t١٧\n",
        "mnt_id:\t0\n",
        "mnt_id:\t12\nmnt_id:\t12\n",
    ),
)
def test_linux_directory_mount_id_rejects_missing_or_malformed_fdinfo(
    tmp_path, monkeypatch, fdinfo,
) -> None:
    identity = cleanup_recovery._directory_identity(tmp_path)
    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(
        cleanup_recovery, "_read_bounded_bytes",
        lambda path, _limit: fdinfo.encode("utf-8"),
    )

    assert cleanup_recovery._linux_directory_mount_id(tmp_path, identity) is None


def test_linux_directory_mount_id_rejects_changed_directory_identity(
    tmp_path, monkeypatch,
) -> None:
    device, inode = cleanup_recovery._directory_identity(tmp_path)
    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(
        cleanup_recovery, "_read_bounded_bytes",
        lambda *_args, **_kwargs: pytest.fail("mismatched descriptor must reject before fdinfo"),
    )

    assert cleanup_recovery._linux_directory_mount_id(tmp_path, (device, inode + 1)) is None


def test_scan_rejects_case_alias_descendant_before_scratch_creation(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    case_spelling = tmp_path.parent / f"{tmp_path.name}-Source"
    alias = case_spelling / "cache"
    alias.mkdir(parents=True)
    before = _source_snapshot(temp_db)
    real_identity = cleanup_recovery._directory_identity
    real_connect = cleanup_recovery.sqlite3.connect
    source_identity = real_identity(temp_db.parent)
    scratch_parents: list[Path] = []
    connected: list[Path] = []

    def case_insensitive_identity(path):
        if path == case_spelling.resolve():
            return source_identity
        return real_identity(path)

    def observe_connect(database, *args, **kwargs):
        private = Path(database).resolve()
        connected.append(private)
        assert case_spelling.resolve() not in private.parents
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(cleanup_recovery, "_directory_identity", case_insensitive_identity)
    monkeypatch.setattr(cleanup_recovery.tempfile, "tempdir", str(alias))
    if cleanup_recovery.sys.platform.startswith("linux"):
        real_component_open = cleanup_recovery._open_linux_directory_components

        def open_case_alias(path):
            opened = real_component_open(path)
            if path == alias.resolve():
                return cleanup_recovery._OpenedLinuxDirectory(
                    opened.path, opened.descriptor, opened.identity, opened.mount_id,
                    opened.ancestor_identities + (source_identity,),
                )
            return opened

        monkeypatch.setattr(
            cleanup_recovery, "_open_linux_directory_components", open_case_alias,
        )
    _observe_scratch_parents(monkeypatch, scratch_parents)
    monkeypatch.setattr(cleanup_recovery.sqlite3, "connect", observe_connect)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert scratch_parents and alias.resolve() not in scratch_parents
    assert len(connected) == 1
    assert _source_snapshot(temp_db) == before


def test_scan_fails_closed_before_creation_when_linux_mount_identity_is_unavailable(
    temp_db, monkeypatch,
) -> None:
    _seed()
    before = _source_snapshot(temp_db)
    real_directory_identity = cleanup_recovery._directory_identity
    source_device = temp_db.parent.stat().st_dev

    def same_device_identity(path):
        _, inode = real_directory_identity(path)
        return source_device, inode

    monkeypatch.setattr(cleanup_recovery.sys, "platform", "linux")
    monkeypatch.setattr(cleanup_recovery, "_linux_mounts", lambda: None)
    monkeypatch.setattr(cleanup_recovery, "_directory_identity", same_device_identity)
    monkeypatch.setattr(
        cleanup_recovery.tempfile, "TemporaryDirectory",
        lambda *_args, **_kwargs: pytest.fail("unverified scratch must not be created"),
    )
    monkeypatch.setattr(
        cleanup_recovery, "_create_descriptor_snapshot_directory",
        lambda *_args, **_kwargs: pytest.fail("unverified scratch must not be created"),
    )
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("SQLite must not open without private storage"),
    )

    with pytest.raises(CleanupRecoveryError, match="no safe writable scratch"):
        scan_cleanup_candidates(temp_db)
    assert _source_snapshot(temp_db) == before


def test_scan_private_wal_image_uses_candidate_changing_wal_and_has_zero_source_effects(
    temp_db,
) -> None:
    _seed()
    source = sqlite3.connect(str(temp_db))
    try:
        source.execute("PRAGMA journal_mode=WAL")
        source.execute("PRAGMA wal_autocheckpoint=0")
        source.execute(
            "UPDATE executions SET cleanup_confirmed=1 WHERE execution_id=?", (EXECUTION_ID,),
        )
        source.commit()
        before = _source_snapshot(temp_db)

        assert scan_cleanup_candidates(temp_db) == []
        assert _source_snapshot(temp_db) == before
    finally:
        source.close()


def test_scan_sqlite_opens_only_the_private_image(temp_db, monkeypatch) -> None:
    _seed()
    real_connect = cleanup_recovery.sqlite3.connect
    connected: list[Path] = []

    def observe_connect(database, *args, **kwargs):
        connected.append(Path(database).resolve())
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(cleanup_recovery.sqlite3, "connect", observe_connect)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert len(connected) == 1
    assert connected[0] != temp_db.resolve()
    assert temp_db.parent.resolve() not in connected[0].parents


def test_scan_closes_private_sqlite_before_scratch_cleanup(
    temp_db, monkeypatch,
) -> None:
    _seed()
    real_connect = cleanup_recovery.sqlite3.connect
    real_temporary_directory = cleanup_recovery.tempfile.TemporaryDirectory
    events: list[str] = []

    class ConnectionProxy:
        def __init__(self, connection):
            object.__setattr__(self, "connection", connection)

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def __setattr__(self, name, value):
            setattr(self.connection, name, value)

        def close(self):
            events.append("sqlite-close")
            self.connection.close()

    class TemporaryDirectoryProxy:
        def __init__(self, *args, **kwargs):
            self.temporary = real_temporary_directory(*args, **kwargs)

        def __enter__(self):
            return self.temporary.__enter__()

        def __exit__(self, exc_type, exc, traceback):
            events.append("scratch-cleanup")
            assert events[0] == "sqlite-close"
            return self.temporary.__exit__(exc_type, exc, traceback)

    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda database, *args, **kwargs: ConnectionProxy(
            real_connect(database, *args, **kwargs)
        ),
    )
    if cleanup_recovery.sys.platform.startswith("linux"):
        real_cleanup = cleanup_recovery._cleanup_descriptor_snapshot_directory

        def observe_cleanup(*args, **kwargs):
            events.append("scratch-cleanup")
            assert events[0] == "sqlite-close"
            return real_cleanup(*args, **kwargs)

        monkeypatch.setattr(
            cleanup_recovery, "_cleanup_descriptor_snapshot_directory", observe_cleanup,
        )
    else:
        monkeypatch.setattr(
            cleanup_recovery.tempfile, "TemporaryDirectory", TemporaryDirectoryProxy,
        )

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]
    assert events == ["sqlite-close", "scratch-cleanup"]


def test_scan_rejects_unsupported_sidecar_before_sqlite_open(temp_db, monkeypatch) -> None:
    _seed()
    Path(str(temp_db) + "-journal").write_bytes(b"unsupported")
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("source must not be SQLite-opened"),
    )

    with pytest.raises(CleanupRecoveryError, match="unsupported SQLite recovery sidecar"):
        scan_cleanup_candidates(temp_db)


def test_scan_rejects_source_change_during_capture(temp_db, monkeypatch) -> None:
    _seed()
    original_state = cleanup_recovery._source_image_state
    calls = 0

    def changing_state(path):
        nonlocal calls
        calls += 1
        if calls == 2:
            path.write_bytes(path.read_bytes() + b"changed")
        return original_state(path)

    monkeypatch.setattr(cleanup_recovery, "_source_image_state", changing_state)

    with pytest.raises(CleanupRecoveryError, match="changed during capture"):
        scan_cleanup_candidates(temp_db)


def test_scan_accepts_stopped_database_with_candidate_change_only_in_wal(
    temp_db, tmp_path,
) -> None:
    _seed()
    stopped = tmp_path / "stopped-wal.db"
    source = sqlite3.connect(str(temp_db))
    try:
        source.execute("PRAGMA journal_mode=WAL")
        source.execute("PRAGMA wal_autocheckpoint=0")
        source.execute(
            "UPDATE executions SET cleanup_confirmed=1 WHERE execution_id=?", (EXECUTION_ID,),
        )
        source.commit()
        shutil.copy2(temp_db, stopped)
        shutil.copy2(Path(str(temp_db) + "-wal"), Path(str(stopped) + "-wal"))
    finally:
        source.close()

    assert scan_cleanup_candidates(stopped) == []


def test_scan_accepts_wal_mode_without_sidecars(temp_db) -> None:
    _seed()
    with sqlite3.connect(str(temp_db)) as source:
        source.execute("PRAGMA journal_mode=WAL")
        source.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    Path(str(temp_db) + "-wal").unlink(missing_ok=True)
    Path(str(temp_db) + "-shm").unlink(missing_ok=True)

    assert [item["execution_id"] for item in scan_cleanup_candidates(temp_db)] == [EXECUTION_ID]


def test_scan_fails_closed_when_no_safe_scratch_parent_is_writable(
    temp_db, monkeypatch,
) -> None:
    _seed()
    before = _source_snapshot(temp_db)
    monkeypatch.setattr(
        cleanup_recovery.tempfile, "TemporaryDirectory",
        lambda *args, **kwargs: (_ for _ in ()).throw(PermissionError("denied")),
    )
    monkeypatch.setattr(
        cleanup_recovery,
        "_create_descriptor_snapshot_directory",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(PermissionError("denied")),
    )
    monkeypatch.setattr(
        cleanup_recovery.sqlite3, "connect",
        lambda *_args, **_kwargs: pytest.fail("SQLite must not open without private storage"),
    )

    with pytest.raises(CleanupRecoveryError, match="no safe writable scratch"):
        scan_cleanup_candidates(temp_db)
    assert _source_snapshot(temp_db) == before


@pytest.mark.parametrize("finished_at", ["2020-01-01T00:00:00Z", "2020-01-01T00:00:00.123456+00:00"])
def test_scan_is_read_only_and_attestation_preserves_supervisor_cleanup_bit(
    temp_db, monkeypatch, finished_at,
) -> None:
    _seed()
    with get_conn() as conn:
        conn.execute("UPDATE executions SET finished_at=? WHERE execution_id=?", (finished_at, EXECUTION_ID))
    monkeypatch.setattr(
        cleanup_recovery,
        "current_linux_boot",
        lambda: HostBoot(
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
        ),
    )
    assert [item["execution_id"] for item in scan_cleanup_candidates()] == [EXECUTION_ID]
    with get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0

    result = attest_host_reboot(
        execution_id=EXECUTION_ID,
        expected_project_id="p1",
        expected_boot_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        operator_id="operator:alice",
        idempotency_key="recovery-key",
        note="dispatcher was stopped for the host reboot",
        confirm_host_boundary=True,
    )
    monkeypatch.setattr(
        cleanup_recovery,
        "current_linux_boot",
        lambda: HostBoot(
            "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            datetime(2025, 1, 1, tzinfo=timezone.utc),
        ),
    )
    replay = attest_host_reboot(
        execution_id=EXECUTION_ID,
        expected_project_id="p1",
        expected_boot_id="aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        operator_id="operator:alice",
        idempotency_key="recovery-key",
        note="dispatcher was stopped for the host reboot",
        confirm_host_boundary=True,
    )
    assert replay == result
    with get_conn() as conn:
        execution = conn.execute(
            "SELECT cleanup_confirmed,status FROM executions WHERE execution_id=?", (EXECUTION_ID,)
        ).fetchone()
        step = conn.execute(
            "SELECT reconciliation_required FROM steps WHERE id='s1' AND project_id='p1'"
        ).fetchone()
        event = conn.execute("SELECT type,payload_json,actor_id FROM events").fetchone()
    assert dict(execution) == {"cleanup_confirmed": 0, "status": "cancelled"}
    assert result["cleanup_confirmed"] is False
    assert result["cleanup_resolution"] == "host_reboot_attestation"
    assert scan_cleanup_candidates() == []
    lifecycle = get_project_lifecycle("p1")
    assert lifecycle.executions[0].cleanup_confirmed is False
    assert lifecycle.executions[0].cleanup_resolution == "host_reboot_attestation"
    assert lifecycle.executions[0].blockers == ["reconciliation_required"]
    assert step["reconciliation_required"] == 1
    assert event["type"] == "cleanup.recovery_attested"
    assert event["actor_id"] == "operator:alice"
    assert '"reaped"' not in event["payload_json"]
    assert '"supervisor_id"' not in event["payload_json"]


@pytest.fixture
def process_absence_request(temp_db, tmp_path, monkeypatch):
    _seed()
    scope = local_process_absence.LocalProcessAbsenceScope(1000, tmp_path / "runtime", (), ())
    monkeypatch.setattr(local_process_absence, "local_process_absence_scope", lambda *_: scope)
    evidence = {
        "method": local_process_absence.PROCESS_ABSENCE_SCAN_METHOD, "scope_sha256": scope.signature,
        "process_table_sha256": "a" * 64, "uid": scope.uid, "inspected_count": 2, "matching_pids": [],
    }
    monkeypatch.setattr(local_process_absence, "observe_local_process_absence", lambda _: evidence)
    return dict(db_path=temp_db, runtime_root=scope.runtime_root, config=make_config(),
                execution_id=EXECUTION_ID, expected_project_id="p1", operator_id="operator:test",
                idempotency_key="absence", note="reviewed the local process table", confirm_process_absence=True), evidence


@pytest.mark.parametrize("damage", [
    "BEFORE INSERT ON events WHEN NEW.type='cleanup.process_absence_attested' BEGIN SELECT RAISE(IGNORE); END",
    "AFTER INSERT ON receipts BEGIN UPDATE executions SET cleanup_confirmed=1 WHERE execution_id=NEW.execution_id; END",
    "AFTER INSERT ON receipts BEGIN UPDATE projects SET event_seq=event_seq+1 WHERE id=NEW.project_id; END",
    "AFTER INSERT ON receipts BEGIN UPDATE receipts SET response_body_json='{}' WHERE rowid=NEW.rowid; END",
], ids=["ignored-event", "changed-cleanup", "changed-sequence", "changed-receipt"])
def test_process_absence_verifies_stored_attestation_before_commit(process_absence_request, damage):
    params, _ = process_absence_request
    with get_conn() as conn:
        conn.execute(f"CREATE TRIGGER damage_process_attestation {damage}")
    with pytest.raises(CleanupRecoveryError):
        cleanup_recovery.attest_process_absence(**params)
    with get_conn() as conn:
        assert conn.execute("SELECT event_seq FROM projects WHERE id='p1'").fetchone()[0] == 0
        assert conn.execute("SELECT cleanup_confirmed FROM executions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0


@pytest.mark.parametrize("change", [
    "UPDATE counters SET value=value+1 WHERE name='project'",
    "UPDATE projects SET project_epoch=project_epoch+1 WHERE id='p1'",
    "UPDATE projects SET status='completed' WHERE id='p1'",
    "UPDATE executions SET generation=generation+1",
    "UPDATE executions SET owner_actor='other'",
    "INSERT INTO executions (execution_id, project_id, kind, worker, owner_actor, project_epoch, generation, status) "
    "VALUES ('other', 'p1', 'decide', 'worker', 'dispatcher', 1, 2, 'claimed')",
], ids=["unrelated-write", "project-epoch", "project-status", "generation", "owner", "active-sibling"])
def test_process_absence_scan_allows_writer_and_rechecks_authority(process_absence_request, monkeypatch, change):
    params, evidence = process_absence_request
    writes = []

    def scan(scope):
        with pytest.raises(RuntimeError, match="already owns runtime root"), local_dispatcher_lock(scope.runtime_root):
            pytest.fail("the dispatcher instance lock must cover the scan")
        with sqlite3.connect(params["db_path"], timeout=0) as writer:
            writer.execute(change)
        writes.append(change)
        return evidence

    monkeypatch.setattr(local_process_absence, "observe_local_process_absence", scan)
    unrelated = change.startswith("UPDATE counters")
    if unrelated:
        result = cleanup_recovery.attest_process_absence(**params)
        assert result["cleanup_resolution"] == "process_absence_attestation"
        assert cleanup_recovery.attest_process_absence(**params) == result
    else:
        with pytest.raises(CleanupRecoveryError):
            cleanup_recovery.attest_process_absence(**params)
    assert writes == [change]
    with get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == int(unrelated)
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == int(unrelated)
        assert conn.execute("SELECT event_seq FROM projects WHERE id='p1'").fetchone()[0] == int(unrelated)


def test_process_absence_replays_receipt_committed_during_scan(process_absence_request, monkeypatch):
    params, evidence = process_absence_request
    original = cleanup_recovery.attest_process_absence(**params)
    with get_conn() as conn:
        event = tuple(conn.execute("SELECT * FROM events").fetchone())
        receipt = tuple(conn.execute("SELECT * FROM receipts").fetchone())
        conn.execute("DELETE FROM events")
        conn.execute("DELETE FROM receipts")
        conn.execute("UPDATE projects SET event_seq=0")

    def scan(_scope):
        with sqlite3.connect(params["db_path"], timeout=0) as writer:
            writer.execute("UPDATE projects SET event_seq=?", (original["event_seq"],))
            writer.execute(f"INSERT INTO events VALUES ({','.join('?' for _ in event)})", event)
            writer.execute(f"INSERT INTO receipts VALUES ({','.join('?' for _ in receipt)})", receipt)
        return evidence

    monkeypatch.setattr(local_process_absence, "observe_local_process_absence", scan)
    assert cleanup_recovery.attest_process_absence(**params) == original
    with get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM receipts").fetchone()[0] == 1


def test_each_historical_blocker_requires_its_own_attestation(
    temp_db, monkeypatch,
) -> None:
    _seed()
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO executions "
            "(execution_id,project_id,kind,step_id,worker,owner_actor,project_epoch,generation,"
            "status,finished_at,cleanup_confirmed) "
            "VALUES (?,'p1','execute','s1','worker','dispatcher',1,2,"
            "'failed','2020-02-01T00:00:00Z',0)", (SECOND_EXECUTION_ID,)
        )
    monkeypatch.setattr(
        cleanup_recovery, "current_linux_boot",
        lambda: HostBoot(
            "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
        ),
    )
    for execution_id, key in ((EXECUTION_ID, "key-1"), (SECOND_EXECUTION_ID, "key-2")):
        attest_host_reboot(
            execution_id=execution_id, expected_project_id="p1",
            expected_boot_id="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", operator_id="operator:alice",
            idempotency_key=key, note=f"attest {execution_id}",
            confirm_host_boundary=True,
        )
        with get_conn() as conn:
            blockers = _lifecycle_resume_blockers(conn, "p1")
        if execution_id == EXECUTION_ID:
            assert "cleanup_unconfirmed" in blockers
            assert [item["execution_id"] for item in scan_cleanup_candidates()] == [SECOND_EXECUTION_ID]
        else:
            assert "cleanup_unconfirmed" not in blockers
            assert "reconciliation_required" in blockers
    with get_conn() as conn:
        assert [row[0] for row in conn.execute(
            "SELECT cleanup_confirmed FROM executions ORDER BY execution_id"
        )] == [0, 0]


def test_cleanup_recovery_cli_scans_configured_database(temp_db) -> None:
    _seed()
    result = CliRunner().invoke(
        main, ["recover-linux-cleanup", "scan", "--db-path", str(temp_db)],
    )
    assert result.exit_code == 0, result.output
    assert [item["execution_id"] for item in json.loads(result.output)] == [EXECUTION_ID]


def test_explicit_attestation_database_is_not_redirected_by_global_configuration(
    temp_db, tmp_path, monkeypatch,
) -> None:
    _seed()
    selected = tmp_path / "selected-b.db"
    with sqlite3.connect(str(temp_db)) as source, sqlite3.connect(str(selected)) as target:
        source.backup(target)
    boot_id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    monkeypatch.setattr(
        cleanup_recovery, "current_linux_boot",
        lambda: HostBoot(boot_id, datetime(2024, 1, 1, tzinfo=timezone.utc)),
    )

    result = attest_host_reboot(
        db_path=selected,
        execution_id=EXECUTION_ID,
        expected_project_id="p1",
        expected_boot_id=boot_id,
        operator_id="operator:explicit",
        idempotency_key="explicit-b",
        note="explicit database B",
        confirm_host_boundary=True,
    )

    assert result["cleanup_resolution"] == "host_reboot_attestation"
    with sqlite3.connect(str(temp_db)) as configured_a:
        assert configured_a.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 0
    with sqlite3.connect(str(selected)) as explicit_b:
        assert explicit_b.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_click_attest_invocation_records_exact_replayable_attestation(
    temp_db, monkeypatch,
) -> None:
    _seed()
    boot_id = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"
    monkeypatch.setattr(
        cleanup_recovery, "current_linux_boot",
        lambda: HostBoot(boot_id, datetime(2024, 1, 1, tzinfo=timezone.utc)),
    )
    result = CliRunner().invoke(main, [
        "recover-linux-cleanup", "attest", "--db-path", str(temp_db),
        "--execution-id", EXECUTION_ID, "--expected-project-id", "p1",
        "--expected-boot-id", boot_id, "--operator-id", "operator:cli",
        "--idempotency-key", "cli-key", "--note", "host reboot verified",
        "--confirm-host-boundary",
    ])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["cleanup_resolution"] == "host_reboot_attestation"
    assert scan_cleanup_candidates() == []


@pytest.mark.parametrize("corruption", [
    "non_integer_version", "invalid_json", "payload_json", "actor_id", "created_at", "submission_key",
    "oversized", "execution_finished_at",
])
def test_malformed_attestation_event_is_unresolved_even_with_committed_receipt(
    temp_db, monkeypatch, corruption,
) -> None:
    _seed()
    boot_id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    monkeypatch.setattr(
        cleanup_recovery, "current_linux_boot",
        lambda: HostBoot(boot_id, datetime(2024, 1, 1, tzinfo=timezone.utc)),
    )
    attest_host_reboot(
        execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id=boot_id,
        operator_id="operator:alice", idempotency_key="key", note="verified",
        confirm_host_boundary=True,
    )
    with get_conn() as conn:
        row = conn.execute(
            "SELECT event_seq,payload_json FROM events WHERE type='cleanup.recovery_attested'"
        ).fetchone()
        payload = json.loads(row["payload_json"])
        payload["version"] = True
        if corruption in {"payload_json", "actor_id", "created_at"}:
            conn.execute(f"UPDATE events SET {corruption}=CAST(x'FF' AS TEXT) WHERE project_id='p1' AND event_seq=?", (row["event_seq"],))
        elif corruption == "execution_finished_at":
            conn.execute("UPDATE executions SET finished_at=CAST(x'FF' AS TEXT) WHERE execution_id=?", (EXECUTION_ID,))
        elif corruption == "submission_key":
            conn.execute("UPDATE receipts SET submission_key=CAST(x'FF' AS TEXT) WHERE submission_key='key'")
        elif corruption == "oversized":
            conn.execute("UPDATE events SET payload_json=payload_json || ? WHERE project_id='p1'", (" " * 65536,))
        else:
            conn.execute(
                "UPDATE events SET payload_json=? WHERE project_id='p1' AND event_seq=?",
                ("{" if corruption == "invalid_json" else json.dumps(payload), row["event_seq"]),
            )
        # Leave no other Resume blocker to hide an accepted attestation.
        conn.execute("UPDATE steps SET reconciliation_required=0 WHERE project_id='p1'")
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as client:
        other = client.post("/projects", headers={"Idempotency-Key": "other"}, json={"title": "other", "origin": "start", "goal": "finish"})
        assert other.status_code == 201, other.text
        listed = client.get("/projects")
        assert listed.status_code == 200, listed.text
        assert {p["id"]: p["execution_cleanup_pending"] for p in listed.json()} == {"p1": True, other.json()["project"]["id"]: False}
        lifecycle = client.get("/projects/p1/lifecycle")
        assert lifecycle.status_code == 200
        assert lifecycle.json()["executions"][0]["cleanup_resolution"] == "unresolved"
        assert lifecycle.json()["resume_blockers"] == ["cleanup_unconfirmed"]
        resume = client.put(
            "/projects/p1/status", json={"status": "active"},
            headers={"Idempotency-Key": "resume", "X-Rabbit-Expected-Project-Epoch": "1"},
        )
        assert resume.status_code == 409
        assert resume.json() == {"detail": "Project requires cleanup or reconciliation before resume"}
    assert [item["execution_id"] for item in scan_cleanup_candidates()] == [EXECUTION_ID]


def test_attestation_is_explicit_bounded_and_rejects_changed_key_body(
    temp_db, monkeypatch,
) -> None:
    _seed()
    monkeypatch.setattr(
        cleanup_recovery,
        "current_linux_boot",
        lambda: HostBoot(
            "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            datetime(2024, 1, 1, tzinfo=timezone.utc),
        ),
    )
    with pytest.raises(CleanupRecoveryError):
        attest_host_reboot(
            execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            operator_id="operator:alice", idempotency_key="key", note="note",
            confirm_host_boundary=False,
        )
    attest_host_reboot(
        execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        operator_id="operator:alice", idempotency_key="key", note="note",
        confirm_host_boundary=True,
    )
    with pytest.raises(CleanupRecoveryError):
        attest_host_reboot(
            execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            operator_id="operator:alice", idempotency_key="key", note="changed",
            confirm_host_boundary=True,
        )


@pytest.mark.parametrize("corruption", [
    "booted_at", "booted_at_plus_one_second", "execution_finished_at", "observed_at", "created_at",
    "request_hash", "path", "method", "response_body_json", "response_meta_json", "receipt_time",
])
def test_historical_attestation_checks_event_and_exact_receipt(temp_db, monkeypatch, corruption):
    _seed()
    boot_id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    monkeypatch.setattr(cleanup_recovery, "current_linux_boot", lambda: HostBoot(
        boot_id, datetime(2024, 1, 1, tzinfo=timezone.utc),
    ))
    params = dict(execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id=boot_id,
                  operator_id="operator:alice", idempotency_key="key", note="verified",
                  confirm_host_boundary=True)
    attest_host_reboot(**params)
    assert scan_cleanup_candidates() == []
    with get_conn() as conn:
        if corruption in {"booted_at", "booted_at_plus_one_second", "execution_finished_at", "observed_at"}:
            row = conn.execute("SELECT payload_json FROM events WHERE type='cleanup.recovery_attested'").fetchone()
            payload = json.loads(row["payload_json"])
            if corruption == "booted_at_plus_one_second":
                assert payload["booted_at"] == "2024-01-01T00:00:00Z"
                payload["booted_at"] = "2024-01-01T00:00:01Z"
                assert payload["execution_finished_at"] < payload["booted_at"] < payload["observed_at"]
            else:
                payload[corruption] = "2019-01-01T00:00:00Z"
            conn.execute("UPDATE events SET payload_json=?", (json.dumps(payload),))
        elif corruption == "created_at":
            conn.execute("UPDATE events SET created_at='2019-01-01T00:00:00Z'")
        else:
            column, value = {
                "request_hash": ("request_hash", "a" * 64),
                "path": ("path", "offline://another-path"),
                "method": ("method", "GET"),
                "response_body_json": ("response_body_json", "{}"),
                "response_meta_json": ("response_meta_json", "{}"),
                "receipt_time": ("created_at", "2019-01-01T00:00:00Z"),
            }[corruption]
            conn.execute(f"UPDATE receipts SET {column}=?", (value,))
    assert [item["execution_id"] for item in scan_cleanup_candidates()] == [EXECUTION_ID]
    lifecycle = get_project_lifecycle("p1")
    assert lifecycle.executions[0].cleanup_resolution == "unresolved"
    assert "cleanup_unconfirmed" in lifecycle.resume_blockers
    with pytest.raises(HTTPException) as blocked:
        reconcile_step_retry_safe_command(
            project_id="p1", step_id="s1", actor_id="dispatcher", submission_key="retry",
            execution_id=EXECUTION_ID, historical_project_epoch=1, historical_generation=1,
            expected_project_epoch=1, body=ReconcileStepRequest(disposition="retry_safe", note="verified"),
        )
    assert blocked.value.status_code == 409
    with pytest.raises(CleanupRecoveryError):
        attest_host_reboot(**params)


def test_historical_replay_rejects_invalid_particular_receipt_even_if_another_matches(temp_db, monkeypatch):
    _seed()
    boot_id = "ffffffff-ffff-4fff-8fff-ffffffffffff"
    monkeypatch.setattr(cleanup_recovery, "current_linux_boot", lambda: HostBoot(
        boot_id, datetime(2024, 1, 1, tzinfo=timezone.utc),
    ))
    params = dict(execution_id=EXECUTION_ID, expected_project_id="p1", expected_boot_id=boot_id,
                  operator_id="operator:alice", idempotency_key="valid", note="verified",
                  confirm_host_boundary=True)
    original = attest_host_reboot(**params)
    with get_conn() as conn:
        conn.execute(
            "INSERT INTO receipts (scope_key,project_id,actor_id,submission_key,request_hash,method,path,"
            "execution_id,status_code,response_body_json,response_meta_json,created_at) "
            "SELECT scope_key,project_id,actor_id,'invalid',request_hash,method,'wrong-path',"
            "execution_id,status_code,response_body_json,response_meta_json,created_at FROM receipts "
            "WHERE submission_key='valid'"
        )
    assert scan_cleanup_candidates() == []
    assert attest_host_reboot(**params) == original
    with pytest.raises(CleanupRecoveryError, match="stored cleanup recovery receipt is invalid"):
        attest_host_reboot(**dict(params, idempotency_key="invalid"))
