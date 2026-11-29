from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
from types import ModuleType

import pytest


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "inventory_old_v2.py"
OLD_V2 = "rabbit:evidence-current-use:v2"


def _database_scan_supported() -> bool:
    return all(hasattr(os, flag) for flag in ("O_NOFOLLOW", "O_NONBLOCK"))


def _recovery_scan_supported() -> bool:
    return (
        all(
            hasattr(os, flag)
            for flag in ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY")
        )
        and os.open in os.supports_dir_fd
        and os.stat in os.supports_dir_fd
        and os.stat in os.supports_follow_symlinks
        and os.listdir in os.supports_fd
    )


DATABASE_SCAN_SUPPORTED = _database_scan_supported()
RECOVERY_SCAN_SUPPORTED = _recovery_scan_supported()
requires_database_scan = pytest.mark.skipif(
    not DATABASE_SCAN_SUPPORTED,
    reason="requires the database scanner's native no-follow open flags",
)
requires_recovery_scan = pytest.mark.skipif(
    not RECOVERY_SCAN_SUPPORTED,
    reason="requires the recovery scanner's descriptor-relative no-follow APIs",
)


def _run(*arguments: object) -> tuple[subprocess.CompletedProcess[str], dict]:
    completed = subprocess.run(
        [sys.executable, os.fspath(SCRIPT), *(os.fspath(value) for value in arguments)],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert completed.stderr == ""
    lines = completed.stdout.splitlines()
    assert len(lines) == 1
    return completed, json.loads(lines[0])


def _load_inventory_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("inventory_old_v2_under_test", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _run_python_helper(
    program: str, *arguments: object
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", program, *(os.fspath(value) for value in arguments)],
        check=False,
        capture_output=True,
        text=True,
        timeout=5,
    )


def _snapshot(*, old_v2: bool = False) -> str:
    evidence = {"policy": OLD_V2}
    if not old_v2:
        evidence["condition_history"] = []
    return json.dumps({"project": {"id": "project"}, "evidence": evidence})


def _database(path: Path, snapshots: list[str]) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE executions ("
            "execution_id TEXT NOT NULL, project_id TEXT NOT NULL, input_snapshot_json TEXT)"
        )
        connection.executemany(
            "INSERT INTO executions VALUES (?, ?, ?)",
            [
                (f"execution-{index}", f"project-{index}", snapshot)
                for index, snapshot in enumerate(snapshots)
            ],
        )


def _recovery_record(path: Path, snapshot: object = None, *, project: str = "project") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "project_id": project,
                "execution_id": f"execution-{project}",
                "snapshot_json": snapshot,
            }
        ),
        encoding="utf-8",
    )


def _directory_state(path: Path) -> dict[str, tuple[int, bytes | None]]:
    state = {}
    for entry in path.iterdir():
        mode = entry.lstat().st_mode
        state[entry.name] = (
            stat.S_IFMT(mode),
            entry.read_bytes() if stat.S_ISREG(mode) else None,
        )
    return state


def test_requires_at_least_one_input() -> None:
    completed, summary = _run()

    assert completed.returncode == 1
    assert summary["complete"] is False
    assert summary["totals"] == {"errors": 1, "old_v2_hits": 0}


@pytest.mark.parametrize("missing_flag", ["O_NOFOLLOW", "O_NONBLOCK"])
def test_database_missing_required_flag_exits_incomplete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    missing_flag: str,
) -> None:
    module = _load_inventory_module()
    monkeypatch.delattr(module.os, missing_flag, raising=False)

    exit_code = module.main(["--database", os.fspath(tmp_path / "database.db")])
    summary = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert summary["complete"] is False
    assert summary["clean"] is False
    assert summary["database"]["complete"] is False
    assert summary["database"]["errors"][0]["kind"] == "database_source"
    assert "platform lacks required" in summary["database"]["errors"][0]["message"]


@pytest.mark.parametrize(
    "missing_flag", ["O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY"]
)
def test_recovery_missing_required_flag_exits_incomplete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    missing_flag: str,
) -> None:
    module = _load_inventory_module()
    monkeypatch.delattr(module.os, missing_flag, raising=False)

    exit_code = module.main(["--recovery-root", os.fspath(tmp_path / "recovery")])
    summary = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert summary["complete"] is False
    assert summary["clean"] is False
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["root_missing"] is False
    assert "platform lacks required" in summary["recovery"]["errors"][0]["message"]


@pytest.mark.parametrize(
    ("support_set_name", "required_api_name"),
    [
        ("supports_dir_fd", "open"),
        ("supports_dir_fd", "stat"),
        ("supports_follow_symlinks", "stat"),
        ("supports_fd", "listdir"),
    ],
)
def test_recovery_missing_required_descriptor_api_exits_incomplete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    support_set_name: str,
    required_api_name: str,
) -> None:
    module = _load_inventory_module()
    for flag_name, fallback in (
        ("O_NOFOLLOW", 0x20000),
        ("O_NONBLOCK", 0x800),
        ("O_DIRECTORY", 0x10000),
    ):
        monkeypatch.setattr(
            module.os,
            flag_name,
            getattr(module.os, flag_name, fallback),
            raising=False,
        )
    monkeypatch.setattr(
        module.os,
        "supports_dir_fd",
        {*getattr(module.os, "supports_dir_fd", set()), module.os.open, module.os.stat},
        raising=False,
    )
    monkeypatch.setattr(
        module.os,
        "supports_follow_symlinks",
        {*getattr(module.os, "supports_follow_symlinks", set()), module.os.stat},
        raising=False,
    )
    monkeypatch.setattr(
        module.os,
        "supports_fd",
        {*getattr(module.os, "supports_fd", set()), module.os.listdir},
        raising=False,
    )
    assert module._recovery_capability_error() is None
    required_api = getattr(module.os, required_api_name)
    support_set = getattr(module.os, support_set_name)
    monkeypatch.setattr(module.os, support_set_name, support_set - {required_api})

    exit_code = module.main(["--recovery-root", os.fspath(tmp_path / "recovery")])
    summary = json.loads(capsys.readouterr().out)

    assert exit_code == 1
    assert summary["complete"] is False
    assert summary["clean"] is False
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["root_missing"] is False
    assert summary["recovery"]["errors"][0]["kind"] == "recovery_root"
    assert summary["recovery"]["errors"][0]["message"] == (
        "platform lacks required descriptor-relative directory traversal support"
    )


@requires_database_scan
def test_database_clean_scan_is_read_only(tmp_path: Path) -> None:
    database = tmp_path / "clean.db"
    _database(database, [_snapshot(), json.dumps({"project": {"id": "without-evidence"}})])
    before = _directory_state(tmp_path)
    assert set(before) == {"clean.db"}

    completed, summary = _run("--database", database)

    assert completed.returncode == 0
    assert summary["complete"] is True
    assert summary["clean"] is True
    assert summary["database"]["snapshots_seen"] == 2
    assert summary["database"]["snapshots_parsed"] == 2
    assert summary["database"]["old_v2_hits"] == 0
    assert _directory_state(tmp_path) == before


@requires_database_scan
def test_database_wal_hit_uses_private_copy_without_mutating_source(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.mkdir()
    database = source / "live.db"
    old_snapshot = _snapshot(old_v2=True)
    connection = sqlite3.connect(database)
    try:
        assert connection.execute("PRAGMA journal_mode = WAL").fetchone() == ("wal",)
        connection.execute("PRAGMA wal_autocheckpoint = 0")
        connection.execute(
            "CREATE TABLE executions ("
            "execution_id TEXT NOT NULL, project_id TEXT NOT NULL, "
            "input_snapshot_json TEXT)"
        )
        connection.commit()
        connection.execute(
            "INSERT INTO executions VALUES (?, ?, ?)",
            ("execution-wal", "project-wal", old_snapshot),
        )
        connection.commit()

        wal = Path(os.fspath(database) + "-wal")
        assert old_snapshot.encode() not in database.read_bytes()
        assert old_snapshot.encode() in wal.read_bytes()
        before = _directory_state(source)
        assert set(before) == {"live.db", "live.db-shm", "live.db-wal"}
        assert all(file_type == stat.S_IFREG for file_type, _ in before.values())

        completed, summary = _run("--database", database)

        assert completed.returncode == 2
        assert summary["complete"] is True
        assert summary["totals"] == {"errors": 0, "old_v2_hits": 1}
        assert summary["database"]["hits"] == [
            {
                "execution_id": "execution-wal",
                "project_id": "project-wal",
                "rowid": 1,
            }
        ]
        assert _directory_state(source) == before
    finally:
        connection.close()


@requires_database_scan
def test_database_checkpoint_during_copy_is_incomplete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = _load_inventory_module()
    database = tmp_path / "checkpoint.db"
    connection = sqlite3.connect(database)
    try:
        assert connection.execute("PRAGMA journal_mode = WAL").fetchone() == ("wal",)
        connection.execute("PRAGMA wal_autocheckpoint = 0")
        connection.execute(
            "CREATE TABLE executions ("
            "execution_id TEXT NOT NULL, project_id TEXT NOT NULL, "
            "input_snapshot_json TEXT)"
        )
        connection.commit()
        connection.execute(
            "INSERT INTO executions VALUES (?, ?, ?)",
            ("execution-checkpoint", "project-checkpoint", _snapshot(old_v2=True)),
        )
        connection.commit()
        wal = Path(os.fspath(database) + "-wal")
        initial_main_stat = database.stat()
        assert wal.stat().st_size > 0

        original_copy = module._copy_database_file
        checkpointed = False

        def copy_then_checkpoint(
            source: Path,
            destination: Path,
            expected_stat: os.stat_result,
            open_flags: int,
        ) -> None:
            nonlocal checkpointed
            original_copy(source, destination, expected_stat, open_flags)
            if not checkpointed and source == database:
                assert connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() == (
                    0,
                    0,
                    0,
                )
                checkpointed = True

        monkeypatch.setattr(module, "_copy_database_file", copy_then_checkpoint)
        summary = module.scan_database(database)

        assert checkpointed is True
        final_main_stat = database.stat()
        assert wal.stat().st_size == 0
        assert (
            final_main_stat.st_size,
            final_main_stat.st_mtime_ns,
            final_main_stat.st_ctime_ns,
        ) != (
            initial_main_stat.st_size,
            initial_main_stat.st_mtime_ns,
            initial_main_stat.st_ctime_ns,
        )
        assert summary["complete"] is False
        assert summary["old_v2_hits"] == 0
        assert summary["errors"][0]["kind"] == "database_copy"
    finally:
        connection.close()


@requires_database_scan
@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires POSIX file types")
def test_database_regular_file_swapped_to_fifo_does_not_hang(tmp_path: Path) -> None:
    database = tmp_path / "fifo-race.db"
    _database(database, [_snapshot(old_v2=True)])
    program = f"""
import importlib.util
import json
import os
from pathlib import Path
import sys
spec = importlib.util.spec_from_file_location('inventory_race', {os.fspath(SCRIPT)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
database = Path(sys.argv[1])
original_copy = module._copy_database_file
raced = False
def replace_with_fifo(source, destination, expected_stat, open_flags):
    global raced
    if not raced and source == database:
        raced = True
        saved = source.with_name(source.name + '.saved')
        source.rename(saved)
        os.mkfifo(source)
        try:
            return original_copy(source, destination, expected_stat, open_flags)
        finally:
            source.unlink()
            saved.rename(source)
    return original_copy(source, destination, expected_stat, open_flags)
module._copy_database_file = replace_with_fifo
print(json.dumps(module.scan_database(database)))
"""

    completed = _run_python_helper(program, database)

    assert completed.returncode == 0, completed.stderr
    summary = json.loads(completed.stdout)
    assert summary["complete"] is False
    assert summary["old_v2_hits"] == 0
    assert summary["errors"][0]["kind"] == "database_copy"


@requires_database_scan
def test_database_hit_exits_two_and_reports_bounded_identifiers(tmp_path: Path) -> None:
    database = tmp_path / "hit.db"
    _database(database, [_snapshot(old_v2=True)])

    completed, summary = _run("--database", database)

    assert completed.returncode == 2
    assert summary["complete"] is True
    assert summary["clean"] is False
    assert summary["totals"] == {"errors": 0, "old_v2_hits": 1}
    assert summary["database"]["hits"] == [
        {"execution_id": "execution-0", "project_id": "project-0", "rowid": 1}
    ]


@requires_database_scan
def test_database_json_error_wins_over_hit_exit(tmp_path: Path) -> None:
    database = tmp_path / "mixed.db"
    _database(database, [_snapshot(old_v2=True), "{not-json"])

    completed, summary = _run("--database", database)

    assert completed.returncode == 1
    assert summary["complete"] is False
    assert summary["totals"] == {"errors": 1, "old_v2_hits": 1}
    assert summary["database"]["errors"][0]["kind"] == "database_snapshot_json"
    assert "{not-json" not in completed.stdout


@requires_database_scan
def test_missing_executions_table_is_incomplete(tmp_path: Path) -> None:
    database = tmp_path / "wrong-schema.db"
    with sqlite3.connect(database) as connection:
        connection.execute("CREATE TABLE another_table (value TEXT)")

    completed, summary = _run("--database", database)

    assert completed.returncode == 1
    assert summary["database"]["complete"] is False
    assert summary["database"]["errors"][0]["kind"] == "database_scan"
    assert "no such table" in summary["database"]["errors"][0]["message"]


@requires_recovery_scan
def test_clean_and_explicitly_missing_recovery_roots(tmp_path: Path) -> None:
    clean_root = tmp_path / "clean-recovery"
    clean_root.mkdir()
    _recovery_record(clean_root / "namespace" / "clean.json", _snapshot())

    clean_completed, clean = _run("--recovery-root", clean_root)
    missing_completed, missing = _run("--recovery-root", tmp_path / "absent")

    assert clean_completed.returncode == 0
    assert clean["recovery"]["json_files_seen"] == 1
    assert clean["recovery"]["snapshots_parsed"] == 1
    assert missing_completed.returncode == 0
    assert missing["recovery"]["root_missing"] is True
    assert missing["recovery"]["missing_root_is_clean"] is True
    assert missing["recovery"]["json_files_seen"] == 0


@requires_recovery_scan
@pytest.mark.skipif(not hasattr(os, "symlink"), reason="requires symbolic links")
def test_recovery_rejects_valid_ancestor_symlink(tmp_path: Path) -> None:
    target = tmp_path / "target"
    _recovery_record(target / "decision-recovery" / "clean.json", _snapshot())
    linked_ancestor = tmp_path / "linked"
    linked_ancestor.symlink_to(target, target_is_directory=True)

    completed, summary = _run(
        "--recovery-root", linked_ancestor / "decision-recovery"
    )

    assert completed.returncode == 1
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["root_missing"] is False
    assert summary["recovery"]["json_files_seen"] == 0
    assert summary["recovery"]["errors"][0]["kind"] == "recovery_root"
    assert "symbolic link" in summary["recovery"]["errors"][0]["message"]


@requires_recovery_scan
@pytest.mark.skipif(not hasattr(os, "symlink"), reason="requires symbolic links")
def test_recovery_rejects_dangling_ancestor_symlink(tmp_path: Path) -> None:
    linked_ancestor = tmp_path / "dangling"
    linked_ancestor.symlink_to(tmp_path / "absent", target_is_directory=True)

    completed, summary = _run(
        "--recovery-root", linked_ancestor / "decision-recovery"
    )

    assert completed.returncode == 1
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["root_missing"] is False
    assert summary["recovery"]["json_files_seen"] == 0
    assert summary["recovery"]["errors"][0]["kind"] == "recovery_root"
    assert "symbolic link" in summary["recovery"]["errors"][0]["message"]


def test_recovery_rejects_parent_component_before_normalization(tmp_path: Path) -> None:
    root_with_parent_component = tmp_path / "link" / ".." / "root"

    completed, summary = _run("--recovery-root", root_with_parent_component)

    assert completed.returncode == 1
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["root_missing"] is False
    assert summary["recovery"]["json_files_seen"] == 0
    assert summary["recovery"]["old_v2_hits"] == 0
    assert "parent ('..') component" in summary["recovery"]["errors"][0]["message"]


@requires_recovery_scan
@pytest.mark.skipif(not hasattr(os, "symlink"), reason="requires symbolic links")
def test_recovery_directory_swapped_to_symlink_is_incomplete(
    tmp_path: Path,
) -> None:
    root = tmp_path / "recovery"
    _recovery_record(root / "child" / "clean.json", _snapshot())
    outside = tmp_path / "outside"
    _recovery_record(outside / "outside.json", _snapshot(old_v2=True))
    program = f"""
import importlib.util
import json
import os
from pathlib import Path
import sys
spec = importlib.util.spec_from_file_location('inventory_race', {os.fspath(SCRIPT)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
root = Path(sys.argv[1])
outside = Path(sys.argv[2])
original_open = module.os.open
raced = False
def swap_directory(path, flags, *args, dir_fd=None, **kwargs):
    global raced
    if not raced and path == 'child' and dir_fd is not None:
        raced = True
        (root / 'child').rename(root / 'saved-child')
        (root / 'child').symlink_to(outside, target_is_directory=True)
    return original_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
module.os.open = swap_directory
module.os.supports_dir_fd = {{*module.os.supports_dir_fd, swap_directory}}
print(json.dumps(module.scan_recovery(root)))
"""

    completed = _run_python_helper(program, root, outside)

    assert completed.returncode == 0, completed.stderr
    summary = json.loads(completed.stdout)
    assert summary["complete"] is False
    assert summary["json_files_seen"] == 0
    assert summary["old_v2_hits"] == 0
    assert summary["errors"][0]["kind"] == "recovery_walk"


@requires_recovery_scan
@pytest.mark.parametrize("replacement", ["symlink", "fifo"])
def test_recovery_json_swapped_before_read_is_incomplete_without_hang(
    tmp_path: Path, replacement: str
) -> None:
    if replacement == "symlink" and not hasattr(os, "symlink"):
        pytest.skip("requires symbolic links")
    if replacement == "fifo" and not hasattr(os, "mkfifo"):
        pytest.skip("requires POSIX file types")
    root = tmp_path / "recovery"
    record = root / "record.json"
    _recovery_record(record, _snapshot())
    outside = tmp_path / "outside.json"
    _recovery_record(outside, _snapshot(old_v2=True))
    program = f"""
import importlib.util
import json
import os
from pathlib import Path
import sys
spec = importlib.util.spec_from_file_location('inventory_race', {os.fspath(SCRIPT)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
root = Path(sys.argv[1])
outside = Path(sys.argv[2])
replacement = sys.argv[3]
original_open = module.os.open
raced = False
def swap_file(path, flags, *args, dir_fd=None, **kwargs):
    global raced
    if not raced and path == 'record.json' and dir_fd is not None:
        raced = True
        record = root / 'record.json'
        saved = root / 'saved-record'
        record.rename(saved)
        if replacement == 'symlink':
            record.symlink_to(outside)
        else:
            os.mkfifo(record)
        try:
            return original_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
        finally:
            record.unlink()
            saved.rename(record)
    return original_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
module.os.open = swap_file
module.os.supports_dir_fd = {{*module.os.supports_dir_fd, swap_file}}
print(json.dumps(module.scan_recovery(root)))
"""

    completed = _run_python_helper(program, root, outside, replacement)

    assert completed.returncode == 0, completed.stderr
    summary = json.loads(completed.stdout)
    assert summary["complete"] is False
    assert summary["json_files_seen"] == 1
    assert summary["old_v2_hits"] == 0
    assert summary["errors"][0]["kind"] == "recovery_read"


@requires_recovery_scan
def test_recovery_json_replaced_after_open_before_first_fstat_is_incomplete(
    tmp_path: Path,
) -> None:
    root = tmp_path / "recovery"
    record = root / "record.json"
    _recovery_record(record, _snapshot())
    replacement = tmp_path / "old-v2.json"
    _recovery_record(replacement, _snapshot(old_v2=True))
    program = f"""
import importlib.util
import os
from pathlib import Path
import sys
spec = importlib.util.spec_from_file_location('inventory_race', {os.fspath(SCRIPT)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
root = Path(sys.argv[1])
replacement = Path(sys.argv[2])
original_open = module.os.open
raced = False
def replace_after_open(path, flags, *args, dir_fd=None, **kwargs):
    global raced
    file_fd = original_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
    if not raced and path == 'record.json' and dir_fd is not None:
        raced = True
        record = root / 'record.json'
        record.rename(root / 'saved-record.json')
        replacement.rename(record)
    return file_fd
module.os.open = replace_after_open
module.os.supports_dir_fd = {{*module.os.supports_dir_fd, replace_after_open}}
exit_code = module.main(['--recovery-root', os.fspath(root)])
raise SystemExit(exit_code if raced else 99)
"""

    completed = _run_python_helper(program, root, replacement)

    assert completed.returncode == 1, completed.stderr
    summary = json.loads(completed.stdout)
    assert summary["complete"] is False
    assert summary["clean"] is False
    assert summary["totals"] == {"errors": 1, "old_v2_hits": 0}
    assert summary["recovery"]["json_files_seen"] == 1
    assert summary["recovery"]["outer_records_parsed"] == 0
    assert summary["recovery"]["errors"] == [
        {
            "kind": "recovery_read",
            "location": "record.json",
            "message": "recovery file changed before it could be read",
        }
    ]


@requires_recovery_scan
@pytest.mark.parametrize("replacement_kind", ["missing", "fifo", "old-v2"])
def test_recovery_json_replaced_after_post_read_fstat_is_incomplete(
    tmp_path: Path,
    replacement_kind: str,
) -> None:
    root = tmp_path / "recovery"
    record = root / "record.json"
    _recovery_record(record, _snapshot())
    replacement = tmp_path / "old-v2.json"
    _recovery_record(replacement, _snapshot(old_v2=True))
    program = f"""
import importlib.util
import os
from pathlib import Path
import sys
spec = importlib.util.spec_from_file_location('inventory_race', {os.fspath(SCRIPT)!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
root = Path(sys.argv[1])
replacement = Path(sys.argv[2])
replacement_kind = sys.argv[3]
original_open = module.os.open
original_fstat = module.os.fstat
file_fd = None
file_fstat_count = 0
raced = False
def capture_file_fd(path, flags, *args, dir_fd=None, **kwargs):
    global file_fd
    opened_fd = original_open(path, flags, *args, dir_fd=dir_fd, **kwargs)
    if path == 'record.json' and dir_fd is not None:
        file_fd = opened_fd
    return opened_fd
def replace_after_post_read_fstat(fd):
    global file_fstat_count, raced
    obtained_stat = original_fstat(fd)
    if fd == file_fd:
        file_fstat_count += 1
        if file_fstat_count == 2:
            record = root / 'record.json'
            record.rename(root / 'saved-record.json')
            if replacement_kind == 'fifo':
                os.mkfifo(record)
            elif replacement_kind == 'old-v2':
                replacement.rename(record)
            elif replacement_kind != 'missing':
                raise AssertionError(replacement_kind)
            raced = True
    return obtained_stat
module.os.open = capture_file_fd
module.os.fstat = replace_after_post_read_fstat
module.os.supports_dir_fd = {{*module.os.supports_dir_fd, capture_file_fd}}
exit_code = module.main(['--recovery-root', os.fspath(root)])
raise SystemExit(exit_code if raced and file_fstat_count == 2 else 99)
"""

    completed = _run_python_helper(program, root, replacement, replacement_kind)

    assert completed.returncode == 1, completed.stderr
    assert completed.stderr == ""
    summary = json.loads(completed.stdout)
    assert summary["complete"] is False
    assert summary["clean"] is False
    assert summary["totals"] == {"errors": 1, "old_v2_hits": 0}
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["json_files_seen"] == 1
    assert summary["recovery"]["outer_records_parsed"] == 0
    assert summary["recovery"]["old_v2_hits"] == 0
    assert summary["recovery"]["errors"][0]["kind"] == "recovery_read"
    assert summary["recovery"]["errors"][0]["location"] == "record.json"
    if replacement_kind == "missing":
        assert "record.json" in summary["recovery"]["errors"][0]["message"]
    else:
        assert summary["recovery"]["errors"][0]["message"] == (
            "recovery file name changed while it was read"
        )


@requires_recovery_scan
def test_recovery_hit_exits_two_and_reports_relative_path(tmp_path: Path) -> None:
    root = tmp_path / "recovery"
    _recovery_record(root / "namespace" / "decision.json", _snapshot(old_v2=True))

    completed, summary = _run("--recovery-root", root)

    assert completed.returncode == 2
    assert summary["recovery"]["old_v2_hits"] == 1
    assert summary["recovery"]["hits"] == [
        {
            "execution_id": "execution-project",
            "path": "namespace/decision.json",
            "project_id": "project",
        }
    ]


@pytest.mark.parametrize(
    ("outer_bytes", "expected_kind"),
    [
        (b"{bad-outer", "recovery_outer_json"),
        (
            json.dumps({"snapshot_json": "{bad-inner"}).encode(),
            "recovery_inner_json",
        ),
        (
            json.dumps({"snapshot_json": {"not": "a string"}}).encode(),
            "recovery_inner_type",
        ),
    ],
)
@requires_recovery_scan
def test_recovery_parse_and_inner_type_errors_are_incomplete(
    tmp_path: Path, outer_bytes: bytes, expected_kind: str
) -> None:
    root = tmp_path / "recovery"
    root.mkdir()
    (root / "record.json").write_bytes(outer_bytes)

    completed, summary = _run("--recovery-root", root)

    assert completed.returncode == 1
    assert summary["recovery"]["complete"] is False
    assert summary["recovery"]["errors"][0]["kind"] == expected_kind


@requires_recovery_scan
@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="requires POSIX file types")
def test_recovery_rejects_symlink_and_non_regular_entry(tmp_path: Path) -> None:
    root = tmp_path / "recovery"
    root.mkdir()
    target = root / "target.json"
    _recovery_record(target, _snapshot())
    (root / "linked.json").symlink_to(target)
    os.mkfifo(root / "pending.json")

    completed, summary = _run("--recovery-root", root)

    assert completed.returncode == 1
    assert summary["recovery"]["json_files_seen"] == 1
    assert summary["recovery"]["error_count"] == 2
    assert [error["kind"] for error in summary["recovery"]["errors"]] == [
        "recovery_file_type",
        "recovery_file_type",
    ]


@requires_recovery_scan
def test_output_is_deterministic_and_sorted(tmp_path: Path) -> None:
    root = tmp_path / "recovery"
    _recovery_record(root / "z" / "second.json", _snapshot(old_v2=True), project="z")
    _recovery_record(root / "a" / "first.json", _snapshot(old_v2=True), project="a")

    first_completed, first = _run("--recovery-root", root)
    second_completed, second = _run("--recovery-root", root)

    assert first_completed.returncode == second_completed.returncode == 2
    assert first_completed.stdout == second_completed.stdout
    assert first == second
    assert [hit["path"] for hit in first["recovery"]["hits"]] == [
        "a/first.json",
        "z/second.json",
    ]
