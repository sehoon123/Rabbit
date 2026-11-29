#!/usr/bin/env python3
"""Read-only inventory for draft v2 Decision snapshots missing condition_history."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import tempfile
from typing import Any

OLD_V2_POLICY = "rabbit:evidence-current-use:v2"
MAX_IDENTIFIER_CHARS = 160
MAX_PATH_CHARS = 512
MAX_MESSAGE_CHARS = 320
MAX_REPORTED_ITEMS = 100


def _bounded(value: str, limit: int) -> str:
    if len(value) <= limit:
        return value
    marker = "...[truncated]"
    return value[: limit - len(marker)] + marker


def _reject_constant(_value: str) -> None:
    raise ValueError("non-JSON numeric constant")


def _object_without_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON object key")
        value[key] = item
    return value


def _parse_json(text: str) -> Any:
    return json.loads(
        text,
        parse_constant=_reject_constant,
        object_pairs_hook=_object_without_duplicates,
    )


def _json_error_message(error: BaseException) -> str:
    if isinstance(error, json.JSONDecodeError):
        return f"{error.msg} at line {error.lineno} column {error.colno}"
    return "invalid JSON"


def _new_result(**identity: Any) -> dict[str, Any]:
    return {
        **identity,
        "complete": True,
        "old_v2_hits": 0,
        "hits": [],
        "hits_omitted": 0,
        "error_count": 0,
        "errors": [],
        "errors_omitted": 0,
    }


def _add_report(result: dict[str, Any], collection: str, report: dict[str, Any]) -> None:
    omitted_key = f"{collection}_omitted"
    if len(result[collection]) < MAX_REPORTED_ITEMS:
        result[collection].append(report)
    else:
        result[omitted_key] += 1


def _add_error(
    result: dict[str, Any], kind: str, location: str, message: str
) -> None:
    result["complete"] = False
    result["error_count"] += 1
    _add_report(
        result,
        "errors",
        {
            "kind": kind,
            "location": _bounded(location, MAX_PATH_CHARS),
            "message": _bounded(message, MAX_MESSAGE_CHARS),
        },
    )


def _snapshot_is_old_v2(snapshot: Any) -> tuple[bool, str | None]:
    if not isinstance(snapshot, dict):
        return False, "snapshot JSON must be an object"
    evidence = snapshot.get("evidence")
    if evidence is None:
        return False, None
    if not isinstance(evidence, dict):
        return False, "snapshot evidence must be an object or null"
    if evidence.get("policy") != OLD_V2_POLICY:
        return False, None
    if "condition_history" not in evidence:
        return True, None
    if not isinstance(evidence["condition_history"], list):
        return False, "v2 evidence condition_history must be an array"
    return False, None


def _identifier(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    return _bounded(value, MAX_IDENTIFIER_CHARS)


def _stable_file_metadata(source_stat: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        stat.S_IFMT(source_stat.st_mode),
        source_stat.st_dev,
        source_stat.st_ino,
        source_stat.st_size,
        source_stat.st_mtime_ns,
        source_stat.st_ctime_ns,
    )


def _database_open_flags(result: dict[str, Any], path: Path) -> int | None:
    if not hasattr(os, "O_NOFOLLOW") or not hasattr(os, "O_NONBLOCK"):
        _add_error(
            result,
            "database_source",
            os.fspath(path),
            "platform lacks required O_NOFOLLOW or O_NONBLOCK support",
        )
        return None
    return os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def _database_source_files(
    path: Path, result: dict[str, Any]
) -> dict[str, os.stat_result | None]:
    files: dict[str, os.stat_result | None] = {}
    for suffix in ("", "-wal", "-shm"):
        source = Path(os.fspath(path) + suffix)
        try:
            source_stat = source.lstat()
        except FileNotFoundError:
            files[suffix] = None
            if not suffix:
                _add_error(result, "database_source", os.fspath(source), "file does not exist")
            continue
        except (OSError, UnicodeError, ValueError) as exc:
            files[suffix] = None
            _add_error(result, "database_source", os.fspath(source), str(exc))
            continue
        files[suffix] = source_stat
        if not stat.S_ISREG(source_stat.st_mode):
            _add_error(
                result,
                "database_file_type",
                os.fspath(source),
                "database source must be a non-symlink regular file",
            )
    return files


def _copy_database_file(
    source: Path,
    destination: Path,
    expected_stat: os.stat_result,
    open_flags: int,
) -> None:
    source_fd = os.open(source, open_flags)
    try:
        opened_stat = os.fstat(source_fd)
        if (
            not stat.S_ISREG(opened_stat.st_mode)
            or _stable_file_metadata(opened_stat)
            != _stable_file_metadata(expected_stat)
        ):
            raise OSError("database source changed while preparing the private copy")
        with destination.open("xb") as destination_file:
            while chunk := os.read(source_fd, 1024 * 1024):
                destination_file.write(chunk)
        copied_stat = os.fstat(source_fd)
        if _stable_file_metadata(copied_stat) != _stable_file_metadata(expected_stat):
            raise OSError("database source changed while preparing the private copy")
    finally:
        os.close(source_fd)


def _verify_database_source_files(
    path: Path,
    expected_files: dict[str, os.stat_result | None],
) -> None:
    for suffix in ("", "-wal", "-shm"):
        source = Path(os.fspath(path) + suffix)
        expected_stat = expected_files[suffix]
        try:
            final_stat = source.lstat()
        except FileNotFoundError:
            if expected_stat is None:
                continue
            raise OSError("database source set changed while preparing the private copy")
        if expected_stat is None:
            raise OSError("database source set changed while preparing the private copy")
        if (
            not stat.S_ISREG(final_stat.st_mode)
            or _stable_file_metadata(final_stat)
            != _stable_file_metadata(expected_stat)
        ):
            raise OSError("database source set changed while preparing the private copy")


def _private_error_message(error: BaseException, private_root: Path) -> str:
    return str(error).replace(os.fspath(private_root), "<private-copy>")


def _scan_private_database(
    private_path: Path, source_path: Path, result: dict[str, Any]
) -> None:
    connection: sqlite3.Connection | None = None
    try:
        database_uri = private_path.as_uri() + "?mode=ro"
        connection = sqlite3.connect(database_uri, uri=True)
        connection.row_factory = sqlite3.Row
        connection.text_factory = bytes
        connection.execute("PRAGMA query_only = ON")
        rows = connection.execute(
            "SELECT rowid, execution_id, project_id, input_snapshot_json, "
            "typeof(execution_id) AS execution_id_storage, "
            "typeof(project_id) AS project_id_storage, "
            "typeof(input_snapshot_json) AS snapshot_storage "
            "FROM executions WHERE input_snapshot_json IS NOT NULL ORDER BY rowid"
        )
        for row in rows:
            result["snapshots_seen"] += 1
            rowid = row["rowid"]
            location = f"executions.rowid={rowid}"
            execution_id: str | None = None
            project_id: str | None = None
            identifiers_valid = True
            if (
                row["execution_id_storage"] != b"text"
                or row["project_id_storage"] != b"text"
            ):
                identifiers_valid = False
            else:
                try:
                    execution_id = row["execution_id"].decode("utf-8", errors="strict")
                    project_id = row["project_id"].decode("utf-8", errors="strict")
                except (AttributeError, UnicodeError):
                    identifiers_valid = False
            if not identifiers_valid:
                _add_error(
                    result,
                    "database_schema",
                    location,
                    "execution_id and project_id must be valid UTF-8 text",
                )
            if row["snapshot_storage"] != b"text":
                _add_error(
                    result,
                    "database_schema",
                    location,
                    "input_snapshot_json must be text",
                )
                continue
            try:
                snapshot_json = row["input_snapshot_json"].decode("utf-8", errors="strict")
            except (AttributeError, UnicodeError):
                _add_error(
                    result,
                    "database_snapshot_json",
                    location,
                    "input_snapshot_json is not valid UTF-8",
                )
                continue
            try:
                snapshot = _parse_json(snapshot_json)
            except (TypeError, ValueError, RecursionError) as exc:
                _add_error(
                    result,
                    "database_snapshot_json",
                    location,
                    _json_error_message(exc),
                )
                continue
            result["snapshots_parsed"] += 1
            old_v2, schema_error = _snapshot_is_old_v2(snapshot)
            if schema_error is not None:
                _add_error(result, "database_snapshot_schema", location, schema_error)
                continue
            if old_v2:
                result["old_v2_hits"] += 1
                _add_report(
                    result,
                    "hits",
                    {
                        "rowid": rowid,
                        "execution_id": _identifier(execution_id),
                        "project_id": _identifier(project_id),
                    },
                )
    except UnicodeError:
        _add_error(
            result,
            "database_scan",
            os.fspath(source_path),
            "database text is not valid UTF-8",
        )
    except (OSError, sqlite3.Error, ValueError) as exc:
        _add_error(
            result,
            "database_scan",
            os.fspath(source_path),
            _private_error_message(exc, private_path.parent),
        )
    finally:
        if connection is not None:
            try:
                connection.close()
            except sqlite3.Error as exc:
                _add_error(
                    result,
                    "database_close",
                    os.fspath(source_path),
                    _private_error_message(exc, private_path.parent),
                )


def scan_database(path: Path) -> dict[str, Any]:
    result = _new_result(
        path=_bounded(os.fspath(path), MAX_PATH_CHARS),
        snapshots_seen=0,
        snapshots_parsed=0,
    )
    open_flags = _database_open_flags(result, path)
    if open_flags is None:
        return result
    source_files = _database_source_files(path, result)
    if not result["complete"]:
        return result

    try:
        with tempfile.TemporaryDirectory(prefix="rabbit-old-v2-inventory-") as directory:
            private_root = Path(directory)
            private_path = private_root / "inventory.db"
            try:
                for suffix in ("", "-wal", "-shm"):
                    source_stat = source_files[suffix]
                    if source_stat is None:
                        continue
                    source = Path(os.fspath(path) + suffix)
                    _copy_database_file(
                        source,
                        Path(os.fspath(private_path) + suffix),
                        source_stat,
                        open_flags,
                    )
                _verify_database_source_files(path, source_files)
            except (OSError, UnicodeError, ValueError) as exc:
                _add_error(
                    result,
                    "database_copy",
                    os.fspath(path),
                    _private_error_message(exc, private_root),
                )
                return result
            _scan_private_database(private_path, path, result)
    except (OSError, UnicodeError, ValueError):
        _add_error(
            result,
            "database_copy",
            os.fspath(path),
            "private copy setup or cleanup failed",
        )
    return result


def _recovery_capability_error() -> str | None:
    required_flags = ("O_NOFOLLOW", "O_NONBLOCK", "O_DIRECTORY")
    if any(not hasattr(os, flag) for flag in required_flags):
        return "platform lacks required no-follow directory traversal flags"
    if (
        os.open not in os.supports_dir_fd
        or os.stat not in os.supports_dir_fd
        or os.stat not in os.supports_follow_symlinks
        or os.listdir not in os.supports_fd
    ):
        return "platform lacks required descriptor-relative directory traversal support"
    return None


def _directory_open_flags() -> int:
    return os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_NONBLOCK


def _file_open_flags() -> int:
    return os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def _same_identity(left: os.stat_result, right: os.stat_result) -> bool:
    return (left.st_dev, left.st_ino) == (right.st_dev, right.st_ino)


def _open_recovery_root(root: Path, result: dict[str, Any]) -> int | None:
    try:
        parts = root.parts
    except (OSError, UnicodeError, ValueError) as exc:
        _add_error(result, "recovery_root", os.fspath(root), str(exc))
        return None
    if ".." in parts:
        _add_error(
            result,
            "recovery_root",
            os.fspath(root),
            "recovery root path contains a parent ('..') component",
        )
        return None

    capability_error = _recovery_capability_error()
    if capability_error is not None:
        _add_error(result, "recovery_root", os.fspath(root), capability_error)
        return None

    anchor = Path(root.anchor) if root.is_absolute() else Path(".")
    remaining_parts = parts[1:] if root.is_absolute() else parts
    try:
        current_fd = os.open(anchor, _directory_open_flags())
    except (OSError, UnicodeError, ValueError) as exc:
        _add_error(result, "recovery_root", os.fspath(root), str(exc))
        return None

    for index, part in enumerate(remaining_parts):
        try:
            try:
                expected_stat = os.stat(part, dir_fd=current_fd, follow_symlinks=False)
            except FileNotFoundError:
                result["root_missing"] = True
                os.close(current_fd)
                return None
            if stat.S_ISLNK(expected_stat.st_mode):
                _add_error(
                    result,
                    "recovery_root",
                    os.fspath(root),
                    "recovery root path contains a symbolic link",
                )
                os.close(current_fd)
                return None
            if not stat.S_ISDIR(expected_stat.st_mode):
                description = (
                    "recovery root is not a directory"
                    if index == len(remaining_parts) - 1
                    else "recovery root ancestor is not a directory"
                )
                _add_error(result, "recovery_root", os.fspath(root), description)
                os.close(current_fd)
                return None
            next_fd = os.open(part, _directory_open_flags(), dir_fd=current_fd)
            try:
                opened_stat = os.fstat(next_fd)
                if not stat.S_ISDIR(opened_stat.st_mode) or not _same_identity(
                    opened_stat, expected_stat
                ):
                    raise OSError("recovery root changed during descriptor traversal")
            except BaseException:
                os.close(next_fd)
                raise
        except (OSError, UnicodeError, ValueError) as exc:
            _add_error(result, "recovery_root", os.fspath(root), str(exc))
            os.close(current_fd)
            return None
        os.close(current_fd)
        current_fd = next_fd
    return current_fd


def _read_recovery_file(
    directory_fd: int,
    name: str,
    expected_stat: os.stat_result,
) -> str:
    file_fd = os.open(name, _file_open_flags(), dir_fd=directory_fd)
    try:
        opened_stat = os.fstat(file_fd)
        if (
            not stat.S_ISREG(opened_stat.st_mode)
            or _stable_file_metadata(opened_stat)
            != _stable_file_metadata(expected_stat)
        ):
            raise OSError("recovery file changed before it could be read")
        chunks: list[bytes] = []
        while chunk := os.read(file_fd, 1024 * 1024):
            chunks.append(chunk)
        final_stat = os.fstat(file_fd)
        if _stable_file_metadata(final_stat) != _stable_file_metadata(opened_stat):
            raise OSError("recovery file changed while it was read")
        final_path_stat = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        if (
            not stat.S_ISREG(final_path_stat.st_mode)
            or _stable_file_metadata(final_path_stat)
            != _stable_file_metadata(final_stat)
        ):
            raise OSError("recovery file name changed while it was read")
        return b"".join(chunks).decode("utf-8", errors="strict")
    finally:
        os.close(file_fd)


def _walk_recovery_directory(
    directory_fd: int,
    relative_parts: tuple[str, ...],
    result: dict[str, Any],
) -> None:
    directory_label = "." if not relative_parts else "/".join(relative_parts)
    try:
        names = sorted(os.listdir(directory_fd))
    except (OSError, UnicodeError) as exc:
        _add_error(result, "recovery_walk", directory_label, str(exc))
        return

    for name in names:
        child_parts = (*relative_parts, name)
        label = "/".join(child_parts)
        try:
            expected_stat = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
        except (OSError, UnicodeError) as exc:
            _add_error(result, "recovery_file_type", label, str(exc))
            continue
        mode = expected_stat.st_mode
        if stat.S_ISLNK(mode):
            _add_error(
                result,
                "recovery_file_type",
                label,
                "symbolic links are not followed",
            )
        elif stat.S_ISDIR(mode):
            try:
                child_fd = os.open(
                    name,
                    _directory_open_flags(),
                    dir_fd=directory_fd,
                )
                try:
                    opened_stat = os.fstat(child_fd)
                    if not stat.S_ISDIR(opened_stat.st_mode) or not _same_identity(
                        opened_stat, expected_stat
                    ):
                        raise OSError("recovery directory changed before traversal")
                    _walk_recovery_directory(child_fd, child_parts, result)
                finally:
                    os.close(child_fd)
            except (OSError, UnicodeError, ValueError) as exc:
                _add_error(result, "recovery_walk", label, str(exc))
        elif stat.S_ISREG(mode):
            if name.endswith(".json"):
                _scan_recovery_file(directory_fd, name, label, expected_stat, result)
        else:
            _add_error(
                result,
                "recovery_file_type",
                label,
                "entry is neither a directory nor a regular file",
            )


def _scan_recovery_file(
    directory_fd: int,
    name: str,
    label: str,
    expected_stat: os.stat_result,
    result: dict[str, Any],
) -> None:
    result["json_files_seen"] += 1
    try:
        outer_text = _read_recovery_file(directory_fd, name, expected_stat)
    except OSError as exc:
        _add_error(result, "recovery_read", label, str(exc))
        return
    except UnicodeError:
        _add_error(result, "recovery_read", label, "file is not valid UTF-8")
        return
    try:
        record = _parse_json(outer_text)
    except (TypeError, ValueError, RecursionError) as exc:
        _add_error(result, "recovery_outer_json", label, _json_error_message(exc))
        return
    if not isinstance(record, dict):
        _add_error(result, "recovery_outer_schema", label, "outer record must be an object")
        return
    result["outer_records_parsed"] += 1

    snapshot_json = record.get("snapshot_json")
    if snapshot_json is None:
        return
    result["snapshots_seen"] += 1
    if not isinstance(snapshot_json, str):
        _add_error(
            result,
            "recovery_inner_type",
            label,
            "non-null snapshot_json must be a string",
        )
        return
    try:
        snapshot = _parse_json(snapshot_json)
    except (TypeError, ValueError, RecursionError) as exc:
        _add_error(result, "recovery_inner_json", label, _json_error_message(exc))
        return
    result["snapshots_parsed"] += 1
    old_v2, schema_error = _snapshot_is_old_v2(snapshot)
    if schema_error is not None:
        _add_error(result, "recovery_snapshot_schema", label, schema_error)
        return
    if old_v2:
        result["old_v2_hits"] += 1
        _add_report(
            result,
            "hits",
            {
                "path": _bounded(label, MAX_PATH_CHARS),
                "project_id": _identifier(record.get("project_id")),
                "execution_id": _identifier(record.get("execution_id")),
            },
        )


def scan_recovery(root: Path) -> dict[str, Any]:
    result = _new_result(
        root=_bounded(os.fspath(root), MAX_PATH_CHARS),
        missing_root_is_clean=True,
        root_missing=False,
        json_files_seen=0,
        outer_records_parsed=0,
        snapshots_seen=0,
        snapshots_parsed=0,
    )
    root_fd = _open_recovery_root(root, result)
    if root_fd is not None:
        try:
            _walk_recovery_directory(root_fd, (), result)
        except RecursionError:
            _add_error(
                result,
                "recovery_walk",
                ".",
                "recovery directory nesting exceeds the scanner limit",
            )
        finally:
            os.close(root_fd)
    return result


def _build_summary(database: Path | None, recovery_root: Path | None) -> dict[str, Any]:
    database_result = scan_database(database) if database is not None else None
    recovery_result = scan_recovery(recovery_root) if recovery_root is not None else None
    scans = [item for item in (database_result, recovery_result) if item is not None]
    error_count = sum(item["error_count"] for item in scans)
    old_v2_hits = sum(item["old_v2_hits"] for item in scans)
    complete = error_count == 0
    clean = complete and old_v2_hits == 0
    exit_code = 0 if clean else 1 if not complete else 2
    return {
        "tool": "rabbit-old-v2-inventory",
        "version": 1,
        "complete": complete,
        "clean": clean,
        "database": database_result,
        "recovery": recovery_result,
        "totals": {"old_v2_hits": old_v2_hits, "errors": error_count},
        "exit_code": exit_code,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Inventory old draft v2 Decision snapshots without modifying inputs."
    )
    parser.add_argument(
        "--database",
        type=Path,
        help="SQLite database and present sidecars to copy and scan privately",
    )
    parser.add_argument(
        "--recovery-root",
        type=Path,
        help="Decision recovery root to scan recursively without following symlinks",
    )
    arguments = parser.parse_args(argv)
    if arguments.database is None and arguments.recovery_root is None:
        summary = {
            "tool": "rabbit-old-v2-inventory",
            "version": 1,
            "complete": False,
            "clean": False,
            "database": None,
            "recovery": None,
            "totals": {"old_v2_hits": 0, "errors": 1},
            "exit_code": 1,
            "invocation_errors": ["at least one of --database or --recovery-root is required"],
        }
    else:
        summary = _build_summary(arguments.database, arguments.recovery_root)
    print(json.dumps(summary, ensure_ascii=True, sort_keys=True, separators=(",", ":")))
    return summary["exit_code"]


if __name__ == "__main__":
    sys.exit(main())
