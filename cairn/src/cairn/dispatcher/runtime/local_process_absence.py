from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

from cairn.dispatcher.config import DispatchConfig
from cairn.dispatcher.workers.registry import get_driver


PROCESS_ABSENCE_SCAN_METHOD = "darwin-ps-lsof-v1"
_SCAN_TIMEOUT_SECONDS = 10


def _sha256(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class LocalProcessAbsenceScope:
    uid: int
    runtime_root: Path
    workspaces: tuple[Path, ...]
    commands: tuple[tuple[str, ...], ...]

    @property
    def signature(self) -> str:
        return _sha256([self.uid, str(self.runtime_root), list(map(str, self.workspaces)), self.commands])


def local_process_absence_scope(
    config: DispatchConfig, runtime_root: Path, project_id: str,
) -> LocalProcessAbsenceScope:
    if sys.platform != "darwin" or not config.dispatcher_local_reap_enabled:
        raise ValueError("process-absence attestation requires local dispatcher_reap on macOS")
    if config.local is None or not config.local.workspace_root:
        raise ValueError("process-absence attestation requires the actual configured local.workspace_root")
    workspace_root = Path(config.local.workspace_root).expanduser()
    private_root = (
        Path(config.local.private_root).expanduser()
        if config.local.private_root else workspace_root / ".cairn-private"
    )
    if not workspace_root.is_absolute() or not private_root.is_absolute():
        raise ValueError("use absolute local workspace and private roots to verify the deployment")
    runtime_root = runtime_root.resolve(strict=True)
    lock_path = runtime_root / "dispatcher-instance" / ".lock"
    if not lock_path.is_file() or lock_path.lstat().st_uid != os.geteuid():
        raise ValueError("use the existing runtime root and run as the local dispatcher user")
    commands = set()
    for worker in config.workers:
        if worker.pi_execute_backend == "sdk":
            prefix = ("node", "adapter.mjs")
        else:
            prefix = get_driver(worker.type, "local").local_probe_prefix(worker)
        if not prefix:
            raise ValueError(f"worker {worker.name} has no identifiable local command")
        commands.add(tuple(Path(arg).name if os.path.isabs(arg) else arg for arg in prefix))
    return LocalProcessAbsenceScope(
        os.geteuid(), runtime_root,
        ((workspace_root / project_id.replace("/", "-")).resolve(), private_root.resolve(), runtime_root),
        tuple(sorted(commands)),
    )


def _scan_output(argv: list[str]) -> tuple[bytes, int]:
    with subprocess.Popen(
        argv, cwd="/", stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        env={"LC_ALL": "C"},
    ) as process:
        try:
            output, errors = process.communicate(timeout=_SCAN_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            raise ValueError("host process scan timed out") from None
        if process.returncode != 0 or errors or not output:
            raise ValueError(f"{Path(argv[0]).name} did not return a complete host process scan")
        return output, process.pid


def _live_commands(uid: int) -> dict[int, str]:
    output, scanner_pid = _scan_output([
        "/bin/ps", "-ww", "-A", "-o", "pid=,uid=,stat=,args=",
    ])
    result = {}
    for row in os.fsdecode(output).split("\n"):
        if not row:
            continue
        pid_text, uid_text, status, command = row.split(maxsplit=3)
        pid = int(pid_text)
        if pid <= 0 or pid in result or not status:
            raise ValueError("unexpected ps process row")
        if int(uid_text) == uid and pid not in (os.getpid(), scanner_pid) and not status.startswith("Z"):
            result[pid] = command
    return result


def _current_directories(uid: int) -> dict[int, str]:
    output, _pid = _scan_output([
        "/usr/sbin/lsof", "-nP", "-a", "-u", str(uid), "-d", "cwd", "-F0pn",
    ])
    directories: dict[int, str] = {}
    current_pid = None
    for field in output.split(b"\0"):
        field = field.removeprefix(b"\n")
        if field.startswith(b"p"):
            current_pid = int(field[1:])
            if current_pid <= 0 or current_pid in directories:
                raise ValueError("unexpected lsof process row")
        elif field.startswith(b"n"):
            path = os.fsdecode(field[1:])
            if current_pid is None or current_pid in directories or not os.path.isabs(path):
                raise ValueError("unexpected lsof process working directory")
            directories[current_pid] = path
        elif field not in {b"", b"fcwd"}:
            raise ValueError("unexpected lsof process field")
    if not directories:
        raise ValueError("host process working directories are unavailable")
    return directories


def observe_local_process_absence(scope: LocalProcessAbsenceScope) -> dict[str, object]:
    """Observe same-user processes while the existing local instance lock is held."""
    commands = _live_commands(scope.uid)
    directories = _current_directories(scope.uid)
    directories.pop(os.getpid(), None)
    # Resolve mismatches in both directions. The recheck only resolves PIDs
    # observed by the original scans; it does not open a new observation window.
    if commands.keys() != directories.keys():
        observed_pids = commands.keys() | directories.keys()
        commands = {
            pid: command for pid, command in _live_commands(scope.uid).items()
            if pid in observed_pids
        }
    missing = commands.keys() - directories.keys()
    patterns = [
        tuple(re.compile(r"(?:^|[\s/])" + re.escape(token) + r"(?=\s|$)") for token in cmd)
        for cmd in scope.commands
    ]
    matching = {
        pid for pid, command in commands.items()
        if any(all(pattern.search(command) for pattern in prefix) for prefix in patterns)
    }
    inspected = []
    for pid in sorted(commands.keys() & directories.keys()):
        cwd = Path(directories[pid]).resolve()
        if any(cwd.is_relative_to(root) for root in scope.workspaces):
            matching.add(pid)
        inspected.append([pid, str(cwd), commands[pid]])
    if matching:
        raise ValueError(f"matching live worker/workspace processes: PIDs {', '.join(map(str, sorted(matching)))}")
    if missing:
        raise ValueError(f"cannot verify host process working directories: PIDs {', '.join(map(str, sorted(missing)))}")
    # Store signatures and counts, not process argument strings (which can contain secrets).
    return {
        "method": PROCESS_ABSENCE_SCAN_METHOD,
        "scope_sha256": scope.signature,
        "process_table_sha256": _sha256(inspected),
        "uid": scope.uid,
        "inspected_count": len(inspected),
        "matching_pids": [],
    }
