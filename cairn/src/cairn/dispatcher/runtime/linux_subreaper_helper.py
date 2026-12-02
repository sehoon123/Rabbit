#!/usr/bin/env python3
"""Isolated per-attempt Linux child-subreaper.

This file is launched with ``python -I -S`` and intentionally imports no Cairn code.
Its durable record contains process metadata only; argv, environment, and output are
never serialized.
"""
from __future__ import annotations

import argparse
import ctypes
import errno
import hashlib
import json
import os
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time

SUPERVISOR_ID = "linux-subreaper-v1"
PR_SET_CHILD_SUBREAPER = 36
PR_GET_CHILD_SUBREAPER = 37
MAX_FRAME = 4096
REASONS = {"normal_exit", "cancel", "timeout", "lease_lost", "force", "connection_lost"}


def _arguments() -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--control-fd", type=int, required=True)
    parser.add_argument("--record-path", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--owner-digest", required=True)
    parser.add_argument("--term-grace", type=float, required=True)
    namespace, target = parser.parse_known_args()
    if not target or target[0] != "--" or len(target) == 1:
        raise SystemExit(64)
    return namespace, target[1:]


def _start_ticks(pid: int) -> int:
    with open(f"/proc/{pid}/stat", "r", encoding="ascii") as handle:
        stat = handle.read()
    close = stat.rfind(")")
    if close < 0:
        raise RuntimeError("proc_stat_invalid")
    fields = stat[close + 2 :].split()
    return int(fields[19])


def _direct_children() -> list[int]:
    pid = os.getpid()
    path = f"/proc/{pid}/task/{pid}/children"
    with open(path, "r", encoding="ascii") as handle:
        text = handle.read().strip()
    if not text:
        return []
    children = [int(item) for item in text.split()]
    if any(child < 1 for child in children) or len(set(children)) != len(children):
        raise RuntimeError("children_list_invalid")
    return children


def _set_subreaper() -> None:
    libc = ctypes.CDLL(None, use_errno=True)
    prctl = libc.prctl
    prctl.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
    prctl.restype = ctypes.c_int
    if prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "PR_SET_CHILD_SUBREAPER")
    current = ctypes.c_int(0)
    if prctl(PR_GET_CHILD_SUBREAPER, ctypes.addressof(current), 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "PR_GET_CHILD_SUBREAPER")
    if current.value != 1:
        raise RuntimeError("subreaper_not_set")


def _atomic_write(path: str, record: dict[str, object]) -> None:
    directory = os.path.dirname(path)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    os.chmod(directory, 0o700)
    descriptor, temporary = tempfile.mkstemp(prefix=".linux-supervision-", dir=directory)
    try:
        os.fchmod(descriptor, 0o600)
        encoded = json.dumps(
            record, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
        ).encode("utf-8")
        with os.fdopen(descriptor, "wb", closefd=True) as handle:
            descriptor = -1
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            if record.get("state") == "complete" and os.environ.get(
                "CAIRN_TEST_FAIL_LINUX_DIRECTORY_FSYNC_AFTER_COMPLETE"
            ) == "1":
                raise OSError(errno.EIO, "injected post-rename directory fsync failure")
            os.fsync(directory_fd)
            if record.get("state") == "complete":
                # Publishing the marker witnesses the preceding successful directory
                # fsync of the complete record. Its own fsync makes that witness durable.
                marker = path + ".durable"
                marker_tmp_fd, marker_tmp = tempfile.mkstemp(prefix=".durable-", dir=directory)
                try:
                    os.fchmod(marker_tmp_fd, 0o600)
                    digest = hashlib.sha256(encoded).hexdigest().encode("ascii")
                    with os.fdopen(marker_tmp_fd, "wb", closefd=True) as marker_handle:
                        marker_tmp_fd = -1
                        marker_handle.write(digest)
                        marker_handle.flush()
                        os.fsync(marker_handle.fileno())
                    os.replace(marker_tmp, marker)
                    os.fsync(directory_fd)
                finally:
                    if marker_tmp_fd >= 0:
                        os.close(marker_tmp_fd)
                    try:
                        os.unlink(marker_tmp)
                    except FileNotFoundError:
                        pass
        except BaseException:
            if record.get("state") == "complete":
                for candidate in (path + ".durable", path):
                    try:
                        os.unlink(candidate)
                    except FileNotFoundError:
                        pass
                try:
                    os.fsync(directory_fd)
                except OSError:
                    pass
            raise
        finally:
            os.close(directory_fd)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _send(control: socket.socket, value: dict[str, object]) -> None:
    encoded = json.dumps(value, separators=(",", ":")).encode("utf-8") + b"\n"
    if len(encoded) > MAX_FRAME:
        raise RuntimeError("frame_too_large")
    control.sendall(encoded)


class Frames:
    def __init__(self, control: socket.socket) -> None:
        self.control = control
        self.buffer = bytearray()

    def receive(self, timeout: float | None) -> dict[str, object] | None:
        deadline = None if timeout is None else time.monotonic() + max(0.0, timeout)
        while True:
            newline = self.buffer.find(b"\n")
            if newline >= 0:
                raw = bytes(self.buffer[:newline])
                del self.buffer[: newline + 1]
                if not raw:
                    raise RuntimeError("empty_frame")
                value = json.loads(raw.decode("utf-8"), object_pairs_hook=self._pairs)
                if type(value) is not dict:
                    raise RuntimeError("frame_not_object")
                return value
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                return None
            readable, _, _ = select.select([self.control], [], [], remaining)
            if not readable:
                return None
            chunk = self.control.recv(MAX_FRAME + 1)
            if not chunk:
                raise EOFError
            self.buffer.extend(chunk)
            if len(self.buffer) > MAX_FRAME:
                raise RuntimeError("frame_too_large")

    @staticmethod
    def _pairs(items: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in items:
            if key in result:
                raise RuntimeError("duplicate_key")
            result[key] = value
        return result


def _base_record(arguments: argparse.Namespace) -> dict[str, object]:
    with open("/proc/sys/kernel/random/boot_id", "r", encoding="ascii") as handle:
        boot_id = handle.read().strip()
    if not boot_id or len(boot_id) > 64:
        raise RuntimeError("boot_id_invalid")
    return {
        "version": 1,
        "attempt_id": arguments.attempt_id,
        "owner_digest": arguments.owner_digest,
        "supervisor_id": SUPERVISOR_ID,
        "state": "ready",
        "boot_id": boot_id,
        "helper_pid": os.getpid(),
        "helper_start_ticks": _start_ticks(os.getpid()),
        "target_started": False,
        "target_pid": None,
        "target_start_ticks": None,
        "target_returncode": None,
        "shutdown_reason": None,
        "root_reaped": False,
        "adopted_reaped": 0,
        "processes_remaining": None,
        "completed_at_unix_ns": None,
        "failure": None,
    }


def _persist(path: str, record: dict[str, object], state: str, **updates: object) -> None:
    record.update(updates)
    record["state"] = state
    if record.get("target_started") is True and os.environ.get(
        "CAIRN_TEST_FAIL_LINUX_RECORD_AFTER_START"
    ) == "1":
        raise OSError(errno.EIO, "injected record persistence failure")
    _atomic_write(path, record)


def _signal_pidfd(pid: int, sig: int) -> None:
    descriptor = os.pidfd_open(pid, 0)
    try:
        # The pidfd identifies the opened task; rechecking direct ownership closes
        # the enumerate-to-pidfd-open PID-reuse race before signalling it.
        if pid not in _direct_children():
            return
        signal.pidfd_send_signal(descriptor, sig, None, 0)
    finally:
        os.close(descriptor)


def _signal_children(sig: int) -> bool:
    try:
        children = _direct_children()
    except (OSError, RuntimeError, ValueError):
        return False
    unambiguous = True
    for child in children:
        try:
            _signal_pidfd(child, sig)
        except ProcessLookupError:
            continue
        except (OSError, RuntimeError, ValueError):
            unambiguous = False
    return unambiguous


def _reap_available(root_pid: int, root_status: int | None) -> tuple[int | None, int, bool]:
    adopted = 0
    reached_echild = False
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            reached_echild = True
            break
        if pid == 0:
            break
        if pid == root_pid:
            if root_status is not None:
                raise RuntimeError("root_reaped_twice")
            root_status = status
        else:
            adopted += 1
    return root_status, adopted, reached_echild


def _termination_command(frame: dict[str, object], default_grace: float) -> tuple[str, float, bool] | None:
    reason = frame.get("reason")
    kind = frame.get("type")
    if (type(frame.get("v")) is not int or frame["v"] != 1 or kind not in ("terminate", "kill")
            or type(reason) is not str or reason not in REASONS):
        return None
    if set(frame) == {"v", "type", "reason"}:
        return reason, default_grace, kind == "kill"
    # Only an owned shutdown cancellation may override the helper's normal TERM timer.
    grace = frame.get("shutdown_grace_seconds")
    if (set(frame) == {"v", "type", "reason", "shutdown_grace_seconds"}
            and kind == "terminate" and reason == "cancel" and type(grace) in (int, float)
            and 0 <= grace <= 60):
        return reason, float(grace), False
    return None


def _clean_tree(
    control: socket.socket,
    frames: Frames,
    record_path: str,
    record: dict[str, object],
    root_pid: int,
    root_status: int | None,
    reason: str,
    grace: float,
    immediate_kill: bool,
    evidence_writable: bool = True,
) -> int:
    if evidence_writable:
        try:
            _persist(record_path, record, "cleaning", shutdown_reason=reason)
        except (OSError, RuntimeError, ValueError):
            evidence_writable = False
    else:
        record["shutdown_reason"] = reason
    adopted_total = 0
    ownership_unambiguous = True
    kill_phase = immediate_kill
    deadline = time.monotonic() + (0.0 if immediate_kill else grace)
    last_signal = 0.0
    while True:
        root_status, adopted, reached_echild = _reap_available(root_pid, root_status)
        adopted_total += adopted
        try:
            children = _direct_children()
        except (OSError, RuntimeError, ValueError):
            children = [root_pid] if root_status is None else [-1]
            ownership_unambiguous = False
        if root_status is not None and reached_echild and not children:
            if not evidence_writable or not ownership_unambiguous:
                # Empty was reached, but failed durability or ambiguous ownership
                # can never be promoted to trusted evidence.
                return 70
            returncode = os.waitstatus_to_exitcode(root_status)
            try:
                _persist(
                    record_path,
                    record,
                    "complete",
                    target_returncode=returncode,
                    root_reaped=True,
                    adopted_reaped=adopted_total,
                    processes_remaining=0,
                    completed_at_unix_ns=time.time_ns(),
                    failure=None,
                )
            except (OSError, RuntimeError, ValueError):
                evidence_writable = False
                continue
            try:
                _send(control, {"v": 1, "type": "record_updated", "attempt_id": record["attempt_id"]})
            except OSError:
                pass
            return 0
        now = time.monotonic()
        if not kill_phase and now >= deadline:
            kill_phase = True
        if children and (now - last_signal >= 0.02):
            if not _signal_children(signal.SIGKILL if kill_phase else signal.SIGTERM):
                ownership_unambiguous = False
            last_signal = now
        try:
            frame = frames.receive(0.01)
        except (EOFError, OSError, RuntimeError, UnicodeError, json.JSONDecodeError):
            frame = None
            kill_phase = True
        if frame is not None:
            command = _termination_command(frame, grace)
            if command is None or command[2]:
                kill_phase = True
        time.sleep(0.005)


def main() -> int:
    arguments, target = _arguments()
    control = socket.socket(fileno=arguments.control_fd)
    frames = Frames(control)
    record: dict[str, object] | None = None
    target_started = False
    try:
        _set_subreaper()
        if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
            raise RuntimeError("pidfd_unavailable")
        self_pidfd = os.pidfd_open(os.getpid(), 0)
        try:
            signal.pidfd_send_signal(self_pidfd, 0, None, 0)
        finally:
            os.close(self_pidfd)
        _direct_children()
        record = _base_record(arguments)
        _persist(arguments.record_path, record, "ready")
        _send(control, {
            "v": 1, "type": "ready", "attempt_id": arguments.attempt_id,
            "supervisor_id": SUPERVISOR_ID,
        })
        try:
            start = frames.receive(None)
        except (EOFError, OSError, RuntimeError, UnicodeError, json.JSONDecodeError):
            start = None
        if start != {"v": 1, "type": "start", "attempt_id": arguments.attempt_id}:
            _persist(
                arguments.record_path, record, "prelaunch_rejected",
                shutdown_reason="connection_lost",
            )
            return 65
        try:
            process = subprocess.Popen(
                target,
                stdin=sys.stdin.buffer,
                stdout=sys.stdout.buffer,
                stderr=sys.stderr.buffer,
                close_fds=True,
                start_new_session=True,
            )
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            _persist(
                arguments.record_path, record, "prelaunch_rejected",
                shutdown_reason="connection_lost", failure=type(exc).__name__,
            )
            return 66
        target_started = True
        # The target inherited these descriptors during fork/exec.  Python's
        # standard stream wrappers use closefd=False here, so closing only the
        # wrappers would keep the raw pipe ends alive until helper exit.  Keep
        # the separate control socket open while dropping the helper's copies.
        for descriptor in (0, 1, 2):
            try:
                os.close(descriptor)
            except OSError as exc:
                if exc.errno != errno.EBADF:
                    raise
        record.update(target_started=True, target_pid=process.pid)
        evidence_writable = True
        try:
            target_ticks = _start_ticks(process.pid)
            descriptor = os.pidfd_open(process.pid, 0)
            os.close(descriptor)
            _persist(
                arguments.record_path,
                record,
                "started",
                target_start_ticks=target_ticks,
            )
        except (OSError, RuntimeError, ValueError):
            evidence_writable = False
            return _clean_tree(
                control, frames, arguments.record_path, record, process.pid,
                None, "connection_lost", arguments.term_grace, False,
                evidence_writable=False,
            )
        try:
            _send(control, {"v": 1, "type": "started", "attempt_id": arguments.attempt_id})
        except OSError:
            return _clean_tree(
                control, frames, arguments.record_path, record, process.pid,
                None, "connection_lost", arguments.term_grace, False,
                evidence_writable=True,
            )
        root_status: int | None = None
        while True:
            root_status, adopted, _echild = _reap_available(process.pid, root_status)
            if adopted:
                record["adopted_reaped"] = int(record["adopted_reaped"]) + adopted
            if root_status is not None:
                return _clean_tree(
                    control, frames, arguments.record_path, record, process.pid,
                    root_status, "normal_exit", arguments.term_grace, False,
                    evidence_writable=evidence_writable,
                )
            try:
                frame = frames.receive(0.05)
            except (EOFError, OSError, RuntimeError, UnicodeError, json.JSONDecodeError):
                return _clean_tree(
                    control, frames, arguments.record_path, record, process.pid,
                    root_status, "connection_lost", arguments.term_grace, False,
                    evidence_writable=evidence_writable,
                )
            if frame is None:
                continue
            command = _termination_command(frame, arguments.term_grace)
            if command is None:
                return _clean_tree(
                    control, frames, arguments.record_path, record, process.pid,
                    root_status, "connection_lost", arguments.term_grace, False,
                    evidence_writable=evidence_writable,
                )
            reason, grace, immediate_kill = command
            return _clean_tree(
                control, frames, arguments.record_path, record, process.pid,
                root_status, reason, grace, immediate_kill,
                evidence_writable=evidence_writable,
            )
    except BaseException as exc:
        if record is not None:
            state = "blocked" if target_started else "prelaunch_rejected"
            try:
                _persist(
                    arguments.record_path,
                    record,
                    state,
                    failure=type(exc).__name__,
                    shutdown_reason=("connection_lost" if not target_started else record.get("shutdown_reason")),
                )
            except BaseException:
                pass
        return 70
    finally:
        try:
            control.close()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
