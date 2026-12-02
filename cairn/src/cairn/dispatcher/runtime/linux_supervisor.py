from __future__ import annotations

import hashlib
import json
import os
import select
import socket
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, Literal, Mapping, Sequence

from cairn.dispatcher.runtime.fs import read_bounded_regular_file

LINUX_SUPERVISOR_ID = "linux-subreaper-v1"
MAX_RECORD_BYTES = 16 * 1024
MAX_CONTROL_FRAME_BYTES = 4096
_ATTEMPT_HEX_LENGTH = 32
_DIGEST_HEX_LENGTH = 64
_HELPER_PATH = Path(__file__).with_name("linux_subreaper_helper.py")
_RECORD_FIELDS = {
    "version", "attempt_id", "owner_digest", "supervisor_id", "state",
    "boot_id", "helper_pid", "helper_start_ticks", "target_started",
    "target_pid", "target_start_ticks", "target_returncode", "shutdown_reason",
    "root_reaped", "adopted_reaped", "processes_remaining",
    "completed_at_unix_ns", "failure",
}
_STATES = {"ready", "started", "cleaning", "prelaunch_rejected", "blocked", "complete"}
_REASONS = {"normal_exit", "cancel", "timeout", "lease_lost", "force", "connection_lost"}


def _is_lower_hex(value: object, length: int) -> bool:
    return (
        type(value) is str and len(value) == length
        and all(character in "0123456789abcdef" for character in value)
    )


def _strict_json(data: bytes) -> object:
    def pairs(items: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    return json.loads(data.decode("utf-8"), object_pairs_hook=pairs)


def _canonical_sha256(value: dict[str, object]) -> str:
    encoded = json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _same_process_alive(pid: object, start_ticks: object) -> bool:
    if type(pid) is not int or type(start_ticks) is not int:
        return False
    try:
        text = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
        close = text.rfind(")")
        fields = text[close + 2:].split()
        return close >= 0 and fields[0] != "Z" and int(fields[19]) == start_ticks
    except (OSError, ValueError, IndexError):
        return False


@dataclass(frozen=True, slots=True)
class LinuxAttemptSpec:
    attempt_id: str
    owner_digest: str
    record_path: Path
    term_grace_seconds: float


@dataclass(frozen=True, slots=True)
class LinuxCompletionRecord:
    attempt_id: str
    owner_digest: str
    state: Literal[
        "ready", "started", "cleaning", "prelaunch_rejected", "blocked", "complete"
    ]
    target_started: bool
    target_returncode: int | None
    root_reaped: bool
    adopted_reaped: int
    processes_remaining: Literal[0] | None
    supervisor_id: Literal["linux-subreaper-v1"]
    evidence_sha256: str
    raw: dict[str, object]

    @classmethod
    def load_strict(
        cls,
        path: Path,
        *,
        expected_attempt_id: str,
        expected_owner_digest: str,
        expected_evidence_sha256: str | None = None,
    ) -> "LinuxCompletionRecord":
        try:
            raw_bytes = read_bounded_regular_file(path, minimum=2, maximum=MAX_RECORD_BYTES)
        except OSError as exc:
            raise ValueError("completion record unavailable") from exc
        try:
            value = _strict_json(raw_bytes)
        except (UnicodeError, TypeError, ValueError, RecursionError) as exc:
            raise ValueError("completion record JSON is invalid") from exc
        if type(value) is not dict or set(value) != _RECORD_FIELDS:
            raise ValueError("completion record fields are invalid")
        if type(value["version"]) is not int or value["version"] != 1:
            raise ValueError("completion record version is invalid")
        if value["attempt_id"] != expected_attempt_id or not _is_lower_hex(value["attempt_id"], 32):
            raise ValueError("completion record attempt mismatch")
        if value["owner_digest"] != expected_owner_digest or not _is_lower_hex(value["owner_digest"], 64):
            raise ValueError("completion record owner mismatch")
        if value["supervisor_id"] != LINUX_SUPERVISOR_ID:
            raise ValueError("completion record supervisor is invalid")
        state = value["state"]
        if type(state) is not str or state not in _STATES:
            raise ValueError("completion record state is invalid")
        for field in ("helper_pid", "helper_start_ticks", "adopted_reaped"):
            if type(value[field]) is not int or value[field] < 0:
                raise ValueError(f"completion record {field} is invalid")
        if value["helper_pid"] < 1:
            raise ValueError("completion record helper_pid is invalid")
        if type(value["boot_id"]) is not str or len(value["boot_id"]) > 64:
            raise ValueError("completion record boot_id is invalid")
        try:
            if str(uuid.UUID(value["boot_id"])) != value["boot_id"]:
                raise ValueError
        except (ValueError, AttributeError):
            raise ValueError("completion record boot_id is invalid") from None
        if type(value["target_started"]) is not bool or type(value["root_reaped"]) is not bool:
            raise ValueError("completion record booleans are invalid")
        for field in ("target_pid", "target_start_ticks", "target_returncode", "completed_at_unix_ns"):
            if value[field] is not None and type(value[field]) is not int:
                raise ValueError(f"completion record {field} is invalid")
        if value["target_pid"] is not None and value["target_pid"] < 1:
            raise ValueError("completion record target_pid is invalid")
        if value["target_start_ticks"] is not None and value["target_start_ticks"] < 0:
            raise ValueError("completion record target_start_ticks is invalid")
        if value["completed_at_unix_ns"] is not None and value["completed_at_unix_ns"] < 0:
            raise ValueError("completion record completed_at is invalid")
        if value["processes_remaining"] is not None and (
            type(value["processes_remaining"]) is not int
            or value["processes_remaining"] != 0
        ):
            raise ValueError("completion record process count is invalid")
        if value["shutdown_reason"] is not None and (
            type(value["shutdown_reason"]) is not str
            or value["shutdown_reason"] not in _REASONS
        ):
            raise ValueError("completion record shutdown reason is invalid")
        if value["failure"] is not None and (
            type(value["failure"]) is not str or len(value["failure"]) > 256
        ):
            raise ValueError("completion record failure is invalid")
        digest = _canonical_sha256(value)
        if expected_evidence_sha256 is not None and digest != expected_evidence_sha256:
            raise ValueError("completion record digest mismatch")
        if state == "complete" and not (
            value["target_started"] is True
            and value["target_pid"] is not None
            and value["target_start_ticks"] is not None
            and value["target_returncode"] is not None
            and value["root_reaped"] is True
            and value["processes_remaining"] == 0
            and value["completed_at_unix_ns"] is not None
            and type(value["shutdown_reason"]) is str
            and value["shutdown_reason"] in _REASONS
            and value["failure"] is None
        ):
            raise ValueError("completion record does not prove completion")
        if state == "complete":
            marker_path = Path(str(path) + ".durable")
            try:
                marker = read_bounded_regular_file(marker_path, minimum=64, maximum=64)
            except OSError as exc:
                raise ValueError("completion durability marker unavailable") from exc
            if marker != digest.encode("ascii"):
                raise ValueError("completion durability marker mismatch")
            if _same_process_alive(value["helper_pid"], value["helper_start_ticks"]):
                raise ValueError("completion helper is still alive")
        if state == "prelaunch_rejected" and (
            value["target_started"] is not False or value["root_reaped"] is not False
            or value["processes_remaining"] is not None
        ):
            raise ValueError("prelaunch record is contradictory")
        return cls(
            attempt_id=expected_attempt_id,
            owner_digest=expected_owner_digest,
            state=state,  # type: ignore[arg-type]
            target_started=value["target_started"],
            target_returncode=value["target_returncode"],
            root_reaped=value["root_reaped"],
            adopted_reaped=value["adopted_reaped"],
            processes_remaining=value["processes_remaining"],
            supervisor_id=LINUX_SUPERVISOR_ID,
            evidence_sha256=digest,
            raw=value,
        )

    def proves_empty(self) -> bool:
        return (
            self.state == "complete" and self.target_started and self.root_reaped
            and self.processes_remaining == 0
        )


class LinuxSupervisorHandle:
    def __init__(
        self,
        spec: LinuxAttemptSpec,
        process: subprocess.Popen,
        control: socket.socket,
    ) -> None:
        self.spec = spec
        self.process = process
        self.control = control
        self._buffer = bytearray()
        self._closed = False
        self._completion_notified = False

    @property
    def stdin(self) -> BinaryIO | None:
        return self.process.stdin

    @property
    def stdout(self) -> BinaryIO | None:
        return self.process.stdout

    @property
    def stderr(self) -> BinaryIO | None:
        return self.process.stderr

    def _send(self, value: dict[str, object]) -> None:
        encoded = json.dumps(value, separators=(",", ":")).encode("utf-8") + b"\n"
        if len(encoded) > MAX_CONTROL_FRAME_BYTES:
            raise ValueError("control frame too large")
        self.control.sendall(encoded)

    def _receive(self, timeout: float) -> dict[str, object] | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            newline = self._buffer.find(b"\n")
            if newline >= 0:
                raw = bytes(self._buffer[:newline])
                del self._buffer[: newline + 1]
                value = _strict_json(raw)
                if type(value) is not dict:
                    raise RuntimeError("invalid helper frame")
                return value
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            readable, _, _ = select.select([self.control], [], [], remaining)
            if not readable:
                return None
            chunk = self.control.recv(MAX_CONTROL_FRAME_BYTES + 1)
            if not chunk:
                return None
            self._buffer.extend(chunk)
            if len(self._buffer) > MAX_CONTROL_FRAME_BYTES:
                raise RuntimeError("oversized helper frame")

    def wait_ready(self, timeout: float) -> None:
        frame = self._receive(timeout)
        expected = {
            "v": 1, "type": "ready", "attempt_id": self.spec.attempt_id,
            "supervisor_id": LINUX_SUPERVISOR_ID,
        }
        if frame != expected:
            raise RuntimeError("Linux cleanup helper did not become ready")

    def release_start(self) -> None:
        self._send({"v": 1, "type": "start", "attempt_id": self.spec.attempt_id})

    def wait_started(self, timeout: float) -> None:
        frame = self._receive(timeout)
        if frame != {"v": 1, "type": "started", "attempt_id": self.spec.attempt_id}:
            raise RuntimeError("Linux cleanup helper did not start the target")

    def authorize_start(self, timeout: float) -> None:
        self.release_start()
        self.wait_started(timeout)

    def reject_before_start(self, timeout: float) -> LinuxCompletionRecord | None:
        try:
            self.control.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        record = self.wait_record(timeout)
        self.close()
        return record

    def request_terminate(self, reason: str, *, shutdown_grace_seconds: float | None = None) -> bool:
        frame: dict[str, object] = {"v": 1, "type": "terminate", "reason": reason}
        if shutdown_grace_seconds is not None:
            frame["shutdown_grace_seconds"] = shutdown_grace_seconds
        try:
            self._send(frame)
            return True
        except (OSError, ValueError):
            return False

    def request_kill(self, reason: str) -> bool:
        try:
            self._send({"v": 1, "type": "kill", "reason": reason})
            return True
        except (OSError, ValueError):
            return False

    def load_record(self) -> LinuxCompletionRecord | None:
        try:
            return LinuxCompletionRecord.load_strict(
                self.spec.record_path,
                expected_attempt_id=self.spec.attempt_id,
                expected_owner_digest=self.spec.owner_digest,
            )
        except ValueError:
            return None

    def wait_record(self, timeout: float) -> LinuxCompletionRecord | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            helper_exited = self.process.poll() is not None
            record = self.load_record() if helper_exited else None
            if record is not None and record.state in {"prelaunch_rejected", "blocked"}:
                return record
            if record is not None and record.state == "complete" and self._completion_notified:
                return record
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                frame = self._receive(min(0.1, remaining))
            except (ConnectionResetError, OSError, RuntimeError, ValueError):
                frame = None
            if frame == {
                "v": 1, "type": "record_updated", "attempt_id": self.spec.attempt_id,
            }:
                self._completion_notified = True

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self.control.close()
        except OSError:
            pass


class LinuxSupervisorStore:
    def __init__(self, root: Path):
        self.root = root.expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.root, 0o700)

    def spec(
        self,
        attempt_id: str,
        owner_digest: str,
        term_grace_seconds: float,
    ) -> LinuxAttemptSpec:
        if not _is_lower_hex(attempt_id, _ATTEMPT_HEX_LENGTH):
            raise ValueError("invalid Linux cleanup attempt id")
        if not _is_lower_hex(owner_digest, _DIGEST_HEX_LENGTH):
            raise ValueError("invalid Linux cleanup owner digest")
        return LinuxAttemptSpec(
            attempt_id=attempt_id,
            owner_digest=owner_digest,
            record_path=self.root / f"{attempt_id}.json",
            term_grace_seconds=max(0.05, float(term_grace_seconds)),
        )

    def launch(
        self,
        spec: LinuxAttemptSpec,
        argv: Sequence[str],
        *,
        cwd: str | Path,
        env: Mapping[str, str],
        stdin: int | BinaryIO | None = None,
        text: bool = False,
    ) -> LinuxSupervisorHandle:
        if spec.record_path.exists():
            raise ValueError("Linux cleanup attempt record already exists")
        parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
        child.set_inheritable(True)
        command = [
            sys.executable, "-I", "-S", str(_HELPER_PATH),
            "--control-fd", str(child.fileno()),
            "--record-path", str(spec.record_path),
            "--attempt-id", spec.attempt_id,
            "--owner-digest", spec.owner_digest,
            "--term-grace", str(spec.term_grace_seconds),
            "--", *argv,
        ]
        try:
            process = subprocess.Popen(
                command,
                cwd=cwd,
                env=dict(env),
                stdin=subprocess.PIPE if stdin is None else stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=text,
                encoding="utf-8" if text else None,
                errors="replace" if text else None,
                pass_fds=(child.fileno(),),
                start_new_session=True,
                close_fds=True,
            )
        except Exception:
            parent.close()
            raise
        finally:
            child.close()
        handle = LinuxSupervisorHandle(spec, process, parent)
        try:
            handle.wait_ready(5.0)
        except Exception:
            handle.close()
            try:
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=1)
            raise
        return handle

    def load_complete(
        self,
        attempt_id: str,
        owner_digest: str,
        *,
        evidence_sha256: str | None = None,
    ) -> LinuxCompletionRecord | None:
        try:
            spec = self.spec(attempt_id, owner_digest, 1.0)
            record = LinuxCompletionRecord.load_strict(
                spec.record_path,
                expected_attempt_id=attempt_id,
                expected_owner_digest=owner_digest,
                expected_evidence_sha256=evidence_sha256,
            )
        except ValueError:
            return None
        return record if record.proves_empty() else None
