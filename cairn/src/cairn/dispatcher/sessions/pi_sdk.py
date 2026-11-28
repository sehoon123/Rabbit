from __future__ import annotations

import base64
import hashlib
import json
import math
import os
from pathlib import Path
import queue
import re
import shutil
import signal
import subprocess
import threading
import time
from contextlib import suppress
from dataclasses import dataclass
from typing import Callable, Sequence

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tools.dispatcher import ToolDispatcher
from cairn.dispatcher.tools.domain import (
    ArtifactDraft,
    ArtifactRef,
    FactRef,
    FinishStepDraft,
    ObservationDraft,
    ReadArtifactDraft,
    StepRef,
    ToolCall,
    ToolResult,
)
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY

PROTOCOL_VERSION = 1
PI_PACKAGE = "@earendil-works/pi-coding-agent"
PI_VERSION = "1.6.0"
MAX_FRAME_BYTES = 12 * 1024 * 1024
MAX_TOTAL_OUTPUT_BYTES = 64 * 1024 * 1024
MAX_STDERR_BYTES = 64 * 1024
MAX_CHILD_BUDGET_MS = 3_600_000
_QUEUE_SIZE = 16
_READ_CHUNK = 64 * 1024
_TERM_GRACE_SECONDS = 1.0
_REAP_GRACE_SECONDS = 2.0
_POST_TERMINAL_DRAIN_SECONDS = 0.5
_MAX_JSON_DEPTH = 64
_MAX_JSON_INTEGER_DIGITS = 19
_ENV_ALLOWLIST = frozenset(
    {
        "PATH", "HOME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "TZ",
        "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
        "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
    }
)
_PI_TOOL_CALL_ID = re.compile(r"^pi_[0-9a-f]{64}$")
_ARTIFACT_ID = re.compile(r"^art_[0-9a-f]{32}$")
_SAFE_CODE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ADAPTER_ERROR_CODES = frozenset(
    {
        "argv_not_allowed", "broker_closed", "budget_too_large", "duplicate_json_member",
        "duplicate_pi_tool_call_id", "duplicate_tool_result", "empty_frame", "expected_start",
        "frame_not_object", "frame_too_large", "invalid_artifact", "invalid_budget",
        "invalid_finish_result", "invalid_json", "invalid_message_type", "invalid_publish_result",
        "invalid_read_result", "invalid_registry_digest", "invalid_request_id", "invalid_terminate",
        "invalid_tool_arguments", "invalid_tool_schema", "invalid_tool_status", "invalid_tools",
        "invalid_utf8", "missing_api_key", "model_not_found", "output_closed", "output_drain_timeout",
        "output_error", "output_frame_too_large", "output_queue_too_large", "output_write_aborted",
        "partial_frame_at_eof", "pi_package_unavailable", "pi_version_mismatch", "protocol_error",
        "publish_artifact_mismatch", "read_artifact_mismatch", "read_content_mismatch",
        "registry_digest_mismatch", "session_stopped", "teardown_timeout", "tool_call_aborted",
        "tool_schema_mismatch", "total_input_too_large", "total_output_too_large", "unknown_request_id",
        "unknown_tool", "unsupported_version",
    }
)
_TERMINAL_OUTCOMES = frozenset(
    {
        "domain_finished", "session_ended", "cancelled", "deadline_exceeded",
        "provider_error", "protocol_error", "input_error", "unexpected_eof",
        "eof_before_start", "startup_error", "session_failed", "missing_api_key",
        "model_not_found", "session_stopped",
    }
)
_SUCCESS_TERMINALS = frozenset({"domain_finished", "session_ended"})


class PiSdkBridgeError(RuntimeError):
    """A coded bridge failure; protocol/provider text is never included."""

    def __init__(self, code: str):
        self.code = code if _SAFE_CODE.fullmatch(code) else "bridge_failure"
        super().__init__(self.code)


@dataclass(frozen=True, slots=True)
class PiSdkRunResult:
    agent_settled: bool
    aborted: bool
    domain_finished: bool
    outcome_fact_id: str | None
    usage: dict[str, object] | None
    usage_unavailable_reason: str | None
    process: ProcessResult
    terminal_outcome: str | None

    @property
    def runtime_terminal_payload(self) -> dict[str, object | None]:
        if self.process.cancelled:
            return {
                "outcome": "cancelled",
                "exit_code": self.process.returncode,
                "reason": self.process.cancel_reason or "sidecar_cancelled",
            }
        if self.process.returncode != 0:
            return {
                "outcome": "failed",
                "exit_code": self.process.returncode,
                "reason": self.terminal_outcome or "sidecar_exit",
            }
        if self.terminal_outcome is None:
            return {"outcome": "lost", "exit_code": 0, "reason": "terminal_not_observed"}
        return {"outcome": "settled", "exit_code": 0, "reason": None}


def rabbit_call_id(execution_id: str, pi_tool_call_id: str) -> str:
    if type(execution_id) is not str or not execution_id.isascii() or not execution_id:
        raise PiSdkBridgeError("invalid_execution_id")
    if type(pi_tool_call_id) is not str or _PI_TOOL_CALL_ID.fullmatch(pi_tool_call_id) is None:
        raise PiSdkBridgeError("invalid_pi_tool_call_id")
    digest = hashlib.sha256(
        execution_id.encode("ascii") + b"\0" + pi_tool_call_id.encode("utf-8")
    ).hexdigest()
    return f"pi1-{digest}"


def _exact(value: object, keys: set[str], code: str) -> dict[str, object]:
    if type(value) is not dict or set(value) != keys:
        raise PiSdkBridgeError(code)
    return value


def _bounded_string(value: object, *, minimum: int = 1, maximum: int, code: str) -> str:
    if type(value) is not str:
        raise PiSdkBridgeError(code)
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError:
        raise PiSdkBridgeError(code) from None
    if size < minimum or size > maximum:
        raise PiSdkBridgeError(code)
    return value


def _canonical_base64(value: object, *, maximum: int = 8 * 1024 * 1024) -> bytes:
    text = _bounded_string(value, minimum=0, maximum=MAX_FRAME_BYTES, code="invalid_tool_arguments")
    try:
        decoded = base64.b64decode(text, validate=True)
    except (ValueError, TypeError):
        raise PiSdkBridgeError("invalid_tool_arguments") from None
    if len(decoded) > maximum or base64.b64encode(decoded).decode("ascii") != text:
        raise PiSdkBridgeError("invalid_tool_arguments")
    return decoded


def decode_tool_call(
    execution_id: str,
    name: str,
    pi_tool_call_id: str,
    arguments: object,
) -> ToolCall:
    if name == "publish_observation":
        value = _exact(
            arguments,
            {"description", "artifact"}
            | ({"kind"} if type(arguments) is dict and "kind" in arguments else set())
            | ({"source_fact_ids"} if type(arguments) is dict and "source_fact_ids" in arguments else set()),
            "invalid_tool_arguments",
        )
        description = _bounded_string(
            value["description"], maximum=16 * 1024, code="invalid_tool_arguments"
        )
        kind = value.get("kind", "observation")
        if type(kind) is not str or kind not in {
            "observation", "inference", "negative_result", "execution_error"
        }:
            raise PiSdkBridgeError("invalid_tool_arguments")
        sources = value.get("source_fact_ids", [])
        if type(sources) is not list or len(sources) > 64:
            raise PiSdkBridgeError("invalid_tool_arguments")
        source_fact_ids = tuple(
            _bounded_string(item, maximum=256, code="invalid_tool_arguments") for item in sources
        )
        if len(set(source_fact_ids)) != len(source_fact_ids):
            raise PiSdkBridgeError("invalid_tool_arguments")
        artifact = _exact(
            value["artifact"], {"content", "kind", "media_type", "redaction"},
            "invalid_tool_arguments",
        )
        artifact_kind = artifact["kind"]
        if type(artifact_kind) is not str or artifact_kind not in {
            "tool_output", "http_request", "http_response", "screenshot", "diagnostic"
        }:
            raise PiSdkBridgeError("invalid_tool_arguments")
        redaction = artifact["redaction"]
        if type(redaction) is not str or redaction not in {"none", "credentials_removed"}:
            raise PiSdkBridgeError("invalid_tool_arguments")
        media_type = _bounded_string(
            artifact["media_type"], minimum=3, maximum=255, code="invalid_tool_arguments"
        )
        draft = ObservationDraft(
            description=description,
            kind=kind,
            source_fact_ids=source_fact_ids,
            artifact=ArtifactDraft(
                content=_canonical_base64(artifact["content"]),
                kind=artifact_kind,
                media_type=media_type,
                redaction=redaction,
            ),
        )
    elif name == "finish_step":
        value = _exact(arguments, {"outcome_fact_id"}, "invalid_tool_arguments")
        draft = FinishStepDraft(
            _bounded_string(value["outcome_fact_id"], maximum=256, code="invalid_tool_arguments")
        )
    elif name == "read_artifact":
        value = _exact(arguments, {"artifact_id"}, "invalid_tool_arguments")
        artifact_id = _bounded_string(
            value["artifact_id"], maximum=256, code="invalid_tool_arguments"
        )
        if _ARTIFACT_ID.fullmatch(artifact_id) is None:
            raise PiSdkBridgeError("invalid_tool_arguments")
        draft = ReadArtifactDraft(artifact_id)
    else:
        raise PiSdkBridgeError("unknown_tool")
    return ToolCall(rabbit_call_id(execution_id, pi_tool_call_id), name, draft)


def _artifact(ref: ArtifactRef | None) -> dict[str, object] | None:
    if ref is None:
        return None
    return {
        "artifact_id": ref.artifact_id,
        "kind": ref.kind,
        "media_type": ref.media_type,
        "byte_length": ref.byte_length,
        "sha256": ref.sha256,
        "key": ref.key,
    }


def _fact(ref: FactRef | None) -> dict[str, object] | None:
    return None if ref is None else {"fact_id": ref.fact_id, "key": ref.key}


def _step(ref: StepRef | None) -> dict[str, object] | None:
    return None if ref is None else {
        "step_id": ref.step_id, "outcome_fact_id": ref.outcome_fact_id, "key": ref.key,
    }


def encode_tool_result(result: ToolResult, request_id: int) -> dict[str, object]:
    if (
        type(result) is not ToolResult
        or type(request_id) is not int
        or request_id < 1
        or result.status not in {"success", "refusal", "uncertain"}
        or type(result.diagnostic) is not str
        or len(result.diagnostic.encode("utf-8")) > 16 * 1024
        or (result.content is not None and type(result.content) is not bytes)
    ):
        raise PiSdkBridgeError("invalid_tool_result")
    if result.name == "publish_observation":
        valid = (
            result.step is None and result.content is None
            and ((result.artifact is not None and result.fact is not None) if result.status == "success" else result.fact is None)
        )
    elif result.name == "finish_step":
        valid = (
            result.artifact is None and result.fact is None and result.content is None
            and ((result.step is not None) if result.status == "success" else result.step is None)
        )
    elif result.name == "read_artifact":
        valid = (
            result.fact is None and result.step is None
            and ((result.artifact is not None and result.content is not None) if result.status == "success" else result.content is None)
        )
    else:
        valid = False
    if not valid:
        raise PiSdkBridgeError("invalid_tool_result")
    content = None if result.content is None else base64.b64encode(result.content).decode("ascii")
    return {
        "v": PROTOCOL_VERSION,
        "type": "tool_result",
        "request_id": request_id,
        "status": result.status,
        "diagnostic": result.diagnostic,
        "artifact": _artifact(result.artifact),
        "fact": _fact(result.fact),
        "step": _step(result.step),
        "content_base64": content,
        "terminate": result.name == "finish_step" and result.status == "success",
    }


def build_child_environment(worker: WorkerConfig) -> dict[str, str]:
    if worker.type != "pi" or worker.pi_execute_backend != "sdk":
        raise PiSdkBridgeError("invalid_sdk_worker")
    api_key = worker.env.get("PI_API_KEY", "")
    if not api_key:
        raise PiSdkBridgeError("missing_sdk_environment")
    child: dict[str, str] = {"PI_API_KEY": api_key}
    for key in _ENV_ALLOWLIST:
        value = worker.env.get(key, os.environ.get(key))
        if value:
            child[key] = value
    return child


def _adapter_root() -> Path:
    return Path(__file__).resolve().parents[4] / "pi-sdk"


def default_adapter_argv() -> tuple[str, ...]:
    node = shutil.which("node")
    if node is None:
        raise PiSdkBridgeError("node_unavailable")
    try:
        node = str(Path(node).resolve(strict=True))
        version = subprocess.run(
            [node, "--version"], check=True, capture_output=True, text=True, timeout=5,
            env={key: value for key, value in os.environ.items() if key in _ENV_ALLOWLIST},
        ).stdout.strip()
        parts = tuple(int(part) for part in version.removeprefix("v").split("."))
    except (OSError, subprocess.SubprocessError, ValueError):
        raise PiSdkBridgeError("node_version_unavailable") from None
    if parts < (22, 19, 0):
        raise PiSdkBridgeError("node_version_unsupported")
    root = _adapter_root()
    try:
        package = json.loads(
            (root / "node_modules" / PI_PACKAGE / "package.json").read_text(encoding="utf-8")
        )
        lock = json.loads((root / "package-lock.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        raise PiSdkBridgeError("pi_package_unavailable") from None
    lock_version = lock.get("packages", {}).get("node_modules/" + PI_PACKAGE, {}).get("version")
    if package.get("version") != PI_VERSION or lock_version != PI_VERSION:
        raise PiSdkBridgeError("pi_version_mismatch")
    return (node, str((root / "adapter.mjs").resolve(strict=True)))


def _json_loads_strict(raw: bytes) -> dict[str, object]:
    try:
        text = raw.decode("utf-8", errors="strict")

        def pairs(items: list[tuple[str, object]]) -> dict[str, object]:
            value: dict[str, object] = {}
            for key, item in items:
                if key in value:
                    raise PiSdkBridgeError("duplicate_json_member")
                value[key] = item
            return value

        def integer(encoded: str) -> int:
            digits = encoded.removeprefix("-")
            if len(digits) > _MAX_JSON_INTEGER_DIGITS:
                raise PiSdkBridgeError("invalid_json_number")
            value = int(encoded)
            if not -(2**63) <= value <= 2**63 - 1:
                raise PiSdkBridgeError("invalid_json_number")
            return value

        def floating(encoded: str) -> float:
            value = float(encoded)
            if not math.isfinite(value):
                raise PiSdkBridgeError("invalid_json_number")
            return value

        value = json.loads(
            text,
            object_pairs_hook=pairs,
            parse_int=integer,
            parse_float=floating,
            parse_constant=lambda _value: (_ for _ in ()).throw(PiSdkBridgeError("invalid_json")),
        )

        def validate_depth(item: object, depth: int = 0) -> None:
            if depth > _MAX_JSON_DEPTH:
                raise PiSdkBridgeError("json_depth_exceeded")
            if type(item) is dict:
                for key, child in item.items():
                    if type(key) is not str:
                        raise PiSdkBridgeError("invalid_json")
                    validate_depth(child, depth + 1)
            elif type(item) is list:
                for child in item:
                    validate_depth(child, depth + 1)

        validate_depth(value)
    except PiSdkBridgeError:
        raise
    except (UnicodeError, json.JSONDecodeError, RecursionError, ValueError, OverflowError):
        raise PiSdkBridgeError("invalid_json") from None
    if type(value) is not dict:
        raise PiSdkBridgeError("frame_not_object")
    return value


@dataclass(slots=True)
class _WriteRequest:
    encoded: bytes
    done: threading.Event
    error: str | None = None


class InteractiveJsonlProcess:
    """One bounded binary JSONL child; it deliberately makes no cleanup-certainty claim."""

    def __init__(self, argv: Sequence[str], cwd: Path, env: dict[str, str]):
        if not argv or any(type(item) is not str or not item for item in argv):
            raise PiSdkBridgeError("invalid_adapter_argv")
        self.argv = tuple(argv)
        if not cwd.is_absolute():
            raise PiSdkBridgeError("cwd_not_absolute")
        try:
            resolved_cwd = cwd.resolve(strict=True)
        except OSError:
            raise PiSdkBridgeError("cwd_unavailable") from None
        if not resolved_cwd.is_dir():
            raise PiSdkBridgeError("cwd_unavailable")
        self.cwd = resolved_cwd
        self.env = dict(env)
        self._process: subprocess.Popen[bytes] | None = None
        self._frames: queue.Queue[object] = queue.Queue(maxsize=_QUEUE_SIZE)
        self._writes: queue.Queue[_WriteRequest] = queue.Queue(maxsize=2)
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._writer_thread: threading.Thread | None = None
        self._state_lock = threading.Lock()
        self._cancel_reason: str | None = None
        self._force = False
        self._reader_error: str | None = None
        self._stderr_bytes = 0
        self._stderr_truncated = False
        self._stdout_eof = False
        self._stderr_eof = False

    def start(self) -> None:
        try:
            self._process = subprocess.Popen(
                list(self.argv), cwd=self.cwd, env=self.env,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=False, start_new_session=(os.name == "posix"),
            )
        except OSError:
            raise PiSdkBridgeError("sidecar_spawn_failed") from None
        self._stdout_thread = threading.Thread(target=self._read_stdout, daemon=True)
        self._stderr_thread = threading.Thread(target=self._read_stderr, daemon=True)
        self._writer_thread = threading.Thread(target=self._write_stdin, daemon=True)
        self._stdout_thread.start()
        self._stderr_thread.start()
        self._writer_thread.start()

    def write(
        self,
        value: dict[str, object],
        *,
        deadline_monotonic: float,
        stopped: Callable[[], bool],
    ) -> None:
        encoded = (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        if len(encoded) > MAX_FRAME_BYTES:
            raise PiSdkBridgeError("input_frame_too_large")
        if self._process is None:
            raise PiSdkBridgeError("sidecar_not_started")
        request = _WriteRequest(encoded, threading.Event())
        while True:
            if stopped():
                raise PiSdkBridgeError("sidecar_write_stopped")
            if time.monotonic() >= deadline_monotonic:
                raise PiSdkBridgeError("sidecar_write_timeout")
            try:
                self._writes.put(request, timeout=0.02)
                break
            except queue.Full:
                continue
        while not request.done.wait(0.02):
            if stopped():
                raise PiSdkBridgeError("sidecar_write_stopped")
            if time.monotonic() >= deadline_monotonic:
                raise PiSdkBridgeError("sidecar_write_timeout")
        if request.error is not None:
            raise PiSdkBridgeError(request.error)

    def next_frame(
        self, timeout: float, *, allow_eof: bool = False,
    ) -> dict[str, object] | object | None:
        try:
            item = self._frames.get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None
        if isinstance(item, PiSdkBridgeError):
            raise item
        if item is _EOF:
            if allow_eof:
                return _EOF
            raise PiSdkBridgeError("unexpected_eof")
        assert type(item) is dict
        return item

    def cancel(self, reason: str) -> None:
        with self._state_lock:
            if self._cancel_reason is None:
                self._cancel_reason = reason

    def kill(self) -> None:
        with self._state_lock:
            self._force = True

    @property
    def cancel_reason(self) -> str | None:
        with self._state_lock:
            return self._cancel_reason

    @property
    def force_requested(self) -> bool:
        with self._state_lock:
            return self._force

    def finish(self, *, timed_out: bool = False) -> ProcessResult:
        process = self._process
        assert process is not None
        if process.poll() is None:
            try:
                process.wait(timeout=0.25)
            except subprocess.TimeoutExpired:
                pass
        if process.poll() is None:
            with suppress(ProcessLookupError, PermissionError, OSError):
                if os.name == "posix":
                    os.killpg(process.pid, signal.SIGTERM)
                else:
                    process.terminate()
            try:
                process.wait(timeout=_TERM_GRACE_SECONDS)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError, PermissionError, OSError):
                    if os.name == "posix":
                        os.killpg(process.pid, signal.SIGKILL)
                    else:
                        process.kill()
        reaped = False
        try:
            process.wait(timeout=_REAP_GRACE_SECONDS)
            reaped = True
        except (subprocess.TimeoutExpired, ChildProcessError, OSError):
            pass
        if self._writer_thread is None or not self._writer_thread.is_alive():
            with suppress(Exception):
                if process.stdin is not None:
                    process.stdin.close()
        for thread in (self._writer_thread, self._stdout_thread, self._stderr_thread):
            if thread is not None:
                thread.join(timeout=1)
        pipes_drained = bool(
            self._stdout_thread and not self._stdout_thread.is_alive() and self._stdout_eof
            and self._stderr_thread and not self._stderr_thread.is_alive() and self._stderr_eof
        )
        stderr = ""
        if self._stderr_bytes:
            stderr = "sidecar_stderr_suppressed"
            if self._stderr_truncated:
                stderr += "_truncated"
        if self._reader_error:
            stderr = self._reader_error
        return ProcessResult(
            returncode=process.returncode if process.returncode is not None else 1,
            stdout="",
            stderr=stderr,
            timed_out=timed_out,
            cancelled=self.cancel_reason is not None,
            cancel_reason=self.cancel_reason,
            reaped=reaped,
            pipes_drained=pipes_drained,
            processes_remaining=None,
        )

    def _write_stdin(self) -> None:
        process = self._process
        assert process is not None and process.stdin is not None
        while True:
            try:
                request = self._writes.get(timeout=0.05)
            except queue.Empty:
                if process.poll() is not None:
                    return
                continue
            try:
                process.stdin.write(request.encoded)
                process.stdin.flush()
            except (BrokenPipeError, OSError, ValueError):
                request.error = "sidecar_input_closed"
            finally:
                request.done.set()
            if request.error is not None:
                return

    def _offer(self, value: object) -> None:
        try:
            self._frames.put_nowait(value)
        except queue.Full:
            self._reader_error = "output_queue_exceeded"
            self.kill()

    def _read_stdout(self) -> None:
        process = self._process
        assert process is not None and process.stdout is not None
        buffer = bytearray()
        total = 0
        failed = False
        try:
            while True:
                chunk = process.stdout.read1(_READ_CHUNK)
                if not chunk:
                    self._stdout_eof = True
                    break
                total += len(chunk)
                if total > MAX_TOTAL_OUTPUT_BYTES:
                    if not failed:
                        self._offer(PiSdkBridgeError("total_output_too_large"))
                    failed = True
                    continue
                if failed:
                    continue
                buffer.extend(chunk)
                while True:
                    newline = buffer.find(b"\n")
                    if newline < 0:
                        if len(buffer) > MAX_FRAME_BYTES:
                            self._offer(PiSdkBridgeError("frame_too_large"))
                            failed = True
                            buffer.clear()
                        break
                    raw = bytes(buffer[:newline])
                    del buffer[: newline + 1]
                    if raw.endswith(b"\r"):
                        raw = raw[:-1]
                    if not raw:
                        self._offer(PiSdkBridgeError("empty_frame"))
                        failed = True
                        break
                    if len(raw) > MAX_FRAME_BYTES:
                        self._offer(PiSdkBridgeError("frame_too_large"))
                        failed = True
                        break
                    try:
                        self._offer(_json_loads_strict(raw))
                    except PiSdkBridgeError as exc:
                        self._offer(exc)
                        failed = True
                        break
            if buffer and not failed:
                self._offer(PiSdkBridgeError("partial_frame_at_eof"))
            else:
                self._offer(_EOF)
        except (OSError, ValueError):
            self._offer(PiSdkBridgeError("stdout_read_failed"))
        finally:
            with suppress(Exception):
                process.stdout.close()

    def _read_stderr(self) -> None:
        process = self._process
        assert process is not None and process.stderr is not None
        try:
            while True:
                chunk = process.stderr.read1(_READ_CHUNK)
                if not chunk:
                    self._stderr_eof = True
                    break
                retained = min(len(chunk), max(0, MAX_STDERR_BYTES - self._stderr_bytes))
                self._stderr_bytes += retained
                if retained < len(chunk) or self._stderr_bytes >= MAX_STDERR_BYTES:
                    self._stderr_truncated = True
        except (OSError, ValueError):
            pass
        finally:
            with suppress(Exception):
                process.stderr.close()


_EOF = object()


def _validate_hello(value: object) -> None:
    hello = _exact(
        value, {"v", "type", "pi_package", "pi_version", "registry_sha256"},
        "invalid_hello",
    )
    if (
        type(hello["v"]) is not int or hello["v"] != PROTOCOL_VERSION
        or type(hello["type"]) is not str or hello["type"] != "hello"
        or type(hello["pi_package"]) is not str or hello["pi_package"] != PI_PACKAGE
        or type(hello["pi_version"]) is not str or hello["pi_version"] != PI_VERSION
        or type(hello["registry_sha256"]) is not str
        or hello["registry_sha256"] != DEFAULT_TOOL_REGISTRY.sha256
    ):
        raise PiSdkBridgeError("hello_mismatch")


def _tool_call_frame(value: object) -> tuple[int, str, str, object]:
    frame = _exact(
        value, {"v", "type", "request_id", "pi_tool_call_id", "name", "arguments"},
        "invalid_tool_call",
    )
    request_id = frame["request_id"]
    if (
        type(frame["v"]) is not int or frame["v"] != PROTOCOL_VERSION
        or type(frame["type"]) is not str or frame["type"] != "tool_call"
        or type(request_id) is not int or request_id < 1
        or type(frame["name"]) is not str
        or type(frame["pi_tool_call_id"]) is not str
    ):
        raise PiSdkBridgeError("invalid_tool_call")
    return request_id, frame["pi_tool_call_id"], frame["name"], frame["arguments"]


def _validate_event(value: object) -> tuple[str, dict[str, object] | None]:
    if (
        type(value) is not dict or type(value.get("v")) is not int
        or value.get("v") != PROTOCOL_VERSION or type(value.get("type")) is not str
        or value.get("type") != "event" or type(value.get("event")) is not str
    ):
        raise PiSdkBridgeError("invalid_event")
    event = value["event"]
    if event == "session_started":
        _exact(value, {"v", "type", "event"}, "invalid_event")
    elif event in {"tool_execution_start"}:
        _exact(value, {"v", "type", "event", "pi_tool_call_id", "name"}, "invalid_event")
        if type(value["name"]) is not str or value["name"] not in {
            spec.name for spec in DEFAULT_TOOL_REGISTRY.specs
        }:
            raise PiSdkBridgeError("invalid_event")
        rabbit_call_id("event", value["pi_tool_call_id"])
    elif event == "tool_execution_end":
        expected = {"v", "type", "event", "pi_tool_call_id", "name", "is_error"}
        if "duration_ms" in value:
            expected.add("duration_ms")
        _exact(value, expected, "invalid_event")
        if type(value["is_error"]) is not bool or type(value["name"]) is not str or value["name"] not in {
            spec.name for spec in DEFAULT_TOOL_REGISTRY.specs
        }:
            raise PiSdkBridgeError("invalid_event")
        rabbit_call_id("event", value["pi_tool_call_id"])
        if "duration_ms" in value and (
            type(value["duration_ms"]) not in {int, float}
            or not math.isfinite(value["duration_ms"])
            or value["duration_ms"] < 0
        ):
            raise PiSdkBridgeError("invalid_event")
    elif event == "agent_end":
        _exact(value, {"v", "type", "event", "will_retry"}, "invalid_event")
        if type(value["will_retry"]) is not bool:
            raise PiSdkBridgeError("invalid_event")
    elif event == "agent_settled":
        _exact(value, {"v", "type", "event", "aborted"}, "invalid_event")
        if type(value["aborted"]) is not bool:
            raise PiSdkBridgeError("invalid_event")
    elif event == "provider_turn":
        expected = {"v", "type", "event", "stop_category"}
        if "usage" in value:
            expected.add("usage")
        _exact(value, expected, "invalid_event")
        if type(value["stop_category"]) is not str or value["stop_category"] not in {
            "stop", "tool_use", "length", "error", "aborted", "other"
        }:
            raise PiSdkBridgeError("invalid_event")
        if "usage" in value:
            _validate_usage(value["usage"])
            return event, value["usage"]
    else:
        raise PiSdkBridgeError("unknown_event")
    return event, None


def _validate_usage(value: object) -> None:
    if type(value) is not dict or not value:
        raise PiSdkBridgeError("invalid_usage")
    allowed = {"input", "output", "cacheRead", "cacheWrite", "totalTokens", "cost"}
    if not set(value) <= allowed:
        raise PiSdkBridgeError("invalid_usage")
    for key, item in value.items():
        if key == "cost":
            if type(item) is not dict or not set(item) <= {
                "input", "output", "cacheRead", "cacheWrite", "total"
            }:
                raise PiSdkBridgeError("invalid_usage")
            values = item.values()
        else:
            values = (item,)
        if any(type(number) not in {int, float} or not math.isfinite(number) for number in values):
            raise PiSdkBridgeError("invalid_usage")


def _terminal(value: object) -> tuple[str, int]:
    frame = _exact(value, {"v", "type", "outcome", "exit_code"}, "invalid_terminal")
    outcome = frame["outcome"]
    exit_code = frame["exit_code"]
    if (
        type(frame["v"]) is not int or frame["v"] != PROTOCOL_VERSION
        or type(frame["type"]) is not str or frame["type"] != "terminal"
        or type(outcome) is not str or outcome not in _TERMINAL_OUTCOMES
        or type(exit_code) is not int
        or exit_code != (0 if outcome in _SUCCESS_TERMINALS else 1)
    ):
        raise PiSdkBridgeError("invalid_terminal")
    return outcome, exit_code


def run_pi_sdk_execute(
    *,
    worker: WorkerConfig,
    prompt: str,
    cwd: Path,
    dispatcher: ToolDispatcher,
    cancellation: TaskCancellation,
    deadline_monotonic: float,
    on_domain_finish: Callable[[str], None],
    adapter_argv: Sequence[str] | None = None,
    lease: object | None = None,
) -> PiSdkRunResult:
    if worker.type != "pi" or worker.pi_execute_backend != "sdk":
        raise PiSdkBridgeError("invalid_sdk_worker")
    provider = worker.env.get("PI_PROVIDER", "")
    model = worker.env.get("PI_MODEL", "")
    if not provider or not model or not worker.env.get("PI_API_KEY"):
        raise PiSdkBridgeError("missing_sdk_environment")
    if any(worker.env.get(key, "").strip() for key in ("PI_BASE_URL", "PI_PROVIDER_API")):
        raise PiSdkBridgeError("unsupported_sdk_routing")

    def lease_failed() -> bool:
        return lease is not None and getattr(lease, "failure", None) is not None

    if cancellation.is_cancelled:
        raise PiSdkBridgeError("cancelled_before_start")
    if lease_failed():
        raise PiSdkBridgeError("lease_failed_before_start")
    if deadline_monotonic <= time.monotonic():
        raise PiSdkBridgeError("deadline_exceeded")
    try:
        absolute_cwd = cwd.resolve(strict=True)
    except OSError:
        raise PiSdkBridgeError("cwd_unavailable") from None
    if not absolute_cwd.is_absolute() or not absolute_cwd.is_dir():
        raise PiSdkBridgeError("cwd_not_absolute")

    argv = tuple(adapter_argv) if adapter_argv is not None else default_adapter_argv()
    process = InteractiveJsonlProcess(argv, absolute_cwd, build_child_environment(worker))
    process.start()
    cancellation.attach_process(process)
    if lease is not None:
        lease.attach_process(process)
    terminal_outcome: str | None = None
    agent_settled = False
    aborted = False
    domain_finished = False
    outcome_fact_id: str | None = None
    usage: dict[str, object] | None = None
    protocol_error: PiSdkBridgeError | None = None
    timed_out = False
    cancel_sent = False
    cancel_deadline: float | None = None
    seen_request_ids: set[int] = set()
    session_started = False
    active_tool_events: set[str] = set()
    admission_closed = False

    def write_stopped() -> bool:
        return (
            cancellation.is_cancelled or lease_failed()
            or process.force_requested or time.monotonic() >= deadline_monotonic
        )

    def write_frame(value: dict[str, object], *, include_domain_finish: bool = True) -> None:
        process.write(
            value,
            deadline_monotonic=deadline_monotonic,
            stopped=lambda: write_stopped() or (include_domain_finish and domain_finished),
        )

    try:
        hello_deadline = min(deadline_monotonic, time.monotonic() + 5.0)
        hello: object | None = None
        while hello is None:
            if cancellation.is_cancelled or process.cancel_reason is not None:
                raise PiSdkBridgeError("cancelled_before_start")
            if lease_failed():
                raise PiSdkBridgeError("lease_failed_before_start")
            if process.force_requested:
                raise PiSdkBridgeError("process_killed")
            now = time.monotonic()
            if now >= hello_deadline:
                code = "deadline_exceeded" if now >= deadline_monotonic else "hello_timeout"
                raise PiSdkBridgeError(code)
            hello = process.next_frame(0.05)
        _validate_hello(hello)
        if write_stopped():
            raise PiSdkBridgeError("stopped_before_start")
        budget_ms = min(
            MAX_CHILD_BUDGET_MS,
            max(1, math.ceil((deadline_monotonic - time.monotonic()) * 1000)),
        )
        write_frame(
            {
                "v": PROTOCOL_VERSION,
                "type": "start",
                "run_id": dispatcher.context.identity.execution_id,
                "cwd": str(absolute_cwd),
                "provider": provider,
                "model": model,
                "system_prompt": (
                    "You are the bounded Rabbit Execute worker. Use only the supplied managed tools. "
                    "Publish objective evidence, then finish_step with the returned Fact ID. "
                    "Assistant prose never completes the Step."
                ),
                "prompt": prompt,
                "tools": list(DEFAULT_TOOL_REGISTRY.schemas()),
                "tool_registry_sha256": DEFAULT_TOOL_REGISTRY.sha256,
                "budget_ms": budget_ms,
            },
            include_domain_finish=False,
        )
        while terminal_outcome is None:
            now = time.monotonic()
            if cancel_deadline is not None and now >= cancel_deadline:
                raise PiSdkBridgeError("cancel_grace_exceeded")
            reason = cancellation.reason or process.cancel_reason
            if lease_failed():
                raise PiSdkBridgeError("heartbeat_lease_failed")
            if process.force_requested:
                raise PiSdkBridgeError("process_killed")
            if reason is not None and not cancel_sent:
                cancel_deadline = min(deadline_monotonic, now + _TERM_GRACE_SECONDS)
                process.write(
                    {"v": PROTOCOL_VERSION, "type": "cancel", "reason": "task_cancelled"},
                    deadline_monotonic=cancel_deadline,
                    stopped=lambda: process.force_requested or lease_failed(),
                )
                cancel_sent = True
            if now >= deadline_monotonic and not cancel_sent:
                timed_out = True
                cancel_deadline = now + _TERM_GRACE_SECONDS
                process.write(
                    {"v": PROTOCOL_VERSION, "type": "cancel", "reason": "deadline_exceeded"},
                    deadline_monotonic=cancel_deadline,
                    stopped=lambda: process.force_requested or lease_failed(),
                )
                cancel_sent = True
            frame = process.next_frame(0.05)
            if frame is None:
                continue
            assert type(frame) is dict
            frame_type = frame.get("type")
            if type(frame_type) is not str:
                raise PiSdkBridgeError("unknown_frame")
            if protocol_error is not None and frame_type != "terminal":
                raise PiSdkBridgeError("frame_after_error")
            if not session_started and not (
                frame_type in {"error", "terminal"}
                or (frame_type == "event" and frame.get("event") == "session_started")
            ):
                raise PiSdkBridgeError("frame_before_session")
            if frame_type == "tool_call":
                if admission_closed or domain_finished:
                    raise PiSdkBridgeError("tool_call_after_authority_closed")
                if cancellation.is_cancelled or lease_failed():
                    raise PiSdkBridgeError("tool_authority_stopped")
                request_id, pi_id, name, arguments = _tool_call_frame(frame)
                if request_id in seen_request_ids:
                    raise PiSdkBridgeError("duplicate_request_id")
                seen_request_ids.add(request_id)
                call = decode_tool_call(
                    dispatcher.context.identity.execution_id, name, pi_id, arguments
                )
                if cancellation.is_cancelled or lease_failed() or domain_finished:
                    raise PiSdkBridgeError("tool_authority_stopped")
                result = dispatcher.invoke(call)
                if result.status == "uncertain" and result.name in {
                    "publish_observation", "finish_step",
                }:
                    admission_closed = True
                    raise PiSdkBridgeError("managed_write_uncertain")
                if result.name == "finish_step" and result.status == "success":
                    assert result.step is not None
                    outcome_fact_id = result.step.outcome_fact_id
                    domain_finished = True
                    admission_closed = True
                    try:
                        on_domain_finish(outcome_fact_id)
                    except Exception:
                        pass
                write_frame(
                    encode_tool_result(result, request_id),
                    include_domain_finish=False,
                )
            elif frame_type == "event":
                event, event_usage = _validate_event(frame)
                if event == "session_started":
                    if session_started:
                        raise PiSdkBridgeError("duplicate_session_started")
                    session_started = True
                elif event == "tool_execution_start":
                    pi_id = frame["pi_tool_call_id"]
                    if pi_id in active_tool_events:
                        raise PiSdkBridgeError("duplicate_tool_event_start")
                    active_tool_events.add(pi_id)
                elif event == "tool_execution_end":
                    pi_id = frame["pi_tool_call_id"]
                    if pi_id not in active_tool_events:
                        raise PiSdkBridgeError("tool_event_end_without_start")
                    active_tool_events.remove(pi_id)
                if event == "agent_settled":
                    agent_settled = True
                    aborted = bool(frame["aborted"])
                if event_usage is not None:
                    usage = dict(event_usage)
            elif frame_type == "error":
                error = _exact(frame, {"v", "type", "code"}, "invalid_error")
                if (
                    type(error["v"]) is not int or error["v"] != PROTOCOL_VERSION
                    or type(error["type"]) is not str or error["type"] != "error"
                    or type(error["code"]) is not str
                    or error["code"] not in _ADAPTER_ERROR_CODES
                ):
                    raise PiSdkBridgeError("invalid_error")
                admission_closed = True
                protocol_error = PiSdkBridgeError(error["code"])
            elif frame_type == "terminal":
                terminal_outcome, _exit_code = _terminal(frame)
                if not session_started and terminal_outcome in _SUCCESS_TERMINALS:
                    raise PiSdkBridgeError("terminal_before_session")
                if active_tool_events:
                    raise PiSdkBridgeError("terminal_with_active_tool_event")
                if terminal_outcome in _SUCCESS_TERMINALS and not agent_settled:
                    raise PiSdkBridgeError("terminal_before_agent_settled")
            else:
                raise PiSdkBridgeError("unknown_frame")

        if terminal_outcome == "domain_finished" and not domain_finished:
            raise PiSdkBridgeError("unconfirmed_domain_finish")
        drain_deadline = min(
            deadline_monotonic + _TERM_GRACE_SECONDS,
            time.monotonic() + _POST_TERMINAL_DRAIN_SECONDS,
        )
        while True:
            if time.monotonic() >= drain_deadline:
                raise PiSdkBridgeError("post_terminal_eof_timeout")
            trailing = process.next_frame(0.02, allow_eof=True)
            if trailing is _EOF:
                break
            if trailing is not None:
                raise PiSdkBridgeError("frame_after_terminal")
    except PiSdkBridgeError as exc:
        protocol_error = exc
        admission_closed = True
        process.kill()
    except Exception:
        protocol_error = PiSdkBridgeError("bridge_failure")
        admission_closed = True
        process.kill()
    finally:
        cancellation.attach_process(None)
        if lease is not None:
            lease.attach_process(None)
        result = process.finish(timed_out=timed_out)
    if protocol_error is not None and not domain_finished:
        raise PiSdkBridgeError(protocol_error.code)
    if not domain_finished and (
        terminal_outcome not in _SUCCESS_TERMINALS or result.returncode != 0
    ):
        raise PiSdkBridgeError(protocol_error.code if protocol_error else "sidecar_failed")
    return PiSdkRunResult(
        agent_settled=agent_settled,
        aborted=aborted,
        domain_finished=domain_finished,
        outcome_fact_id=outcome_fact_id,
        usage=usage,
        usage_unavailable_reason=None if usage is not None else "provider_usage_not_emitted",
        process=result,
        terminal_outcome=terminal_outcome,
    )
