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
        if kind not in {"observation", "inference", "negative_result", "execution_error"}:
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
        if artifact_kind not in {
            "tool_output", "http_request", "http_response", "screenshot", "diagnostic"
        }:
            raise PiSdkBridgeError("invalid_tool_arguments")
        redaction = artifact["redaction"]
        if redaction not in {"none", "credentials_removed"}:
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
    return (node, str(root / "adapter.mjs"))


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
        value = json.loads(
            text,
            object_pairs_hook=pairs,
            parse_constant=lambda _value: (_ for _ in ()).throw(PiSdkBridgeError("invalid_json")),
        )
    except PiSdkBridgeError:
        raise
    except (UnicodeError, json.JSONDecodeError):
        raise PiSdkBridgeError("invalid_json") from None
    if type(value) is not dict:
        raise PiSdkBridgeError("frame_not_object")
    return value


class InteractiveJsonlProcess:
    """One bounded binary JSONL child; it deliberately makes no cleanup-certainty claim."""

    def __init__(self, argv: Sequence[str], cwd: Path, env: dict[str, str]):
        if not argv or any(type(item) is not str or not item for item in argv):
            raise PiSdkBridgeError("invalid_adapter_argv")
        self.argv = tuple(argv)
        self.cwd = cwd
        self.env = dict(env)
        self._process: subprocess.Popen[bytes] | None = None
        self._frames: queue.Queue[object] = queue.Queue(maxsize=_QUEUE_SIZE)
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._write_lock = threading.Lock()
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
        self._stdout_thread.start()
        self._stderr_thread.start()

    def write(self, value: dict[str, object]) -> None:
        encoded = (json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        if len(encoded) > MAX_FRAME_BYTES:
            raise PiSdkBridgeError("input_frame_too_large")
        process = self._process
        if process is None or process.stdin is None:
            raise PiSdkBridgeError("sidecar_not_started")
        with self._write_lock:
            try:
                process.stdin.write(encoded)
                process.stdin.flush()
            except (BrokenPipeError, OSError, ValueError):
                raise PiSdkBridgeError("sidecar_input_closed") from None

    def next_frame(self, timeout: float) -> dict[str, object] | None:
        try:
            item = self._frames.get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None
        if isinstance(item, PiSdkBridgeError):
            raise item
        if item is _EOF:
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
        with suppress(Exception):
            if process.stdin is not None:
                process.stdin.close()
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
        for thread in (self._stdout_thread, self._stderr_thread):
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
        hello["v"] != PROTOCOL_VERSION
        or hello["type"] != "hello"
        or hello["pi_package"] != PI_PACKAGE
        or hello["pi_version"] != PI_VERSION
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
        frame["v"] != PROTOCOL_VERSION or frame["type"] != "tool_call"
        or type(request_id) is not int or request_id < 1
        or type(frame["name"]) is not str
        or type(frame["pi_tool_call_id"]) is not str
    ):
        raise PiSdkBridgeError("invalid_tool_call")
    return request_id, frame["pi_tool_call_id"], frame["name"], frame["arguments"]


def _validate_event(value: object) -> tuple[str, dict[str, object] | None]:
    if type(value) is not dict or value.get("v") != PROTOCOL_VERSION or value.get("type") != "event":
        raise PiSdkBridgeError("invalid_event")
    event = value.get("event")
    if event == "session_started":
        _exact(value, {"v", "type", "event"}, "invalid_event")
    elif event in {"tool_execution_start"}:
        _exact(value, {"v", "type", "event", "pi_tool_call_id", "name"}, "invalid_event")
        if value["name"] not in {spec.name for spec in DEFAULT_TOOL_REGISTRY.specs}:
            raise PiSdkBridgeError("invalid_event")
        rabbit_call_id("event", value["pi_tool_call_id"])
    elif event == "tool_execution_end":
        expected = {"v", "type", "event", "pi_tool_call_id", "name", "is_error"}
        if "duration_ms" in value:
            expected.add("duration_ms")
        _exact(value, expected, "invalid_event")
        if type(value["is_error"]) is not bool or value["name"] not in {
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
        if value["stop_category"] not in {"stop", "tool_use", "length", "error", "aborted", "other"}:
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
        frame["v"] != PROTOCOL_VERSION or frame["type"] != "terminal"
        or outcome not in _TERMINAL_OUTCOMES or type(exit_code) is not int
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
    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        raise PiSdkBridgeError("deadline_exceeded")
    argv = tuple(adapter_argv) if adapter_argv is not None else default_adapter_argv()
    process = InteractiveJsonlProcess(argv, cwd, build_child_environment(worker))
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
    try:
        hello_deadline = min(deadline_monotonic, time.monotonic() + 5.0)
        hello = None
        while hello is None:
            if cancellation.is_cancelled or process.cancel_reason is not None:
                raise PiSdkBridgeError("cancelled_before_start")
            if process.force_requested:
                raise PiSdkBridgeError("process_killed")
            if time.monotonic() >= hello_deadline:
                code = "deadline_exceeded" if time.monotonic() >= deadline_monotonic else "hello_timeout"
                raise PiSdkBridgeError(code)
            hello = process.next_frame(0.05)
        _validate_hello(hello)
        budget_ms = min(MAX_CHILD_BUDGET_MS, max(1, math.ceil((deadline_monotonic - time.monotonic()) * 1000)))
        process.write(
            {
                "v": PROTOCOL_VERSION,
                "type": "start",
                "run_id": dispatcher.context.identity.execution_id,
                "cwd": str(cwd),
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
            }
        )
        while terminal_outcome is None:
            now = time.monotonic()
            reason = cancellation.reason or process.cancel_reason
            if process.force_requested:
                raise PiSdkBridgeError("process_killed")
            if reason is not None and not cancel_sent:
                process.write({"v": PROTOCOL_VERSION, "type": "cancel", "reason": "task_cancelled"})
                cancel_sent = True
                cancel_deadline = now + _TERM_GRACE_SECONDS
            if now >= deadline_monotonic and not cancel_sent:
                timed_out = True
                process.write({"v": PROTOCOL_VERSION, "type": "cancel", "reason": "deadline_exceeded"})
                cancel_sent = True
                cancel_deadline = now + _TERM_GRACE_SECONDS
            frame = process.next_frame(0.05)
            if frame is None:
                if cancel_deadline is not None and now >= cancel_deadline:
                    raise PiSdkBridgeError("cancel_grace_exceeded")
                continue
            frame_type = frame.get("type")
            if frame_type == "tool_call":
                if not session_started:
                    raise PiSdkBridgeError("tool_call_before_session")
                request_id, pi_id, name, arguments = _tool_call_frame(frame)
                if request_id in seen_request_ids:
                    raise PiSdkBridgeError("duplicate_request_id")
                seen_request_ids.add(request_id)
                call = decode_tool_call(
                    dispatcher.context.identity.execution_id, name, pi_id, arguments
                )
                result = dispatcher.invoke(call)
                if result.name == "finish_step" and result.status == "success":
                    assert result.step is not None
                    outcome_fact_id = result.step.outcome_fact_id
                    domain_finished = True
                    try:
                        on_domain_finish(outcome_fact_id)
                    except Exception:
                        # The Server finish is authoritative; local lifecycle bookkeeping cannot undo it.
                        pass
                process.write(encode_tool_result(result, request_id))
            elif frame_type == "event":
                event, event_usage = _validate_event(frame)
                if event == "session_started":
                    if session_started:
                        raise PiSdkBridgeError("duplicate_session_started")
                    session_started = True
                if event == "agent_settled":
                    agent_settled = True
                    aborted = bool(frame["aborted"])
                if event_usage is not None:
                    usage = dict(event_usage)
            elif frame_type == "error":
                error = _exact(frame, {"v", "type", "code"}, "invalid_error")
                if error["v"] != PROTOCOL_VERSION or type(error["code"]) is not str or not _SAFE_CODE.fullmatch(error["code"]):
                    raise PiSdkBridgeError("invalid_error")
                protocol_error = PiSdkBridgeError(error["code"])
            elif frame_type == "terminal":
                terminal_outcome, _exit_code = _terminal(frame)
            else:
                raise PiSdkBridgeError("unknown_frame")
        if terminal_outcome == "domain_finished" and not domain_finished:
            raise PiSdkBridgeError("unconfirmed_domain_finish")
    except PiSdkBridgeError as exc:
        protocol_error = exc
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
