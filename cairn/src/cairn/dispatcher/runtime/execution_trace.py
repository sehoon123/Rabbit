from __future__ import annotations

from contextlib import contextmanager
import hashlib
import io
import json
import logging
import math
import os
from pathlib import Path
import re
import stat
import tempfile
import time
from typing import Any
import uuid

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.runtime.fs import (
    fsync_directory_if_supported,
    restrict_private_directory,
    restrict_private_file_descriptor,
)
from cairn.dispatcher.runtime.cli_output import OUTPUT_TRUNCATION_MARKER
from cairn.dispatcher.runtime.process import ProcessResult


LOG = logging.getLogger(__name__)
MAX_TRACE_BYTES = 256 * 1024
MAX_PHASES = 8
MAX_TOOL_CALLS = 64
MAX_TRACE_LINES = 4096
MAX_EVENT_LINE_CHARS = 64 * 1024
MAX_FIELD_BYTES = 1024
MAX_FIELD_PREVIEW_BYTES = 256
_REDACTED = "[REDACTED]"
_REDACTION_MASK = "\x00rabbit-redacted\x00"
_TRUSTED_PHASES = frozenset({
    "decide",
    "execute",
    "execute_conclude",
    "execute_conclude_format",
})
_SECRET_KEY_MARKERS = (
    "access_key",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
    "credential",
    "password",
    "private_key",
    "secret",
    "token",
)
_AUTH_SCHEME_RE = re.compile(
    r"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=:-]+"
)
_URL_CREDENTIAL_RE = re.compile(r"(?i)(https?://[^:/\s]+:)[^@/\s]+@")
_PHYSICAL_LINE_END_RE = re.compile(r"[\r\n]")


def _is_secret_key(key: str) -> bool:
    with_word_boundaries = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", key)
    normalized = re.sub(r"[^a-z0-9]+", "_", with_word_boundaries.lower()).strip("_")
    compact = normalized.replace("_", "")
    return any(
        marker in normalized or marker.replace("_", "") in compact
        for marker in _SECRET_KEY_MARKERS
    )


def _redact_private_keys(value: str) -> str:
    output: list[str] = []
    cursor = 0
    search = 0
    cached_line_end = -1
    begin = "-----BEGIN "
    while True:
        start = value.find(begin, search)
        if start < 0:
            output.append(value[cursor:])
            return "".join(output)
        if start >= cached_line_end:
            line_match = _PHYSICAL_LINE_END_RE.search(value, start + len(begin))
            cached_line_end = line_match.start() if line_match is not None else len(value)
        line_end = cached_line_end
        label_end = value.find("-----", start + len(begin), line_end)
        if label_end < 0:
            # Keep the malformed opener visible, but do not let it consume a
            # valid opener on a later physical line.
            search = start + len(begin)
            continue
        label = value[start + len(begin):label_end]
        if "PRIVATE KEY" not in label:
            search = start + len(begin)
            continue
        end_marker = f"-----END {label}-----"
        end = value.find(end_marker, label_end + 5)
        output.append(value[cursor:start])
        output.append(_REDACTION_MASK)
        if end < 0:
            return "".join(output)
        cursor = end + len(end_marker)
        search = cursor


def _split_physical_lines(value: str) -> list[tuple[str, str]]:
    """Split only CR/LF header lines while preserving their exact terminators."""
    lines: list[tuple[str, str]] = []
    start = 0
    index = 0
    while index < len(value):
        if value[index] not in "\r\n":
            index += 1
            continue
        ending = value[index]
        if ending == "\r" and index + 1 < len(value) and value[index + 1] == "\n":
            ending = "\r\n"
        lines.append((value[start:index], ending))
        index += len(ending)
        start = index
    lines.append((value[start:], ""))
    return lines


def _sensitive_header_value_start(line: str) -> int | None:
    """Find a sensitive header after wrappers such as ``> ``, quotes, or flags."""
    index = 0
    while index < len(line):
        if not (line[index].isalnum() or line[index] in "_-"):
            index += 1
            continue
        key_start = index
        while index < len(line) and (
            line[index].isalnum() or line[index] in "_-"
        ):
            index += 1
        key = line[key_start:index]
        delimiter = index
        if (
            key_start > 0
            and line[key_start - 1] in "\"'"
            and delimiter < len(line)
            and line[delimiter] == line[key_start - 1]
        ):
            delimiter += 1
        while delimiter < len(line) and line[delimiter] in " \t":
            delimiter += 1
        if (
            delimiter < len(line)
            and line[delimiter] == ":"
            and _is_secret_key(key)
        ):
            delimiter += 1
            while delimiter < len(line) and line[delimiter] in " \t":
                delimiter += 1
            return delimiter
    return None


def _folded_continuation_start(line: str) -> int | None:
    indentation = len(line) - len(line.lstrip(" \t"))
    if indentation:
        return indentation
    if line[:1] in {">", "<", "|", "*"}:
        index = 1
        while index < len(line) and line[index] in " \t":
            index += 1
        if index > 1:
            return index
    return None


def _redact_sensitive_headers(value: str) -> str:
    output: list[str] = []
    sensitive_continuation = False
    for line, ending in _split_physical_lines(value):
        continuation_start = (
            _folded_continuation_start(line) if sensitive_continuation else None
        )
        if continuation_start is not None:
            output.append(line[:continuation_start] + _REDACTION_MASK + ending)
            continue
        sensitive_continuation = False
        value_start = _sensitive_header_value_start(line)
        if value_start is not None:
            output.append(line[:value_start] + _REDACTION_MASK + ending)
            sensitive_continuation = True
        else:
            output.append(line + ending)
    return "".join(output)


_ASSIGNMENT_KEY_BOUNDARIES = frozenset("\r\n,;&|")
_UNQUOTED_VALUE_BOUNDARIES = frozenset(" \t\r\n,;}]")
_JSON_KEY_ESCAPE_RE = re.compile(r"\\u([0-9a-fA-F]{4})")


def _quote_contexts(value: str) -> list[str | None]:
    """Return the shell-like quote containing each character in one pass."""
    contexts: list[str | None] = [None] * len(value)
    quote: str | None = None
    index = 0
    while index < len(value):
        character = value[index]
        contexts[index] = quote
        if character in {"\\", "`"} and index + 1 < len(value):
            contexts[index + 1] = quote
            index += 2
            continue
        if character in "\"'":
            if quote is None:
                quote = character
            elif quote == character:
                quote = None
        index += 1
    return contexts


def _redact_quoted_json_members(value: str) -> str:
    """Redact from a complete sensitive JSON-style member key to field end."""
    index = 0
    while index < len(value):
        if value[index] != '"':
            index += 1
            continue
        previous = index - 1
        while previous >= 0 and value[previous] in " \t\r\n":
            previous -= 1
        if previous >= 0 and value[previous] not in "{,":
            index += 1
            continue
        key_start = index
        index += 1
        while index < len(value):
            if value[index] == "\\" and index + 1 < len(value):
                index += 2
                continue
            if value[index] == '"':
                break
            index += 1
        if index >= len(value):
            return value
        key_end = index + 1
        delimiter = key_end
        while delimiter < len(value) and value[delimiter] in " \t\r\n":
            delimiter += 1
        if delimiter >= len(value) or value[delimiter] != ":":
            # A failed candidate's closing quote can itself be a real object-key
            # opener after malformed diagnostic text. Reconsider that one byte;
            # the boundary check then advances or consumes a disjoint key token.
            index = key_end - 1
            continue
        try:
            key = json.loads(value[key_start:key_end])
        except (json.JSONDecodeError, RecursionError):
            index = key_end - 1
            continue
        if isinstance(key, str) and _is_secret_key(key):
            value_start = delimiter + 1
            while value_start < len(value) and value[value_start] in " \t\r\n":
                value_start += 1
            return value[:value_start] + _REDACTION_MASK
        # A harmless candidate can share its closing quote with a real member
        # opener after malformed prefix text, just like a failed candidate.
        index = key_end - 1
    return value


def _line_end(value: str, start: int) -> int:
    end = start
    while end < len(value) and value[end] not in "\r\n":
        end += 1
    return end


def _secret_value_end(
    value: str,
    start: int,
    *,
    enclosing_quote: str | None,
    key: str,
) -> int:
    if start >= len(value):
        return start
    normalized_key = re.sub(r"[^a-z0-9]", "", key.lower())
    if "authorization" in normalized_key or "cookie" in normalized_key:
        # These headers can contain quoted or malformed multiline credentials.
        # The diagnostic field is bounded, so fail closed through its end.
        return len(value)
    # Escaped quote wrappers are common in command diagnostics. Their shell
    # boundary is ambiguous after decoding, so fail closed at the physical line.
    if (
        enclosing_quote is None
        and start + 1 < len(value)
        and value[start] in {"\\", "`"}
        and value[start + 1] in "\"'"
    ):
        return _line_end(value, start)

    quote = enclosing_quote
    index = start
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character in {"\\", "`"} and index + 1 < len(value):
                index += 2
                continue
            if character == quote:
                quote = None
            index += 1
            continue
        if character in {"\\", "`"} and index + 1 < len(value):
            if value[index + 1] in "\"'":
                return _line_end(value, index)
            index += 2
            continue
        if character in "\"'":
            quote = character
            index += 1
            continue
        if character in _UNQUOTED_VALUE_BOUNDARIES:
            # A punctuation-leading opaque value is ambiguous after command/JSON
            # decoding. Fail closed for the rest of this physical line.
            if index == start and character in ",;]}":
                return _line_end(value, start)
            break
        index += 1
    return index


def _redact_secret_assignments(value: str) -> str:
    """Redact sensitive assignments with bounded lookbehind and linear scans."""
    quote_contexts = _quote_contexts(value)
    output: list[str] = []
    cursor = 0
    segment_start = 0
    index = 0
    while index < len(value):
        if (
            value[index] in _ASSIGNMENT_KEY_BOUNDARIES
            and quote_contexts[index] is None
        ):
            segment_start = index + 1
            index += 1
            continue
        if value[index] not in ":=":
            index += 1
            continue
        key = value[segment_start:index].strip()
        decoded_key = _JSON_KEY_ESCAPE_RE.sub(
            lambda match: chr(int(match.group(1), 16)),
            key,
        )
        if not _is_secret_key(decoded_key):
            segment_start = index + 1
            index += 1
            continue
        value_start = index + 1
        while value_start < len(value) and value[value_start] in " \t":
            value_start += 1
        value_end = _secret_value_end(
            value,
            value_start,
            enclosing_quote=quote_contexts[index],
            key=decoded_key,
        )
        output.append(value[cursor:value_start])
        output.append(_REDACTION_MASK)
        cursor = value_end
        index = max(value_end, value_start, index + 1)
        segment_start = index
    output.append(value[cursor:])
    return "".join(output)


def _credential_run_is_secret(run: str) -> bool:
    for prefix in ("ghp_", "gho_", "ghu_", "ghs_", "ghr_"):
        position = run.find(prefix)
        if position >= 0 and len(run) - position - len(prefix) >= 20:
            return True
    position = run.find("github_pat_")
    if position >= 0 and len(run) - position - len("github_pat_") >= 20:
        return True
    position = run.find("sk-")
    if position >= 0 and len(run) - position - 3 >= 16:
        return True
    position = run.find("AKIA")
    while position >= 0:
        candidate = run[position:position + 20]
        if len(candidate) == 20 and all(
            character.isdigit() or "A" <= character <= "Z"
            for character in candidate[4:]
        ):
            return True
        position = run.find("AKIA", position + 4)
    segments = run.split(".")
    for index in range(len(segments) - 2):
        start = segments[index].find("eyJ")
        if (
            start >= 0
            and len(segments[index]) - start >= 11
            and len(segments[index + 1]) >= 8
            and len(segments[index + 2]) >= 8
        ):
            return True
    return False


def _redact_common_credentials(value: str) -> str:
    output: list[str] = []
    index = 0
    while index < len(value):
        if not (value[index].isalnum() or value[index] in "_.-"):
            output.append(value[index])
            index += 1
            continue
        start = index
        while index < len(value) and (
            value[index].isalnum() or value[index] in "_.-"
        ):
            index += 1
        run = value[start:index]
        output.append(_REDACTION_MASK if _credential_run_is_secret(run) else run)
    return "".join(output)


def _redact_semantic_credentials(value: str) -> str:
    """Apply every structural redactor in a stable, bounded order."""
    value = _redact_private_keys(value)
    value = _redact_quoted_json_members(value)
    # Assignment scanning must precede the line-oriented header pass so an
    # opening quote can still own a credential value on following lines.
    value = _redact_secret_assignments(value)
    value = _redact_sensitive_headers(value)
    value = _AUTH_SCHEME_RE.sub(
        lambda match: match.group(1) + " " + _REDACTION_MASK,
        value,
    )
    value = _redact_secret_assignments(value)
    value = _URL_CREDENTIAL_RE.sub(r"\1" + _REDACTION_MASK + "@", value)
    value = _redact_common_credentials(value)
    return _redact_secret_assignments(value)


def _secret_safe_placeholder(secrets: tuple[str, ...]) -> str:
    for candidate in (_REDACTED, "[FILTERED]", "<hidden>", "_"):
        if all(secret not in candidate for secret in secrets):
            return candidate
    for start, end in ((0xE000, 0xF8FF), (0xF0000, 0xFFFFD)):
        for codepoint in range(start, end + 1):
            candidate = chr(codepoint)
            if all(secret not in candidate for secret in secrets):
                return candidate
    raise ValueError("worker credentials leave no safe trace placeholder")


def _finite_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("non-finite number")
    return parsed


def _reject_duplicate_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, member in pairs:
        if key in value:
            raise ValueError("duplicate JSON member")
        value[key] = member
    return value


class TraceRecorder:
    """Build one bounded, diagnostic-only Pi tool trace for an execution."""

    def __init__(self, worker: WorkerConfig):
        self._enabled = worker.type == "pi" and worker.pi_execute_backend == "cli"
        self._worker_name = worker.name
        self._secrets: tuple[str, ...] = ()
        self._redaction_placeholder = _secret_safe_placeholder(())
        self._phases: list[dict[str, Any]] = []
        self._tool_count = 0
        self._phases_truncated = False
        self._field_truncated = False
        if not self._enabled:
            return
        env = getattr(worker, "env", None)
        if type(env) is not dict:
            return
        known_secrets = {
            value
            for key, value in env.items()
            if isinstance(key, str)
            and _is_secret_key(key)
            and isinstance(value, str)
            and value
        }
        known_secrets.update(
            value
            for key, value in os.environ.items()
            if _is_secret_key(key) and isinstance(value, str) and len(value) >= 8
        )
        self._secrets = tuple(sorted(known_secrets, key=len, reverse=True))
        self._redaction_placeholder = _secret_safe_placeholder(self._secrets)

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def has_phases(self) -> bool:
        return bool(self._phases)

    @property
    def phase_count(self) -> int:
        return len(self._phases)

    @property
    def worker_name(self) -> str:
        return self._worker_name

    def restore_bytes(
        self,
        content: bytes,
        *,
        execution_id: str,
        execution_kind: str,
    ) -> None:
        """Restore only a prior bounded recorder payload; never recovery authority."""
        if not self._enabled or not content or len(content) > MAX_TRACE_BYTES:
            raise ValueError("invalid execution trace spool")
        previous = (
            self._phases,
            self._tool_count,
            self._phases_truncated,
            self._field_truncated,
        )
        try:
            value = json.loads(
                content,
                object_pairs_hook=_reject_duplicate_members,
                parse_float=_finite_float,
                parse_constant=lambda _value: (_ for _ in ()).throw(
                    ValueError("non-finite number")
                ),
            )
            canonical = json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            required = {
                "version", "diagnostic_only", "execution_id", "execution_kind",
                "redaction", "complete", "phases", "summary",
            }
            if (
                canonical != content
                or type(value) is not dict
                or set(value) != required
                or type(value["version"]) is not int
                or value["version"] != 1
                or value["diagnostic_only"] is not True
                or value["redaction"] != "credentials_removed"
                or value["execution_id"] != execution_id
                or value["execution_kind"] != execution_kind
                or type(value["complete"]) is not bool
                or type(value["phases"]) is not list
                or not 0 < len(value["phases"]) <= MAX_PHASES
                or type(value["summary"]) is not dict
            ):
                raise ValueError("invalid execution trace spool")
            summary = value["summary"]
            if (
                set(summary) != {
                    "parse_errors", "phase_count", "tool_count", "truncated",
                }
                or any(
                    type(summary.get(key)) is not int or summary[key] < 0
                    for key in ("parse_errors", "phase_count", "tool_count")
                )
                or type(summary.get("truncated")) is not bool
                or summary["phase_count"] != len(value["phases"])
                or summary["tool_count"] > MAX_TOOL_CALLS
            ):
                raise ValueError("invalid execution trace spool")

            allowed_phases = {
                "decide": {"decide"},
                "execute": {
                    "execute", "execute_conclude", "execute_conclude_format",
                },
            }.get(execution_kind)
            if allowed_phases is None:
                raise ValueError("invalid execution trace spool")
            phase_members = {
                "phase", "returncode", "timed_out", "cancelled", "cancel_reason",
                "stream_truncated", "event_lines", "parse_errors", "tools",
            }
            tool_members = {
                "call_id", "name", "arguments", "result", "status",
                "is_error", "duration_ms",
            }
            phases: list[dict[str, Any]] = []
            tool_count = 0
            parse_errors = 0
            truncated = False
            for raw_phase in value["phases"]:
                if (
                    type(raw_phase) is not dict
                    or set(raw_phase) != phase_members
                    or type(raw_phase["phase"]) is not str
                    or raw_phase["phase"] not in allowed_phases
                    or (
                        raw_phase["returncode"] is not None
                        and type(raw_phase["returncode"]) is not int
                    )
                    or type(raw_phase["timed_out"]) is not bool
                    or type(raw_phase["cancelled"]) is not bool
                    or (
                        raw_phase["cancel_reason"] is not None
                        and (
                            type(raw_phase["cancel_reason"]) is not str
                            or len(raw_phase["cancel_reason"].encode("utf-8")) > 128
                        )
                    )
                    or type(raw_phase["stream_truncated"]) is not bool
                    or type(raw_phase["event_lines"]) is not int
                    or not 0 <= raw_phase["event_lines"] <= MAX_TRACE_LINES
                    or type(raw_phase["parse_errors"]) is not int
                    or not 0 <= raw_phase["parse_errors"] <= raw_phase["event_lines"]
                    or type(raw_phase["tools"]) is not list
                    or len(raw_phase["tools"]) > raw_phase["event_lines"]
                    or len(raw_phase["tools"]) > MAX_TOOL_CALLS - tool_count
                ):
                    raise ValueError("invalid execution trace spool")
                tools: list[dict[str, Any]] = []
                for raw_tool in raw_phase["tools"]:
                    if (
                        type(raw_tool) is not dict
                        or set(raw_tool) != tool_members
                        or type(raw_tool["call_id"]) is not str
                        or not raw_tool["call_id"]
                        or len(raw_tool["call_id"].encode("utf-8")) > 256
                        or type(raw_tool["name"]) is not str
                        or not raw_tool["name"]
                        or len(raw_tool["name"].encode("utf-8")) > 256
                        or type(raw_tool["status"]) is not str
                        or raw_tool["status"] not in {"completed", "interrupted"}
                        or (
                            raw_tool["is_error"] is not None
                            and type(raw_tool["is_error"]) is not bool
                        )
                        or (
                            raw_tool["duration_ms"] is not None
                            and (
                                type(raw_tool["duration_ms"]) is not int
                                or raw_tool["duration_ms"] < 0
                            )
                        )
                    ):
                        raise ValueError("invalid execution trace spool")
                    restored_fields: dict[str, Any] = {}
                    for field_name in ("arguments", "result"):
                        restored_fields[field_name] = self._redact_restored_value(
                            raw_tool[field_name],
                        )
                        encoded = json.dumps(
                            restored_fields[field_name],
                            ensure_ascii=False,
                            sort_keys=True,
                            separators=(",", ":"),
                            allow_nan=False,
                        ).encode("utf-8")
                        if len(encoded) > MAX_FIELD_BYTES:
                            raise ValueError("invalid execution trace spool")
                    tools.append({
                        "call_id": self._redact_text(raw_tool["call_id"]),
                        "name": self._redact_text(raw_tool["name"]),
                        # Preserve recorder-generated truncation sentinels exactly;
                        # only strings and secret-key members are redacted again.
                        **restored_fields,
                        "status": raw_tool["status"],
                        "is_error": raw_tool["is_error"],
                        "duration_ms": raw_tool["duration_ms"],
                    })
                stream_truncated = raw_phase["stream_truncated"]
                phase = {
                    "phase": raw_phase["phase"],
                    "returncode": raw_phase["returncode"],
                    "timed_out": raw_phase["timed_out"],
                    "cancelled": raw_phase["cancelled"],
                    "cancel_reason": (
                        self._redact_text(raw_phase["cancel_reason"])
                        if raw_phase["cancel_reason"] is not None
                        else None
                    ),
                    "stream_truncated": stream_truncated,
                    "event_lines": raw_phase["event_lines"],
                    "parse_errors": raw_phase["parse_errors"],
                    "tools": tools,
                }
                phases.append(phase)
                tool_count += len(tools)
                parse_errors += phase["parse_errors"]
                truncated = truncated or stream_truncated
            if (
                tool_count != summary["tool_count"]
                or parse_errors != summary["parse_errors"]
                or summary["truncated"] != truncated
                or value["complete"] != (not truncated and parse_errors == 0)
            ):
                raise ValueError("invalid execution trace spool")
            self._phases = phases
            self._tool_count = tool_count
            self._phases_truncated = summary["truncated"]
            self._field_truncated = False
            restored = self.to_bytes(
                execution_id=execution_id,
                execution_kind=execution_kind,
            )
            # A valid, already-redacted spool must replay byte-for-byte. A changed
            # payload is either tampered or from an obsolete non-idempotent format.
            if restored != content:
                raise ValueError("invalid execution trace spool")
        except Exception:
            (
                self._phases,
                self._tool_count,
                self._phases_truncated,
                self._field_truncated,
            ) = previous
            raise

    def record(self, phase: str, result: ProcessResult) -> None:
        if not self._enabled:
            return
        if phase not in _TRUSTED_PHASES:
            raise ValueError("invalid execution trace phase")
        if len(self._phases) >= MAX_PHASES:
            self._phases_truncated = True
            self._phases[-1]["stream_truncated"] = True
            return
        self._field_truncated = False
        stdout = result.stdout if isinstance(result.stdout, str) else str(result.stdout)
        prior_tool_count = self._tool_count
        try:
            tools, parse_errors, calls_truncated, event_lines = self._parse_tools(stdout)
        except Exception:
            self._tool_count = prior_tool_count
            raise
        cancel_reason = self._bounded_text(result.cancel_reason, 128)
        bounded_phase = phase
        stream_truncated = (
            calls_truncated
            or result.stdout_truncated
            or OUTPUT_TRUNCATION_MARKER in stdout
            or self._field_truncated
            or not result.pipes_drained
        )
        self._phases.append(
            {
                "phase": bounded_phase,
                "returncode": result.returncode,
                "timed_out": bool(result.timed_out),
                "cancelled": bool(result.cancelled),
                "cancel_reason": cancel_reason,
                "stream_truncated": stream_truncated,
                "event_lines": event_lines,
                "parse_errors": parse_errors,
                "tools": tools,
            }
        )

    def record_terminal(self, phase: str, reason: str | None) -> None:
        if not self._enabled:
            return
        if phase not in _TRUSTED_PHASES:
            raise ValueError("invalid execution trace phase")
        if self._phases or len(self._phases) >= MAX_PHASES:
            return
        self._field_truncated = False
        bounded_phase = phase
        cancel_reason = self._bounded_text(reason, 128)
        self._phases.append(
            {
                "phase": bounded_phase,
                "returncode": None,
                "timed_out": False,
                "cancelled": reason == "cancelled",
                "cancel_reason": cancel_reason,
                "stream_truncated": self._field_truncated,
                "event_lines": 0,
                "parse_errors": 0,
                "tools": [],
            }
        )

    def to_bytes(self, *, execution_id: str, execution_kind: str) -> bytes:
        if not self._enabled:
            raise ValueError("trace recorder is disabled")
        if not self._phases:
            self.record_terminal(execution_kind, "no_process_result")
        parse_errors = sum(phase["parse_errors"] for phase in self._phases)
        truncated = self._phases_truncated or any(
            phase["stream_truncated"] for phase in self._phases
        )
        value = {
            "version": 1,
            "diagnostic_only": True,
            "execution_id": execution_id,
            "execution_kind": execution_kind,
            "redaction": "credentials_removed",
            "complete": not truncated and parse_errors == 0,
            "phases": self._phases,
            "summary": {
                "parse_errors": parse_errors,
                "phase_count": len(self._phases),
                "tool_count": self._tool_count,
                "truncated": truncated,
            },
        }
        while True:
            content = json.dumps(
                value,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            if len(content) <= MAX_TRACE_BYTES:
                return content
            # This is a final serialized-byte budget, independent of every field
            # budget. Prefer a partial diagnostic over dropping the whole trace.
            phase = next(
                (candidate for candidate in reversed(self._phases) if candidate["tools"]),
                None,
            )
            if phase is None:
                raise ValueError("execution trace envelope exceeded its byte limit")
            phase["tools"].pop()
            phase["stream_truncated"] = True
            self._tool_count -= 1
            value["complete"] = False
            value["summary"]["tool_count"] = self._tool_count
            value["summary"]["truncated"] = True

    def _parse_tools(self, stdout: str) -> tuple[list[dict[str, Any]], int, bool, int]:
        tools: list[dict[str, Any]] = []
        pending: dict[str, dict[str, Any]] = {}
        parse_errors = 0
        truncated = False
        event_lines = 0
        for line_number, line in enumerate(io.StringIO(stdout, newline=None)):
            if line_number >= MAX_TRACE_LINES:
                truncated = True
                break
            event_lines += 1
            line = line.strip()
            if not line or line == OUTPUT_TRUNCATION_MARKER:
                continue
            if len(line.encode("utf-8", errors="replace")) > MAX_EVENT_LINE_CHARS:
                truncated = True
                continue
            try:
                event = json.loads(
                    line,
                    object_pairs_hook=_reject_duplicate_members,
                    parse_float=_finite_float,
                    parse_constant=lambda _value: (_ for _ in ()).throw(
                        ValueError("non-finite number")
                    ),
                )
            except (RecursionError, ValueError):
                parse_errors += 1
                continue
            if type(event) is not dict:
                continue
            event_type = event.get("type")
            if event_type == "tool_execution_start":
                call_id = event.get("toolCallId")
                name = event.get("toolName")
                if type(call_id) is not str or not call_id or type(name) is not str or not name:
                    parse_errors += 1
                    continue
                if call_id in pending:
                    parse_errors += 1
                    continue
                if self._tool_count >= MAX_TOOL_CALLS:
                    truncated = True
                    continue
                tool = {
                    "call_id": (
                        self._bounded_text(call_id, 256)
                        or self._redaction_placeholder
                    ),
                    "name": (
                        self._bounded_text(name, 256)
                        or self._redaction_placeholder
                    ),
                    "arguments": self._bounded_value(event.get("args")),
                    "result": None,
                    "status": "interrupted",
                    "is_error": None,
                    "duration_ms": None,
                }
                tools.append(tool)
                pending[call_id] = tool
                self._tool_count += 1
            elif event_type == "tool_execution_end":
                call_id = event.get("toolCallId")
                if type(call_id) is not str or not call_id:
                    parse_errors += 1
                    continue
                tool = pending.pop(call_id, None)
                if tool is None:
                    name = event.get("toolName")
                    if type(name) is not str or not name:
                        parse_errors += 1
                        continue
                    if self._tool_count >= MAX_TOOL_CALLS:
                        truncated = True
                        continue
                    tool = {
                        "call_id": (
                            self._bounded_text(call_id, 256)
                            or self._redaction_placeholder
                        ),
                        "name": (
                            self._bounded_text(name, 256)
                            or self._redaction_placeholder
                        ),
                        "arguments": None,
                        "result": None,
                        "status": "interrupted",
                        "is_error": None,
                        "duration_ms": None,
                    }
                    tools.append(tool)
                    self._tool_count += 1
                is_error = event.get("isError")
                duration = event.get("durationMs")
                tool.update(
                    {
                        "result": self._bounded_value(event.get("result")),
                        "status": "completed",
                        "is_error": is_error if type(is_error) is bool else None,
                        "duration_ms": (
                            duration
                            if type(duration) is int and duration >= 0
                            else None
                        ),
                    }
                )
        return tools, parse_errors, truncated, event_lines

    def _redact_text(self, value: str) -> str:
        # If a diagnostic field contains a configured credential, replacing the
        # entire bounded field avoids token-boundary changes and marker collisions.
        if any(secret in value for secret in self._secrets):
            return self._redaction_placeholder
        # Normalize invalid Unicode into a persistable diagnostic representation.
        # An escaped lone surrogate in one tool event must not discard other phases.
        safe_value = value.encode("utf-8", errors="replace").decode("utf-8")
        redacted = safe_value.replace(_REDACTION_MASK, _REDACTED)
        redacted = redacted.replace(_REDACTED, _REDACTION_MASK)
        # Two fixed structural passes close boundaries produced by an earlier
        # structural replacement while keeping work linear in the bounded field.
        redacted = _redact_semantic_credentials(redacted)
        redacted = _redact_semantic_credentials(redacted)
        rendered = redacted.replace(_REDACTION_MASK, _REDACTED)
        if any(secret in rendered for secret in self._secrets):
            return self._redaction_placeholder
        return rendered

    def _bounded_text(self, value: Any, limit: int) -> str | None:
        if value is None:
            return None
        text = self._redact_text(str(value))
        encoded = text.encode("utf-8")
        if len(encoded) <= limit:
            return text
        self._field_truncated = True
        marker = self._redaction_placeholder
        prefix = encoded[: max(0, limit - len(marker.encode("utf-8")))]
        prefix_text = prefix.decode("utf-8", errors="ignore")
        cut = len(prefix_text)
        for protected_marker in {_REDACTED, self._redaction_placeholder}:
            marker_start = text.rfind(
                protected_marker,
                0,
                cut + len(protected_marker),
            )
            if marker_start >= 0 and marker_start < cut < marker_start + len(
                protected_marker
            ):
                prefix_text = text[:marker_start]
                cut = marker_start
        candidate = prefix_text + marker
        # Cutting a redacted assignment can leave its key without a stable value.
        # Fall back to a complete fixed-point marker in that case.
        if self._redact_text(candidate) != candidate:
            return self._redaction_placeholder
        return candidate

    def _redact_number(self, value: int | float) -> int | float | str:
        try:
            canonical = json.dumps(
                value,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            )
        except (TypeError, ValueError):
            return self._redaction_placeholder
        if any(secret in canonical for secret in self._secrets):
            return self._redaction_placeholder
        return value

    def _redact_restored_value(self, value: Any, *, depth: int = 0) -> Any:
        """Re-redact a validated spool field without reapplying capture limits."""
        if depth > 10:
            raise ValueError("invalid execution trace spool depth")
        if value is None or type(value) is bool:
            return value
        if type(value) in {int, float}:
            return self._redact_number(value)
        if type(value) is str:
            return self._redact_text(value)
        if type(value) is list:
            if len(value) > 65:
                raise ValueError("invalid execution trace spool list")
            return [
                self._redact_restored_value(item, depth=depth + 1)
                for item in value
            ]
        if type(value) is dict:
            if len(value) > 65:
                raise ValueError("invalid execution trace spool object")
            result: dict[str, Any] = {}
            for key, member in value.items():
                if type(key) is not str or not key or len(key.encode("utf-8")) > 256:
                    raise ValueError("invalid execution trace spool member")
                text_key = self._redact_text(key)
                if text_key in result:
                    raise ValueError("invalid execution trace spool member collision")
                result[text_key] = (
                    self._redaction_placeholder
                    if _is_secret_key(key)
                    else self._redact_restored_value(member, depth=depth + 1)
                )
            return result
        raise ValueError("invalid execution trace spool value")

    def _redact_value(self, value: Any, *, depth: int = 0) -> Any:
        if depth > 8:
            self._field_truncated = True
            return self._redaction_placeholder
        if value is None or type(value) is bool:
            return value
        if type(value) in {int, float}:
            return self._redact_number(value)
        if type(value) is str:
            return self._redact_text(value)
        if type(value) is list:
            result = [self._redact_value(item, depth=depth + 1) for item in value[:64]]
            if len(value) > 64:
                self._field_truncated = True
                result.append(self._redaction_placeholder)
            return result
        if type(value) is dict:
            result: dict[str, Any] = {}
            for index, (key, member) in enumerate(value.items()):
                if index >= 64:
                    self._field_truncated = True
                    return self._redaction_placeholder
                text_key = (
                    self._bounded_text(key, 256)
                    or self._redaction_placeholder
                )
                if text_key in result:
                    return self._redaction_placeholder
                result[text_key] = (
                    self._redaction_placeholder
                    if _is_secret_key(str(key))
                    else self._redact_value(member, depth=depth + 1)
                )
            return result
        return self._redact_text(str(value))

    def _bounded_value(self, value: Any) -> Any:
        redacted = self._redact_value(value)
        encoded = json.dumps(
            redacted,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(encoded) <= MAX_FIELD_BYTES:
            return redacted
        self._field_truncated = True
        serialized = encoded.decode("utf-8")
        # The summary carries truncation state; keep the bounded field itself free
        # of unchecked structural fallback labels.
        return (
            self._bounded_text(serialized, MAX_FIELD_PREVIEW_BYTES)
            or self._redaction_placeholder
        )


def _open_private_regular_file(path: Path) -> tuple[int, os.stat_result]:
    """Open one no-link file and bind the descriptor to the current path entry."""
    if path.is_symlink():
        raise ValueError("execution trace spool must not be a symbolic link")
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    flags |= getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NONBLOCK", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    descriptor = os.open(path, flags)
    try:
        metadata = os.fstat(descriptor)
        path_metadata = os.stat(path, follow_symlinks=False)
        if (
            not stat.S_ISREG(metadata.st_mode)
            or metadata.st_nlink != 1
            or not stat.S_ISREG(path_metadata.st_mode)
            or path_metadata.st_nlink != 1
            or not os.path.samestat(metadata, path_metadata)
        ):
            raise ValueError("execution trace spool is not a private regular file")
        return descriptor, metadata
    except Exception:
        os.close(descriptor)
        raise


def _read_bounded_regular_file(path: Path, limit: int) -> bytes:
    """Read one private regular file without following links or blocking on FIFOs."""
    descriptor, metadata = _open_private_regular_file(path)
    try:
        if metadata.st_size > limit:
            raise ValueError("execution trace spool is not a bounded private file")
        chunks: list[bytes] = []
        remaining = limit + 1
        while remaining:
            chunk = os.read(descriptor, min(64 * 1024, remaining))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
        content = b"".join(chunks)
        if len(content) > limit or os.fstat(descriptor).st_size > limit:
            raise ValueError("execution trace spool exceeds its byte limit")
        return content
    finally:
        os.close(descriptor)


MAX_SPOOL_HEADER_BYTES = 4096
MAX_SPOOL_BYTES = MAX_TRACE_BYTES + MAX_SPOOL_HEADER_BYTES + 1
MAX_SPOOL_DIRECTORY_ENTRIES = 1024
MAX_UNSEALED_SPOOL_RECORDS = 768
MAX_SPOOL_AUXILIARY_ENTRIES = 4
MAX_SPOOL_READ_ATTEMPTS = 64
SPOOL_LOCK_RETRY_ATTEMPTS = 200
SPOOL_LOCK_RETRY_SECONDS = 0.01
_PROJECT_PATH_SEGMENT_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._~-]{0,255}")


@contextmanager
def _spool_publication_lock(root: Path, *, attempts: int = 1):
    lock_path = root.parent / f".{root.name}.publication.lock"
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    descriptor = os.open(lock_path, flags, 0o600)
    locked = False
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
            raise OSError("execution trace publication lock is not a private file")
        restrict_private_file_descriptor(descriptor)
        for attempt in range(max(1, attempts)):
            os.lseek(descriptor, 0, os.SEEK_SET)
            try:
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except OSError:
                if attempt + 1 >= max(1, attempts):
                    raise
                time.sleep(SPOOL_LOCK_RETRY_SECONDS)
        yield
    finally:
        try:
            if locked:
                os.lseek(descriptor, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)


def _remove_abandoned_spool_temporaries(root: Path) -> None:
    with os.scandir(root) as entries:
        for visited, entry in enumerate(entries, start=1):
            if visited > MAX_SPOOL_DIRECTORY_ENTRIES + MAX_SPOOL_AUXILIARY_ENTRIES:
                raise OSError("execution trace spool capacity cannot be established")
            if entry.name.startswith(".trace-"):
                try:
                    Path(entry.path).unlink(missing_ok=True)
                except OSError:
                    LOG.warning(
                        "execution trace abandoned temporary cleanup failed path=%s",
                        entry.path,
                    )


def _trace_spool_prefix(execution_id: str, execution_kind: str) -> str:
    return hashlib.sha256(
        json.dumps([execution_kind, execution_id], separators=(",", ":")).encode()
    ).hexdigest()


def _trace_spool_path(
    root: Path,
    execution_id: str,
    execution_kind: str,
) -> Path:
    return root / (
        f"{execution_kind}-{_trace_spool_prefix(execution_id, execution_kind)}.trace"
    )


def _decode_trace_spool_record(
    path: Path,
    *,
    execution_id: str | None = None,
    execution_kind: str | None = None,
) -> tuple[dict[str, Any], bytes]:
    record = _read_bounded_regular_file(path, MAX_SPOOL_BYTES)
    separator = record.find(b"\n")
    if separator <= 0 or separator > MAX_SPOOL_HEADER_BYTES:
        raise ValueError("invalid execution trace spool header")
    header_bytes = record[:separator]
    content = record[separator + 1:]
    header = json.loads(
        header_bytes,
        object_pairs_hook=_reject_duplicate_members,
        parse_constant=lambda _value: (_ for _ in ()).throw(
            ValueError("non-finite number")
        ),
    )
    canonical = json.dumps(
        header,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    required = {
        "version", "project_id", "execution_id", "execution_kind",
        "worker_name", "content_sha256", "sweep_ready",
    }
    record_execution_id = (
        header.get("execution_id") if type(header) is dict else None
    )
    record_kind = header.get("execution_kind") if type(header) is dict else None
    project_id = header.get("project_id") if type(header) is dict else None
    content_generation = (
        header.get("content_sha256") if type(header) is dict else None
    )
    record_generation = hashlib.sha256(record).hexdigest()
    if (
        canonical != header_bytes
        or type(header) is not dict
        or set(header) != required
        or type(header["version"]) is not int
        or header["version"] != 1
        or (
            project_id is not None
            and (
                type(project_id) is not str
                or _PROJECT_PATH_SEGMENT_RE.fullmatch(project_id) is None
            )
        )
        or type(record_execution_id) is not str
        or str(uuid.UUID(record_execution_id)) != record_execution_id
        or record_kind not in {"decide", "execute"}
        or (execution_id is not None and record_execution_id != execution_id)
        or (execution_kind is not None and record_kind != execution_kind)
        or type(header["sweep_ready"]) is not bool
        or type(header["worker_name"]) is not str
        or not header["worker_name"]
        or len(header["worker_name"].encode("utf-8")) > 256
        or type(content_generation) is not str
        or re.fullmatch(r"[0-9a-f]{64}", content_generation) is None
        or hashlib.sha256(content).hexdigest() != content_generation
        or not content
        or len(content) > MAX_TRACE_BYTES
        or path != _trace_spool_path(
            path.parent, record_execution_id, record_kind,
        )
    ):
        raise ValueError("invalid execution trace spool record")
    return {**header, "record_generation": record_generation}, content


def pending_trace_spool_metadata(
    root: Path,
    *,
    execution_kind: str,
    limit: int = 16,
    cursor: str | None = None,
) -> list[dict[str, Any]]:
    """Read bounded current diagnostic records; never consult authority state."""
    if limit <= 0:
        return []
    try:
        with _spool_publication_lock(root):
            _remove_abandoned_spool_temporaries(root)
            paths: list[Path] = []
            with os.scandir(root) as entries:
                for visited, entry in enumerate(entries, start=1):
                    if visited > (
                        MAX_SPOOL_DIRECTORY_ENTRIES + MAX_SPOOL_AUXILIARY_ENTRIES
                    ):
                        return []
                    if (
                        entry.name.startswith(f"{execution_kind}-")
                        and entry.name.endswith(".trace")
                    ):
                        paths.append(Path(entry.path))
            paths.sort(key=lambda item: item.name)
            if cursor is not None:
                paths = (
                    [path for path in paths if path.name > cursor]
                    + [path for path in paths if path.name <= cursor]
                )
            records: list[dict[str, Any]] = []
            for inspected, path in enumerate(paths, start=1):
                if inspected > MAX_SPOOL_READ_ATTEMPTS:
                    break
                try:
                    header, _content = _decode_trace_spool_record(path)
                    if header["execution_kind"] != execution_kind:
                        continue
                    records.append({**header, "spool_cursor": path.name})
                    if len(records) >= limit:
                        break
                except FileNotFoundError:
                    continue
                except OSError:
                    LOG.warning(
                        "execution trace spool read is temporarily unavailable path=%s",
                        path,
                        exc_info=True,
                    )
                    records.append({
                        "execution_kind": execution_kind,
                        "read_unavailable": True,
                        "spool_cursor": path.name,
                    })
                    if len(records) >= limit:
                        break
                except (ValueError, TypeError, UnicodeError, RecursionError):
                    LOG.exception("execution trace spool record is invalid path=%s", path)
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        LOG.warning(
                            "execution trace spool quarantine failed path=%s", path,
                        )
                        records.append({
                            "execution_kind": execution_kind,
                            "quarantine_failed": True,
                            "spool_cursor": path.name,
                        })
                        if len(records) >= limit:
                            break
            return records
    except OSError:
        return []


_TRACE_SPOOL_UNBOUND = object()
_TRACE_SPOOL_ABSENT = object()
_TRACE_SPOOL_INVALID = object()


class TraceSpoolUnavailableError(OSError):
    """The configured diagnostic spool could not establish coordination."""


class _UnavailableTraceSpool:
    pass


TRACE_SPOOL_UNAVAILABLE = _UnavailableTraceSpool()


def trace_spool_is_unavailable(value: Any) -> bool:
    return value is TRACE_SPOOL_UNAVAILABLE


def _spool_record_readiness(path: Path) -> tuple[bool, int]:
    """Verify one bounded record before capacity classification or retirement."""
    descriptor, metadata = _open_private_regular_file(path)
    try:
        if metadata.st_size > MAX_SPOOL_BYTES:
            raise ValueError("invalid execution trace spool retention entry")
        prefix = bytearray()
        while b"\n" not in prefix and len(prefix) <= MAX_SPOOL_HEADER_BYTES:
            chunk = os.read(
                descriptor,
                MAX_SPOOL_HEADER_BYTES + 1 - len(prefix),
            )
            if not chunk:
                break
            prefix.extend(chunk)
        separator = prefix.find(b"\n")
        if separator <= 0 or separator > MAX_SPOOL_HEADER_BYTES:
            raise ValueError("invalid execution trace spool retention header")
        header_bytes = bytes(prefix[:separator])
        header = json.loads(
            header_bytes,
            object_pairs_hook=_reject_duplicate_members,
            parse_constant=lambda _value: (_ for _ in ()).throw(
                ValueError("non-finite number")
            ),
        )
        canonical = json.dumps(
            header,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        required = {
            "version", "project_id", "execution_id", "execution_kind",
            "worker_name", "content_sha256", "sweep_ready",
        }
        project_id = header.get("project_id") if type(header) is dict else None
        execution_id = (
            header.get("execution_id") if type(header) is dict else None
        )
        execution_kind = (
            header.get("execution_kind") if type(header) is dict else None
        )
        content_sha256 = (
            header.get("content_sha256") if type(header) is dict else None
        )
        worker_name = header.get("worker_name") if type(header) is dict else None
        content_size = metadata.st_size - separator - 1
        if (
            type(header) is not dict
            or canonical != header_bytes
            or set(header) != required
            or type(header["version"]) is not int
            or header["version"] != 1
            or type(header["sweep_ready"]) is not bool
            or (
                project_id is not None
                and (
                    type(project_id) is not str
                    or _PROJECT_PATH_SEGMENT_RE.fullmatch(project_id) is None
                )
            )
            or type(execution_id) is not str
            or str(uuid.UUID(execution_id)) != execution_id
            or execution_kind not in {"decide", "execute"}
            or type(worker_name) is not str
            or not worker_name
            or len(worker_name.encode("utf-8")) > 256
            or type(content_sha256) is not str
            or re.fullmatch(r"[0-9a-f]{64}", content_sha256) is None
            or content_size <= 0
            or content_size > MAX_TRACE_BYTES
            or path != _trace_spool_path(
                path.parent, execution_id, execution_kind,
            )
        ):
            raise ValueError("invalid execution trace spool retention header")

        content_hash = hashlib.sha256()
        initial_content = bytes(prefix[separator + 1:])
        content_hash.update(initial_content)
        bytes_read = len(prefix)
        while True:
            chunk = os.read(descriptor, 64 * 1024)
            if not chunk:
                break
            bytes_read += len(chunk)
            if bytes_read > metadata.st_size:
                raise ValueError("execution trace spool changed during retention scan")
            content_hash.update(chunk)
        if (
            bytes_read != metadata.st_size
            or os.fstat(descriptor).st_size != metadata.st_size
            or content_hash.hexdigest() != content_sha256
        ):
            raise ValueError("invalid execution trace spool retention content")
        return header["sweep_ready"], metadata.st_mtime_ns
    finally:
        os.close(descriptor)


class TraceSpool:
    """Private bounded atomic current-state persistence for diagnostics."""

    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(root)
        self._expected_generations: dict[Path, object | str] = {}
        self._restored_readiness: dict[Path, bool] = {}

    def _path(self, execution_id: str, execution_kind: str) -> Path:
        return _trace_spool_path(self.root, execution_id, execution_kind)

    def restore(
        self,
        recorder: TraceRecorder,
        *,
        execution_id: str,
        execution_kind: str,
        generation: str | None = None,
    ) -> bool:
        path = self._path(execution_id, execution_kind)
        try:
            with _spool_publication_lock(
                self.root, attempts=SPOOL_LOCK_RETRY_ATTEMPTS,
            ):
                _remove_abandoned_spool_temporaries(self.root)
                try:
                    header, content = _decode_trace_spool_record(
                        path,
                        execution_id=execution_id,
                        execution_kind=execution_kind,
                    )
                    if (
                        generation is not None
                        and header["record_generation"] != generation
                    ):
                        return False
                    self._expected_generations[path] = header["record_generation"]
                    self._restored_readiness[path] = header["sweep_ready"]
                    recorder.restore_bytes(
                        content,
                        execution_id=execution_id,
                        execution_kind=execution_kind,
                    )
                    return True
                except FileNotFoundError:
                    self._expected_generations[path] = _TRACE_SPOOL_ABSENT
                    self._restored_readiness.pop(path, None)
                    return False
                except OSError:
                    raise
                except (ValueError, TypeError, UnicodeError, RecursionError):
                    LOG.exception(
                        "execution trace spool is invalid execution=%s", execution_id,
                    )
                    path.unlink(missing_ok=True)
                    fsync_directory_if_supported(self.root)
                    self._expected_generations[path] = _TRACE_SPOOL_ABSENT
                    self._restored_readiness.pop(path, None)
                    return False
        except OSError as exc:
            raise TraceSpoolUnavailableError(
                f"execution trace spool coordination unavailable: {execution_id}"
            ) from exc

    def restored_sealed(
        self,
        *,
        execution_id: str,
        execution_kind: str,
    ) -> bool:
        return self._restored_readiness.get(
            self._path(execution_id, execution_kind),
        ) is True

    @staticmethod
    def _replace_with_retry(source: str, target: Path) -> None:
        for attempt in range(SPOOL_LOCK_RETRY_ATTEMPTS):
            try:
                os.replace(source, target)
                return
            except OSError:
                if attempt + 1 >= SPOOL_LOCK_RETRY_ATTEMPTS:
                    raise
                time.sleep(SPOOL_LOCK_RETRY_SECONDS)

    def _write_atomic(
        self,
        path: Path,
        content: bytes,
        generation: str,
        *,
        sweep_ready: bool,
    ) -> None:
        with _spool_publication_lock(
            self.root, attempts=SPOOL_LOCK_RETRY_ATTEMPTS,
        ):
            _remove_abandoned_spool_temporaries(self.root)
            try:
                current_header, _current_content = _decode_trace_spool_record(path)
                current_generation: object | str = current_header["record_generation"]
            except FileNotFoundError:
                current_header = None
                current_generation = _TRACE_SPOOL_ABSENT
            except OSError:
                raise
            except (ValueError, TypeError, UnicodeError, RecursionError):
                current_header = None
                current_generation = _TRACE_SPOOL_INVALID
            expected_generation = self._expected_generations.get(
                path, _TRACE_SPOOL_UNBOUND,
            )
            if expected_generation is not _TRACE_SPOOL_UNBOUND:
                expected_matches = (
                    expected_generation is _TRACE_SPOOL_ABSENT
                    and current_generation is _TRACE_SPOOL_ABSENT
                ) or expected_generation == current_generation
                if not expected_matches:
                    raise TraceSpoolUnavailableError(
                        "execution trace spool generation changed during recovery"
                    )
            if current_header is not None and current_header["sweep_ready"]:
                if current_generation == generation:
                    self._expected_generations[path] = generation
                    return
                raise OSError("sealed execution trace generation cannot be replaced")
            self._check_capacity(path, sweep_ready=sweep_ready)
            descriptor, temporary = tempfile.mkstemp(prefix=".trace-", dir=self.root)
            try:
                restrict_private_file_descriptor(descriptor)
                with os.fdopen(descriptor, "wb") as handle:
                    handle.write(content)
                    handle.flush()
                    os.fsync(handle.fileno())
                self._replace_with_retry(temporary, path)
                self._expected_generations[path] = generation
                fsync_directory_if_supported(self.root)
            finally:
                try:
                    if os.path.exists(temporary):
                        os.unlink(temporary)
                except OSError:
                    LOG.warning(
                        "execution trace temporary cleanup failed path=%s", temporary,
                    )

    def _check_capacity(self, target: Path, *, sweep_ready: bool) -> None:
        paths: list[Path] = []
        with os.scandir(self.root) as entries:
            for visited, entry in enumerate(entries, start=1):
                if visited > MAX_SPOOL_DIRECTORY_ENTRIES:
                    raise OSError(
                        "execution trace spool capacity cannot be established"
                    )
                paths.append(Path(entry.path))
        if target in paths:
            return

        unsealed: list[tuple[int, str, Path]] = []
        classification_failed = False
        if len(paths) >= min(
            MAX_UNSEALED_SPOOL_RECORDS,
            MAX_SPOOL_DIRECTORY_ENTRIES,
        ):
            for path in paths:
                try:
                    ready, mtime = _spool_record_readiness(path)
                except (OSError, ValueError, TypeError, UnicodeError, RecursionError):
                    classification_failed = True
                    continue
                if not ready:
                    unsealed.append((mtime, path.name, path))
        if not sweep_ready and classification_failed:
            raise OSError(
                "execution trace deferred-record capacity cannot be established"
            )

        retire_count = max(
            max(0, len(paths) - MAX_SPOOL_DIRECTORY_ENTRIES + 1),
            (
                max(0, len(unsealed) - MAX_UNSEALED_SPOOL_RECORDS + 1)
                if not sweep_ready
                else 0
            ),
        )
        retired_count = 0
        for _mtime, _name, retired in sorted(unsealed):
            if retired_count >= retire_count:
                break
            try:
                retired.unlink()
            except OSError:
                continue
            paths.remove(retired)
            retired_count += 1
        if retired_count:
            fsync_directory_if_supported(self.root)
        if retired_count < retire_count:
            if len(paths) >= MAX_SPOOL_DIRECTORY_ENTRIES:
                raise OSError("execution trace spool directory is full")
            raise OSError("execution trace deferred-record reserve is full")

    def persist(
        self,
        recorder: TraceRecorder,
        *,
        execution_id: str,
        execution_kind: str,
        project_id: str | None = None,
        sweep_ready: bool = True,
    ) -> str:
        if (
            project_id is not None
            and _PROJECT_PATH_SEGMENT_RE.fullmatch(project_id) is None
        ):
            raise ValueError("invalid execution trace project path segment")
        content = recorder.to_bytes(
            execution_id=execution_id,
            execution_kind=execution_kind,
        )
        content_generation = hashlib.sha256(content).hexdigest()
        header = {
            "version": 1,
            "project_id": project_id,
            "execution_id": execution_id,
            "execution_kind": execution_kind,
            "worker_name": recorder.worker_name,
            "content_sha256": content_generation,
            "sweep_ready": sweep_ready,
        }
        header_bytes = json.dumps(
            header,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(header_bytes) > MAX_SPOOL_HEADER_BYTES:
            raise ValueError("execution trace spool header exceeds its byte limit")
        record = header_bytes + b"\n" + content
        generation = hashlib.sha256(record).hexdigest()
        self._write_atomic(
            self._path(execution_id, execution_kind),
            record,
            generation,
            sweep_ready=sweep_ready,
        )
        return generation

    def delete_generation(
        self,
        *,
        execution_id: str,
        execution_kind: str,
        generation: str,
    ) -> None:
        if (
            type(generation) is not str
            or re.fullmatch(r"[0-9a-f]{64}", generation) is None
        ):
            raise ValueError("invalid execution trace spool generation")
        path = self._path(execution_id, execution_kind)
        with _spool_publication_lock(
            self.root, attempts=SPOOL_LOCK_RETRY_ATTEMPTS,
        ):
            try:
                header, _content = _decode_trace_spool_record(
                    path,
                    execution_id=execution_id,
                    execution_kind=execution_kind,
                )
            except FileNotFoundError:
                return
            except (ValueError, TypeError, UnicodeError, RecursionError):
                LOG.warning(
                    "execution trace cleanup skipped an invalid current record "
                    "execution=%s",
                    execution_id,
                )
                return
            if header["record_generation"] != generation:
                return
            path.unlink(missing_ok=True)
            self._expected_generations[path] = _TRACE_SPOOL_ABSENT
            self._restored_readiness.pop(path, None)
            fsync_directory_if_supported(self.root)

    def delete(self, *, execution_id: str, execution_kind: str) -> None:
        path = self._path(execution_id, execution_kind)
        with _spool_publication_lock(
            self.root, attempts=SPOOL_LOCK_RETRY_ATTEMPTS,
        ):
            path.unlink(missing_ok=True)
            self._expected_generations[path] = _TRACE_SPOOL_ABSENT
            self._restored_readiness.pop(path, None)
            fsync_directory_if_supported(self.root)


def trace_spool_restored_sealed(
    spool: TraceSpool | _UnavailableTraceSpool | None,
    *,
    execution_id: str,
    execution_kind: str,
) -> bool:
    return bool(
        isinstance(spool, TraceSpool)
        and spool.restored_sealed(
            execution_id=execution_id,
            execution_kind=execution_kind,
        )
    )


def prepare_trace_spool_best_effort(
    recorder: TraceRecorder,
    *,
    root: Path,
    execution_id: str,
    execution_kind: str,
    generation: str | None = None,
) -> TraceSpool | _UnavailableTraceSpool | None:
    if not recorder.enabled:
        return None
    try:
        spool = TraceSpool(root)
        spool.restore(
            recorder,
            execution_id=execution_id,
            execution_kind=execution_kind,
            generation=generation,
        )
        return spool
    except Exception:
        LOG.exception("execution trace spool setup failed execution=%s", execution_id)
        return TRACE_SPOOL_UNAVAILABLE


def upload_trace_best_effort(
    client,
    *,
    project_id: str,
    execution_id: str,
    execution_kind: str,
    recorder: TraceRecorder,
) -> bool:
    if not recorder.enabled or not recorder.has_phases:
        return False
    uploader = getattr(client, "put_execution_trace", None)
    if not callable(uploader):
        return False
    try:
        content = recorder.to_bytes(
            execution_id=execution_id,
            execution_kind=execution_kind,
        )
        result = uploader(project_id, execution_id, content)
        if result.ok:
            return True
        LOG.warning(
            "execution trace upload failed project=%s execution=%s status=%s",
            project_id,
            execution_id,
            result.status_code,
        )
    except Exception:
        LOG.exception(
            "execution trace preparation failed project=%s execution=%s",
            project_id,
            execution_id,
        )
    return False


def flush_trace_best_effort(
    client,
    *,
    project_id: str,
    execution_id: str,
    execution_kind: str,
    recorder: TraceRecorder,
    spool: TraceSpool | _UnavailableTraceSpool | None,
    upload: bool = True,
) -> bool:
    if not recorder.enabled or not recorder.has_phases:
        return False
    if trace_spool_is_unavailable(spool):
        LOG.warning(
            "execution trace upload suppressed without spool coordination execution=%s",
            execution_id,
        )
        return False
    persisted_generation = None
    persist_failed = False
    if spool is not None:
        try:
            persisted_generation = spool.persist(
                recorder,
                execution_id=execution_id,
                execution_kind=execution_kind,
                project_id=project_id,
                sweep_ready=upload,
            )
        except Exception:
            persist_failed = True
            LOG.exception("execution trace spool write failed execution=%s", execution_id)
    if persist_failed or not upload:
        return False
    uploaded = upload_trace_best_effort(
        client,
        project_id=project_id,
        execution_id=execution_id,
        execution_kind=execution_kind,
        recorder=recorder,
    )
    if uploaded and spool is not None and persisted_generation is not None:
        try:
            spool.delete_generation(
                execution_id=execution_id,
                execution_kind=execution_kind,
                generation=persisted_generation,
            )
        except OSError:
            LOG.exception("execution trace spool cleanup failed execution=%s", execution_id)
    return uploaded
