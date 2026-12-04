"""Bounded stdout/stderr capture for CLI processes, not SDK transport frames."""
from __future__ import annotations

from dataclasses import dataclass
import re
import tempfile
import threading
from typing import BinaryIO

from cairn.dispatcher.output_parser import parse_pi_event, pi_assistant_message

CLI_PREVIEW_BYTES = 64 * 1024  # per stream, including the marker
CLI_LOG_BYTES = 32 * 1024 * 1024  # per stream, only after preview overflow
CLI_RESPONSE_BYTES = 12 * 1024 * 1024  # separate complete-answer/frame allowance
OUTPUT_TRUNCATION_MARKER = "...[output truncated]"
_MARKER = f"\n{OUTPUT_TRUNCATION_MARKER}\n"
_CAPTURE_CHUNK_BYTES = 64 * 1024
_LINE_BREAK = re.compile(rb"[\r\n]")
_JSON_STRUCTURE = re.compile(rb'[{}\[\]"`]')


@dataclass(slots=True)
class CliOutputOverflow:
    # A private, auto-deleted binary file positioned at the start of the log.
    log: BinaryIO | None
    log_truncated: bool
    response: str = ""
    response_error: str | None = None
    session_stdout: str = ""


class _PlainResponseSpan:
    """Keep the complete structural span for the strict response parser.

    Only prose without JSON, quote or fence tokens may be omitted. Preserve
    the presence and line position of surrounding prose for fence validation.
    """

    def __init__(self) -> None:
        self._body = bytearray()
        self._offset = 0
        self._end = 0
        self._prefix_text = False
        self._prefix_line_text = False
        self._suffix_line_text = False
        self._suffix_line_ended = False

    def append(self, chunk: bytes) -> None:
        if not self._offset:
            first = _JSON_STRUCTURE.search(chunk)
            prefix = chunk if first is None else chunk[:first.start()]
            line_break = max(prefix.rfind(b"\r"), prefix.rfind(b"\n"))
            self._prefix_text |= bool(prefix.strip())
            if line_break >= 0:
                self._prefix_line_text = bool(prefix[line_break + 1:].strip())
            else:
                self._prefix_line_text |= bool(prefix.strip())
            if first is None:
                return
            chunk = chunk[first.start():]
        last = max(chunk.rfind(bytes((token,))) for token in b'{}[]"`')
        if last >= 0:
            self._end = self._offset + last + 1
            self._suffix_line_text = self._suffix_line_ended = False
        if not self._suffix_line_ended:
            suffix = chunk[last + 1:]
            line_break = _LINE_BREAK.search(suffix)
            self._suffix_line_text |= bool((suffix[:line_break.start()] if line_break else suffix).strip())
            self._suffix_line_ended = line_break is not None
        room = CLI_RESPONSE_BYTES - len(self._body)
        self._body.extend(chunk[:room])
        self._offset += len(chunk)

    def finish(self) -> tuple[bytes, str | None]:
        if self._end > CLI_RESPONSE_BYTES:
            return b"", "output_limit"
        prefix = b"x" if self._prefix_line_text else b"x\n" if self._prefix_text else b""
        suffix = b"x" if self._suffix_line_text else b""
        return prefix + self._body[:self._end] + suffix, None


class _PiResponseRecords:
    """Keep the first session and latest complete assistant-bearing CLI frame."""

    def __init__(self) -> None:
        self._line: bytearray | None = bytearray()
        self.session_record = b""
        self._answer = b""
        self._oversized = False

    def _append_line(self, part: bytes) -> None:
        if self._line is not None:
            if len(self._line) + len(part) > CLI_RESPONSE_BYTES:
                self._line = None
            else:
                self._line.extend(part)

    def _end_line(self) -> None:
        if self._line is None:
            # The skipped frame could override the previous answer; never
            # accept that earlier answer unless a newer complete one arrives.
            self._answer = b""
            self._oversized = True
        elif self._line:
            event = parse_pi_event(self._line.decode("utf-8", errors="replace").strip())
            if event is not None:
                session_id = event.get("id")
                if (not self.session_record and event.get("type") == "session"
                        and isinstance(session_id, str) and session_id
                        and len(self._line) <= CLI_PREVIEW_BYTES):
                    self.session_record = bytes(self._line)
                if pi_assistant_message(event) is not None:
                    self._answer = bytes(self._line)
                    self._oversized = False
        self._line = bytearray()

    def append(self, chunk: bytes) -> None:
        start = 0
        for separator in _LINE_BREAK.finditer(chunk):
            self._append_line(chunk[start:separator.start()])
            self._end_line()
            start = separator.end()
        self._append_line(chunk[start:])

    def finish(self) -> tuple[bytes, str | None]:
        self._end_line()
        session = self.session_record + b"\n" if self.session_record else b""
        return session + self._answer, "output_limit" if self._oversized else None


class CliStreamCapture:
    def __init__(self, *, response: bool = False, normalize_newlines: bool = False) -> None:
        self._keep_response = response
        self._normalize_newlines = normalize_newlines
        self._pi_jsonl = False
        self._head = bytearray()
        self._tail = bytearray()
        self._response: _PlainResponseSpan | _PiResponseRecords | None = None
        self._overflow = False
        self._log: BinaryIO | None = None
        self._log_bytes = 0
        self._log_truncated = False
        self._lock = threading.Lock()
        self._snapshot: tuple[str, CliOutputOverflow | None] | None = None

    def use_pi_jsonl(self) -> None:
        self._pi_jsonl = True  # selected before the stdout reader starts

    @staticmethod
    def _preview_limits() -> tuple[int, int]:
        available = CLI_PREVIEW_BYTES - len(_MARKER)
        return available // 2, available - available // 2

    def _decode(self, raw: bytes | bytearray) -> str:
        text = raw.decode("utf-8", errors="replace")
        return text.replace("\r\n", "\n").replace("\r", "\n") if self._normalize_newlines else text

    def _open_spill(self) -> None:
        self._overflow = True
        if self._keep_response:
            self._response = _PiResponseRecords() if self._pi_jsonl else _PlainResponseSpan()
        try:
            self._log = tempfile.NamedTemporaryFile(
                mode="w+b", buffering=0, prefix="cairn-cli-", suffix=".log",
            )
        except OSError:
            self._log_truncated = True
        prefix, self._head = self._head, bytearray()
        self._record_overflow(bytes(prefix))

    def _record_overflow(self, chunk: bytes) -> None:
        if self._log is not None and not self._log_truncated:
            length = min(len(chunk), CLI_LOG_BYTES - self._log_bytes)
            try:
                written = self._log.write(chunk[:length]) if length else 0
                self._log_bytes += written
                self._log_truncated = written != len(chunk)
            except OSError:
                self._log_truncated = True
        if self._response is not None:
            self._response.append(chunk)
        head_limit, tail_limit = self._preview_limits()
        head_length = min(len(chunk), head_limit - len(self._head))
        self._head.extend(chunk[:head_length])
        self._tail.extend(chunk[max(head_length, len(chunk) - tail_limit):])
        if len(self._tail) > tail_limit:
            del self._tail[:-tail_limit]

    def _append(self, raw: bytes) -> None:
        if not self._overflow:
            if len(self._head) + len(raw) <= CLI_PREVIEW_BYTES:
                self._head.extend(raw)
                return
            self._open_spill()
        for offset in range(0, len(raw), _CAPTURE_CHUNK_BYTES):
            self._record_overflow(raw[offset:offset + _CAPTURE_CHUNK_BYTES])

    def append(self, chunk: bytes | str) -> None:
        with self._lock:
            if self._snapshot is None:
                self._append(chunk.encode("utf-8", errors="replace") if isinstance(chunk, str) else chunk)

    def _incomplete_pi_session_stdout(self) -> str:
        if not self._pi_jsonl:
            return ""
        records = self._response
        if not self._overflow:
            records = _PiResponseRecords()
            records.append(bytes(self._head))
        assert isinstance(records, _PiResponseRecords)
        # Only a delimiter completes a record when clean EOF was not observed.
        session = self._decode(records.session_record)
        return session if len(session.encode("utf-8")) <= CLI_PREVIEW_BYTES else ""

    def finish(
        self, *, complete: bool, fallback: str | None = None,
    ) -> tuple[str, CliOutputOverflow | None]:
        with self._lock:
            if self._snapshot is not None:
                return self._snapshot
            if not self._head and fallback:
                self._append(fallback.encode("utf-8", errors="replace"))
            error = "incomplete_response" if self._keep_response and not complete else None
            if not self._overflow:
                text = self._decode(self._head)
                if len(text.encode("utf-8")) <= CLI_PREVIEW_BYTES:
                    overflow = None
                    if error is not None:
                        overflow = CliOutputOverflow(
                            None, True, response_error=error,
                            session_stdout=self._incomplete_pi_session_stdout(),
                        )
                    self._snapshot = text, overflow
                    return self._snapshot
                self._open_spill()
            head_limit, tail_limit = self._preview_limits()
            head = self._decode(self._head).encode("utf-8")[:head_limit].decode("utf-8", errors="ignore")
            tail = self._decode(self._tail).encode("utf-8")[-tail_limit:].decode("utf-8", errors="ignore")
            response = b""
            session_stdout = ""
            if error is not None:
                session_stdout = self._incomplete_pi_session_stdout()
            elif self._response is not None:
                response, error = self._response.finish()
            self._response = None
            log, self._log = self._log, None
            if log is not None:
                log.seek(0)
            self._snapshot = head + _MARKER + tail, CliOutputOverflow(
                log, self._log_truncated or not complete, self._decode(response), error,
                session_stdout=session_stdout,
            )
            return self._snapshot
