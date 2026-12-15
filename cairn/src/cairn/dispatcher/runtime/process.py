from __future__ import annotations

from collections.abc import Callable
import codecs
from contextlib import suppress
from dataclasses import dataclass
import logging
import re
import threading
import time
from typing import Any, Protocol, runtime_checkable
import uuid

from docker.errors import APIError, DockerException
from docker.models.containers import Container

LOG = logging.getLogger(__name__)
EXEC_KILL_JOIN_TIMEOUT_SECONDS = 5.0
HEARTBEAT_INTERVAL_SECONDS = 60.0
WATCHDOG_POLL_INTERVAL_SECONDS = 5.0
_TRANSIENT_STREAM_EVENT_RE = re.compile(
    r'^\s*\{\s*"type"\s*:\s*"(?:message_update|tool_execution_update)"\s*(?:,|\})'
)
_STREAM_LINE_DECIDE_CHARS = 96


class StdoutStreamBuffer:
    """Line-oriented stdout accumulator that drops high-volume transient JSONL delta events.

    Pi ``--mode json`` emits a cumulative ``message_update`` or ``tool_execution_update``
    JSON line on every streamed token/tool chunk, causing O(N^2) memory blowup (hundreds
    of megabytes per long worker) even though no consumer reads those intermediate deltas.
    Dropping them inline while streaming keeps dispatcher RAM bounded without losing any
    session, tool-completion, final assistant response, or plain-text stdout.
    """

    _DECIDING = 0
    _KEEPING = 1
    _DROPPING = 2

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._kept: list[str] = []
        self._pending = ""
        self._state = self._DECIDING
        self._dropped_lines = 0
        self._dropped_chars = 0

    @property
    def dropped_lines(self) -> int:
        with self._lock:
            return self._dropped_lines

    @property
    def dropped_chars(self) -> int:
        with self._lock:
            return self._dropped_chars

    def feed(self, chunk: str) -> None:
        if not chunk:
            return
        with self._lock:
            pos = 0
            n = len(chunk)
            while pos < n:
                nl = chunk.find("\n", pos)
                if nl == -1:
                    seg = chunk[pos:]
                    if self._state == self._KEEPING:
                        self._kept.append(seg)
                    elif self._state == self._DROPPING:
                        self._dropped_chars += len(seg)
                    else:
                        self._pending += seg
                        if len(self._pending) >= _STREAM_LINE_DECIDE_CHARS:
                            if _TRANSIENT_STREAM_EVENT_RE.match(self._pending):
                                self._dropped_chars += len(self._pending)
                                self._pending = ""
                                self._state = self._DROPPING
                            else:
                                self._kept.append(self._pending)
                                self._pending = ""
                                self._state = self._KEEPING
                    break

                seg = chunk[pos : nl + 1]
                pos = nl + 1
                if self._state == self._KEEPING:
                    self._kept.append(seg)
                elif self._state == self._DROPPING:
                    self._dropped_chars += len(seg)
                    self._dropped_lines += 1
                else:
                    line = self._pending + seg
                    self._pending = ""
                    if _TRANSIENT_STREAM_EVENT_RE.match(line):
                        self._dropped_chars += len(line)
                        self._dropped_lines += 1
                    else:
                        self._kept.append(line)
                self._state = self._DECIDING

    def snapshot(self) -> tuple[str, int, int]:
        with self._lock:
            text = "".join(self._kept)
            if self._state == self._DECIDING and self._pending:
                if not _TRANSIENT_STREAM_EVENT_RE.match(self._pending):
                    text += self._pending
            return text, self._dropped_lines, self._dropped_chars

    def getvalue(self) -> str:
        return self.snapshot()[0]


@dataclass(slots=True)
class ProcessResult:
    returncode: int
    stdout: str
    stderr: str
    timed_out: bool = False
    cancelled: bool = False
    cancel_reason: str | None = None
    no_progress: bool = False


@runtime_checkable
class ExecProcess(Protocol):
    """A worker process, regardless of whether it runs inside a container or on the host.

    Container mode uses ManagedProcess; local mode uses LocalProcess. Both expose this
    surface so the task runners, heartbeat lease and cancellation stay backend-agnostic.
    """

    def start(self) -> None: ...

    def communicate(self, timeout: float | None) -> ProcessResult: ...

    def kill(self) -> None: ...

    def cancel(self, reason: str) -> None: ...


class ManagedProcess:
    def __init__(
        self,
        container: Container,
        command: list[str],
        env: dict[str, str],
        heartbeat_callback: Callable[[], object] | None = None,
        no_progress_seconds: float | None = None,
    ):
        self.command = command
        self.env = env
        self._container = container
        self._api = container.client.api
        self._exec_id: str | None = None
        self._exec_tag = uuid.uuid4().hex
        self._stream: Any | None = None
        self._reader: threading.Thread | None = None
        self._stdout_buf = StdoutStreamBuffer()
        self._stderr: list[str] = []
        self._returncode: int | None = None
        self._timed_out = False
        self._no_progress = False
        self._no_progress_seconds = no_progress_seconds
        self._last_activity_ts = time.monotonic()
        self._cancel_reason: str | None = None
        self._read_error: str | None = None
        self._done = threading.Event()
        self._wake = threading.Event()
        self._heartbeat_callback = heartbeat_callback
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

    def start(self) -> None:
        self._last_activity_ts = time.monotonic()
        if self._cancel_reason is not None:
            self._returncode = 137
            self._done.set()
            self._wake.set()
            return
        exec_env = {**self.env, "CAIRN_EXEC_TAG": self._exec_tag}
        exec_info = self._api.exec_create(
            self._container.id,
            self.command,
            stdout=True,
            stderr=True,
            stdin=False,
            tty=False,
            environment=exec_env,
        )
        self._exec_id = exec_info["Id"]
        self._reader = threading.Thread(target=self._read_stream, daemon=True)
        self._reader.start()
        if self._heartbeat_callback is not None:
            self._heartbeat_stop.clear()
            self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
            self._heartbeat_thread.start()

    def communicate(self, timeout: float | None) -> ProcessResult:
        if self._reader is None:
            return ProcessResult(
                returncode=self._returncode if self._returncode is not None else 137,
                stdout="",
                stderr="",
                timed_out=self._timed_out,
                cancelled=self._cancel_reason is not None,
                cancel_reason=self._cancel_reason,
                no_progress=self._no_progress,
            )
        try:
            deadline = time.monotonic() + timeout if timeout is not None else None
            while not self._done.is_set():
                if self._cancel_reason is not None:
                    break
                poll_seconds: float | None = (
                    WATCHDOG_POLL_INTERVAL_SECONDS if self._no_progress_seconds is not None else None
                )
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._timed_out = True
                        self.kill()
                        break
                    poll_seconds = remaining if poll_seconds is None else min(poll_seconds, remaining)
                if self._wake.wait(timeout=poll_seconds):
                    if self._done.is_set() or self._cancel_reason is not None:
                        break
                if (
                    self._no_progress_seconds is not None
                    and not self._done.is_set()
                    and time.monotonic() - self._last_activity_ts > self._no_progress_seconds
                ):
                    self._timed_out = True
                    self._no_progress = True
                    self.kill()
                    break
            if self._reader.is_alive():
                self._reader.join(timeout=EXEC_KILL_JOIN_TIMEOUT_SECONDS)
            if self._reader.is_alive():
                self._close_stream(self._stream)
                self._reader.join(timeout=1.0)
            if self._reader.is_alive():
                if self._returncode is None:
                    self._returncode = 137
                self._done.set()
            self._done.wait(timeout=0)
        finally:
            self._stop_heartbeat()
            if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
                self._heartbeat_thread.join(timeout=1.0)
            if self._exec_id is not None and self._kill_tagged_tree():
                LOG.info(
                    "reaped residual container processes after exec exit exec_id=%s tag=%s",
                    self._exec_id, self._exec_tag,
                )
        if self._read_error and not self._stderr:
            self._stderr.append(self._read_error)
        stdout_text, dropped_lines, dropped_chars = self._stdout_buf.snapshot()
        if dropped_chars >= 1_000_000:
            LOG.info(
                "dropped transient stream deltas exec_id=%s lines=%d dropped_mb=%.1f",
                self._exec_id,
                dropped_lines,
                dropped_chars / (1024 * 1024),
            )
        return ProcessResult(
            returncode=self._returncode if self._returncode is not None else 1,
            stdout=stdout_text,
            stderr="".join(self._stderr),
            timed_out=self._timed_out,
            cancelled=self._cancel_reason is not None,
            cancel_reason=self._cancel_reason,
            no_progress=self._no_progress,
        )

    def kill(self) -> None:
        self._stop_heartbeat()
        if self._exec_id is None:
            return
        try:
            details = self._api.exec_inspect(self._exec_id)
        except DockerException as exc:
            LOG.warning("failed to inspect exec before kill exec_id=%s error=%s", self._exec_id, exc)
            return
        if not details.get("Running"):
            return
        if self._kill_tagged_tree():
            return
        try:
            after = self._api.exec_inspect(self._exec_id)
        except DockerException:
            after = None
        if after is not None and not after.get("Running"):
            return
        LOG.warning(
            "tagged kill found no running container processes for exec_id=%s tag=%s",
            self._exec_id, self._exec_tag,
        )

    def cancel(self, reason: str) -> None:
        if self._cancel_reason is None:
            self._cancel_reason = reason
        self._wake.set()
        self.kill()

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(HEARTBEAT_INTERVAL_SECONDS):
            try:
                assert self._heartbeat_callback is not None
                self._heartbeat_callback()
            except Exception:
                LOG.warning("worker process heartbeat failed", exc_info=True)

    def _stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()

    def _read_stream(self) -> None:
        assert self._exec_id is not None
        stream: Any | None = None
        stdout_decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        stderr_decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        try:
            if self._cancel_reason is not None:
                self.kill()
                return
            stream = self._api.exec_start(
                self._exec_id,
                detach=False,
                tty=False,
                stream=True,
                demux=True,
            )
            self._stream = stream
            if self._cancel_reason is not None:
                self.kill()
                return
            for chunk in stream:
                if self._cancel_reason is not None:
                    self.kill()
                    break
                stdout, stderr = self._split_chunk(chunk, stdout_decoder, stderr_decoder)
                if stdout:
                    self._last_activity_ts = time.monotonic()
                    self._stdout_buf.feed(stdout)
                if stderr:
                    self._last_activity_ts = time.monotonic()
                    self._stderr.append(stderr)
            stdout_tail = stdout_decoder.decode(b"", final=True)
            if stdout_tail:
                self._stdout_buf.feed(stdout_tail)
            stderr_tail = stderr_decoder.decode(b"", final=True)
            if stderr_tail:
                self._stderr.append(stderr_tail)
        except Exception as exc:
            self._read_error = str(exc)
        finally:
            try:
                self._close_stream(stream)
                self._stream = None
                self._returncode = self._resolve_exit_code()
            except Exception as exc:
                if self._read_error is None:
                    self._read_error = str(exc)
                self._returncode = 137 if self._timed_out else 1
            finally:
                self._done.set()
                self._wake.set()

    @staticmethod
    def _close_stream(stream: Any | None) -> None:
        if stream is None:
            return
        close = getattr(stream, "close", None)
        if callable(close):
            with suppress(Exception):
                close()
        response = getattr(stream, "_response", None)
        response_close = getattr(response, "close", None)
        if callable(response_close):
            with suppress(Exception):
                response_close()

    def _resolve_exit_code(self) -> int:
        assert self._exec_id is not None
        deadline = time.monotonic() + EXEC_KILL_JOIN_TIMEOUT_SECONDS
        while True:
            try:
                details = self._api.exec_inspect(self._exec_id)
            except Exception as exc:
                if self._read_error is None:
                    self._read_error = str(exc)
                return 137 if self._timed_out else 1
            exit_code = details.get("ExitCode")
            if exit_code is not None:
                return int(exit_code)
            if time.monotonic() >= deadline:
                return 137 if self._timed_out else 1
            time.sleep(0.1)

    def _kill_tagged_tree(self) -> bool:
        """Kill container-namespace processes carrying CAIRN_EXEC_TAG without harming shared tmux sessions."""
        exec_run = getattr(self._container, "exec_run", None)
        if not callable(exec_run):
            return False
        script = (
            'tag="$1"\n'
            'is_in_tmux() {\n'
            '  cur="$1"\n'
            '  while [ -n "$cur" ] && [ "$cur" -gt 1 ] 2>/dev/null; do\n'
            '    c="$(cat "/proc/$cur/comm" 2>/dev/null || true)"\n'
            '    case "$c" in tmux*) return 0 ;; esac\n'
            '    ppid=""\n'
            '    if [ -r "/proc/$cur/status" ]; then\n'
            '      while IFS= read -r line; do\n'
            '        case "$line" in\n'
            '          PPid:*) ppid="${line#PPid:}"; ppid="${ppid##*[!0-9]}"; break ;;\n'
            '        esac\n'
            '      done < "/proc/$cur/status"\n'
            '    fi\n'
            '    [ -z "$ppid" ] || [ "$ppid" = "$cur" ] && break\n'
            '    cur="$ppid"\n'
            '  done\n'
            '  return 1\n'
            '}\n'
            'matched=0\n'
            'for _ in 1 2; do\n'
            '  pids=""\n'
            '  for p in /proc/[0-9]*; do\n'
            '    pid="${p#/proc/}"\n'
            '    [ "$pid" = "$$" ] || [ "$pid" = "1" ] && continue\n'
            '    if grep -qa "CAIRN_EXEC_TAG=$tag" "$p/environ" 2>/dev/null; then\n'
            '      is_in_tmux "$pid" && continue\n'
            '      pids="$pids $pid"\n'
            '      matched=1\n'
            '    fi\n'
            '  done\n'
            '  [ -z "$pids" ] && break\n'
            '  kill -KILL $pids 2>/dev/null || true\n'
            'done\n'
            '[ "$matched" -eq 1 ]\n'
        )
        cmd = ["/bin/sh", "-c", script, "--", self._exec_tag]
        for exec_kwargs in ({"user": "0"}, {}):
            try:
                result = exec_run(
                    cmd,
                    stdout=True,
                    stderr=False,
                    **exec_kwargs,
                )
            except TypeError:
                continue
            except Exception as exc:
                if exec_kwargs and isinstance(exc, (APIError, DockerException)):
                    continue
                LOG.warning(
                    "failed to kill tagged container exec tree tag=%s container=%s error=%s",
                    self._exec_tag, getattr(self._container, "name", self._container.id), exc,
                )
                return False
            exit_code = result.exit_code if hasattr(result, "exit_code") else None
            if exit_code == 0:
                return True
            if exit_code == 1:
                return False
        return False

    @staticmethod
    def _split_chunk(
        chunk: Any,
        stdout_decoder: codecs.IncrementalDecoder | None = None,
        stderr_decoder: codecs.IncrementalDecoder | None = None,
    ) -> tuple[str, str]:
        if isinstance(chunk, tuple):
            stdout, stderr = chunk
        else:
            stdout, stderr = chunk, None
        return (
            ManagedProcess._decode(stdout, stdout_decoder),
            ManagedProcess._decode(stderr, stderr_decoder),
        )

    @staticmethod
    def _decode(
        chunk: bytes | str | None,
        decoder: codecs.IncrementalDecoder | None = None,
    ) -> str:
        if chunk is None:
            return ""
        if isinstance(chunk, bytes):
            if decoder is not None:
                return decoder.decode(chunk)
            return chunk.decode("utf-8", errors="replace")
        return chunk
