from __future__ import annotations

import codecs
import logging
import os
import signal
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path

from cairn.dispatcher.runtime.process import ProcessResult, StdoutStreamBuffer

LOG = logging.getLogger(__name__)

READ_CHUNK_SIZE = 65536
STREAM_JOIN_TIMEOUT_SECONDS = 5.0
FORCE_KILL_REAP_TIMEOUT_SECONDS = 2.0
HEARTBEAT_INTERVAL_SECONDS = 60.0
WATCHDOG_POLL_INTERVAL_SECONDS = 5.0


class LocalProcess:
    """Runs a worker command as a host subprocess.

    Mirrors the container ManagedProcess surface (start/communicate/kill/cancel) but
    executes on the dispatcher host: its own process group so children are killed as a
    group, a Python-enforced timeout instead of the ``timeout`` coreutil, and a
    SIGTERM -> grace -> SIGKILL shutdown so the CLI can flush its session before dying.
    """

    def __init__(
        self,
        command: list[str],
        cwd: str,
        env: dict[str, str],
        timeout_seconds: int | None = None,
        term_grace_seconds: int = 5,
        heartbeat_callback: Callable[[], object] | None = None,
        no_progress_seconds: float | None = None,
        watch_dir: str | None = None,
        stdin_text: str | None = None,
    ):
        self.command = command
        self.env = env
        self._cwd = cwd
        self._stdin_text = stdin_text
        self._timeout_seconds = timeout_seconds
        self._no_progress_seconds = no_progress_seconds
        self._watch_dir = Path(watch_dir) if watch_dir is not None else None
        self._watch_snapshot: tuple[tuple[str, int, int], ...] = ()
        self._last_activity_ts = time.monotonic()
        self._term_grace = max(1.0, float(term_grace_seconds))
        self._process: subprocess.Popen[str] | None = None
        self._pgid: int | None = None
        self._stdout_buf = StdoutStreamBuffer()
        self._stderr_chunks: list[str] = []
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._timed_out = False
        self._no_progress = False
        self._cancel_reason: str | None = None
        self._kill_lock = threading.Lock()
        self._heartbeat_callback = heartbeat_callback
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: threading.Thread | None = None

    def start(self) -> None:
        if self._cancel_reason is not None:
            return
        self._last_activity_ts = time.monotonic()
        self._watch_snapshot = self._watch_dir_snapshot()
        popen_kwargs: dict[str, object] = {
            "cwd": self._cwd,
            "env": self.env,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        else:
            popen_kwargs["start_new_session"] = True
        stdin_file = None
        if self._stdin_text is not None:
            stdin_file = tempfile.TemporaryFile(mode="w+b")
            try:
                stdin_file.write(self._stdin_text.encode("utf-8"))
                stdin_file.flush()
                stdin_file.seek(0)
                popen_kwargs["stdin"] = stdin_file
            except Exception:
                stdin_file.close()
                raise
        try:
            self._process = subprocess.Popen(self.command, **popen_kwargs)
        finally:
            if stdin_file is not None:
                stdin_file.close()
        if os.name != "nt":
            try:
                self._pgid = os.getpgid(self._process.pid)
            except OSError:
                self._pgid = self._process.pid
        self._stdout_thread = threading.Thread(
            target=self._drain, args=(self._process.stdout, self._stdout_buf), daemon=True
        )
        self._stderr_thread = threading.Thread(
            target=self._drain, args=(self._process.stderr, self._stderr_chunks), daemon=True
        )
        self._stdout_thread.start()
        self._stderr_thread.start()
        if self._heartbeat_callback is not None:
            self._heartbeat_stop.clear()
            self._heartbeat_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
            self._heartbeat_thread.start()
        if self._cancel_reason is not None:
            self._terminate()

    def communicate(self, timeout: float | None) -> ProcessResult:
        if self._process is None:
            self._stop_heartbeat()
            return ProcessResult(
                returncode=1,
                stdout="",
                stderr="",
                timed_out=False,
                cancelled=self._cancel_reason is not None,
                cancel_reason=self._cancel_reason,
                no_progress=False,
            )
        wait_for = float(self._timeout_seconds) if self._timeout_seconds is not None else timeout
        deadline = time.monotonic() + wait_for if wait_for is not None else None

        try:
            while True:
                if self._cancel_reason is not None:
                    self._terminate()
                    break
                poll_seconds = WATCHDOG_POLL_INTERVAL_SECONDS
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._timed_out = True
                        self._terminate()
                        break
                    poll_seconds = min(poll_seconds, remaining)
                try:
                    self._process.wait(timeout=poll_seconds)
                    break
                except subprocess.TimeoutExpired:
                    pass

                if self._no_progress_seconds is not None:
                    self._check_watch_dir()
                    if time.monotonic() - self._last_activity_ts > self._no_progress_seconds:
                        self._timed_out = True
                        self._no_progress = True
                        self._terminate()
                        break

            with suppress(subprocess.TimeoutExpired):
                self._process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)
        finally:
            if self._reap_residual_group():
                LOG.info("reaped residual local process group pgid=%s", self._pgid)
            if self._stdout_thread is not None:
                self._stdout_thread.join(timeout=STREAM_JOIN_TIMEOUT_SECONDS)
                if self._stdout_thread.is_alive() and self._process.stdout is not None:
                    with suppress(Exception):
                        self._process.stdout.close()
                    self._stdout_thread.join(timeout=0.5)
            if self._stderr_thread is not None:
                self._stderr_thread.join(timeout=STREAM_JOIN_TIMEOUT_SECONDS)
                if self._stderr_thread.is_alive() and self._process.stderr is not None:
                    with suppress(Exception):
                        self._process.stderr.close()
                    self._stderr_thread.join(timeout=0.5)
            self._stop_heartbeat()
            if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
                self._heartbeat_thread.join(timeout=1.0)
        returncode = self._process.returncode
        if returncode is None:
            returncode = 137 if self._timed_out else 1
        stdout_text, dropped_lines, dropped_chars = self._stdout_buf.snapshot()
        if dropped_chars >= 1_000_000:
            LOG.info(
                "dropped transient stream deltas pgid=%s lines=%d dropped_mb=%.1f",
                self._pgid,
                dropped_lines,
                dropped_chars / (1024 * 1024),
            )
        return ProcessResult(
            returncode=returncode,
            stdout=stdout_text,
            stderr="".join(self._stderr_chunks),
            timed_out=self._timed_out,
            cancelled=self._cancel_reason is not None,
            cancel_reason=self._cancel_reason,
            no_progress=self._no_progress,
        )

    def kill(self) -> None:
        self._terminate()

    def cancel(self, reason: str) -> None:
        if self._cancel_reason is None:
            self._cancel_reason = reason
        self._terminate()

    def _terminate(self) -> None:
        self._stop_heartbeat()
        with self._kill_lock:
            process = self._process
            if process is None or process.poll() is not None:
                return
            self._signal_group(process, signal.SIGTERM)
            try:
                process.wait(timeout=self._term_grace)
                return
            except subprocess.TimeoutExpired:
                pass
            if os.name == "nt":
                with suppress(Exception):
                    subprocess.run(
                        ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=5,
                        check=False,
                    )
                with suppress(Exception):
                    process.kill()
            else:
                self._signal_group(process, signal.SIGKILL)
            with suppress(subprocess.TimeoutExpired):
                process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)

    def _reap_residual_group(self) -> bool:
        """Terminate any orphaned POSIX descendants left in this step's process group after exit.

        Detached ``tmux`` sessions daemonize into their own session/pgid and are untouched.
        """
        if os.name == "nt":
            return False
        pgid = self._pgid
        if pgid is None or pgid <= 1 or pgid == os.getpgrp():
            return False
        try:
            os.killpg(pgid, 0)
        except OSError:
            return False
        with suppress(OSError):
            os.killpg(pgid, signal.SIGTERM)
        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            try:
                os.killpg(pgid, 0)
            except OSError:
                return True
            time.sleep(0.05)
        with suppress(OSError):
            os.killpg(pgid, signal.SIGKILL)
        return True

    def _heartbeat_loop(self) -> None:
        while not self._heartbeat_stop.wait(HEARTBEAT_INTERVAL_SECONDS):
            try:
                assert self._heartbeat_callback is not None
                self._heartbeat_callback()
            except Exception:
                LOG.warning("worker process heartbeat failed", exc_info=True)

    def _stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()

    @staticmethod
    def _signal_group(process: subprocess.Popen[str], sig: int) -> None:
        if os.name == "nt":
            with suppress(OSError, ValueError):
                process.terminate()
            return
        try:
            os.killpg(os.getpgid(process.pid), sig)
        except (ProcessLookupError, PermissionError):
            with suppress(ProcessLookupError, PermissionError, ValueError):
                process.send_signal(sig)

    def _check_watch_dir(self) -> None:
        snapshot = self._watch_dir_snapshot()
        if snapshot != self._watch_snapshot:
            self._watch_snapshot = snapshot
            self._last_activity_ts = time.monotonic()

    def _watch_dir_snapshot(self) -> tuple[tuple[str, int, int], ...]:
        if self._watch_dir is None:
            return ()
        entries: list[tuple[str, int, int]] = []
        try:
            paths = self._watch_dir.glob("*.jsonl")
            for path in paths:
                try:
                    stat = path.stat()
                except OSError:
                    continue
                entries.append((str(path), stat.st_size, stat.st_mtime_ns))
        except OSError:
            return ()
        return tuple(sorted(entries))

    def _drain(self, pipe, sink: StdoutStreamBuffer | list[str]) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        try:
            while True:
                data = os.read(pipe.fileno(), READ_CHUNK_SIZE)
                if not data:
                    break
                self._last_activity_ts = time.monotonic()
                chunk = decoder.decode(data)
                if chunk:
                    if isinstance(sink, StdoutStreamBuffer):
                        sink.feed(chunk)
                    else:
                        sink.append(chunk)
            tail = decoder.decode(b"", final=True)
            if tail:
                if isinstance(sink, StdoutStreamBuffer):
                    sink.feed(tail)
                else:
                    sink.append(tail)
        except (ValueError, OSError):
            pass
        finally:
            with suppress(Exception):
                pipe.close()
