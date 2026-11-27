from __future__ import annotations

import errno
import logging
import os
import signal
import subprocess
import threading
import time
from contextlib import suppress

from cairn.dispatcher.runtime.process import ProcessResult

LOG = logging.getLogger(__name__)

READ_CHUNK_SIZE = 65536
STREAM_JOIN_TIMEOUT_SECONDS = 5.0
FORCE_KILL_REAP_TIMEOUT_SECONDS = 2.0
GROUP_POLL_INTERVAL_SECONDS = 0.05


class LocalProcess:
    """Runs a worker command as a host subprocess.

    Mirrors the container ManagedProcess surface (start/communicate/kill/cancel) but
    executes on the dispatcher host: its own process group so POSIX children are killed
    as a group, a Python-enforced timeout instead of the ``timeout`` coreutil, and a
    SIGTERM -> grace -> SIGKILL shutdown so the CLI can flush its session before dying.
    """

    def __init__(
        self,
        command: list[str],
        cwd: str,
        env: dict[str, str],
        timeout_seconds: int | None = None,
        term_grace_seconds: int = 5,
    ):
        self.command = command
        self.env = env
        self._cwd = cwd
        self._timeout_seconds = timeout_seconds
        self._term_grace = max(1.0, float(term_grace_seconds))
        self._process: subprocess.Popen[str] | None = None
        self._process_group: int | None = None
        self._group_absent_observed = False
        self._stdout_chunks: list[str] = []
        self._stderr_chunks: list[str] = []
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._stdout_clean_eof = False
        self._stderr_clean_eof = False
        self._timed_out = False
        self._cancel_reason: str | None = None
        self._kill_lock = threading.Lock()

    def start(self) -> None:
        self._process = subprocess.Popen(
            self.command,
            cwd=self._cwd,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            start_new_session=True,
        )
        if os.name == "posix" and self._process.pid != os.getpgrp():
            # start_new_session makes the child PID its stable, dispatcher-independent PGID.
            self._process_group = self._process.pid
        self._stdout_thread = threading.Thread(
            target=self._drain,
            args=(self._process.stdout, self._stdout_chunks, "stdout"),
            daemon=True,
        )
        self._stderr_thread = threading.Thread(
            target=self._drain,
            args=(self._process.stderr, self._stderr_chunks, "stderr"),
            daemon=True,
        )
        self._stdout_thread.start()
        self._stderr_thread.start()

    def communicate(self, timeout: float | None) -> ProcessResult:
        assert self._process is not None
        wait_for = float(self._timeout_seconds) if self._timeout_seconds is not None else timeout
        try:
            self._process.wait(timeout=wait_for)
        except subprocess.TimeoutExpired:
            self._timed_out = True
            self._terminate()

        # Never signal a cached numeric PGID after wait() has reaped its leader.
        # A surviving child is reported as unknown until a reuse-safe supervisor owns it.
        with suppress(subprocess.TimeoutExpired):
            self._process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)

        pipes_drained = self._finish_readers()
        group_exists = self._group_exists()
        returncode = self._process.returncode
        return ProcessResult(
            returncode=(137 if self._timed_out else 1) if returncode is None else returncode,
            stdout="".join(self._stdout_chunks),
            stderr="".join(self._stderr_chunks),
            timed_out=self._timed_out,
            cancelled=self._cancel_reason is not None,
            cancel_reason=self._cancel_reason,
            reaped=returncode is not None,
            pipes_drained=pipes_drained,
            processes_remaining=0 if group_exists is False else None,
        )

    def kill(self) -> None:
        self._terminate()

    def cancel(self, reason: str) -> None:
        if self._cancel_reason is None:
            self._cancel_reason = reason
        self._terminate()

    def _terminate(self) -> None:
        with self._kill_lock:
            process = self._process
            if process is None:
                return
            if process.returncode is not None:
                return
            group_exists = self._group_exists()
            if group_exists is True:
                self._signal_group(signal.SIGTERM)
                if self._wait_for_group_exit(self._term_grace):
                    return
                self._signal_group(signal.SIGKILL)
                self._wait_for_group_exit(FORCE_KILL_REAP_TIMEOUT_SECONDS)
                return
            if group_exists is False:
                return

            # Unsupported or ambiguous group probes cannot justify group signalling.
            with suppress(ProcessLookupError, PermissionError, ValueError):
                process.terminate()
            try:
                process.wait(timeout=self._term_grace)
            except subprocess.TimeoutExpired:
                with suppress(ProcessLookupError, PermissionError, ValueError):
                    process.kill()

    def _wait_for_group_exit(self, timeout: float) -> bool:
        assert self._process is not None
        deadline = time.monotonic() + timeout
        while True:
            group_exists = self._group_exists()
            if group_exists is False:
                return True
            if group_exists is None or time.monotonic() >= deadline:
                return False
            time.sleep(min(GROUP_POLL_INTERVAL_SECONDS, max(0.0, deadline - time.monotonic())))

    def _group_exists(self) -> bool | None:
        if self._group_absent_observed:
            return False
        process_group = self._process_group
        if process_group is None:
            return None
        try:
            os.killpg(process_group, 0)
        except ProcessLookupError:
            self._group_absent_observed = True
            return False
        except PermissionError:
            return None
        except OSError as exc:
            if exc.errno == errno.ESRCH:
                self._group_absent_observed = True
                return False
            return None
        return True

    def _signal_group(self, sig: int) -> None:
        process_group = self._process_group
        if process_group is None or process_group == os.getpgrp():
            return
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(process_group, sig)

    def _finish_readers(self) -> bool:
        readers = tuple(
            thread
            for thread in (self._stdout_thread, self._stderr_thread)
            if thread is not None
        )
        deadline = time.monotonic() + STREAM_JOIN_TIMEOUT_SECONDS
        for thread in readers:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        return (
            all(not thread.is_alive() for thread in readers)
            and self._stdout_clean_eof
            and self._stderr_clean_eof
        )

    def _drain(self, pipe, sink: list[str], stream_name: str) -> None:
        clean_eof = False
        try:
            while True:
                chunk = pipe.read(READ_CHUNK_SIZE)
                if chunk == "":
                    clean_eof = True
                    break
                sink.append(chunk)
        except (ValueError, OSError):
            pass
        finally:
            if stream_name == "stdout":
                self._stdout_clean_eof = clean_eof
            else:
                self._stderr_clean_eof = clean_eof
            with suppress(Exception):
                pipe.close()
