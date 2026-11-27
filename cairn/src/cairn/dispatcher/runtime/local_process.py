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
WAIT_SLICE_SECONDS = 0.05
WAITID_UNSUPPORTED_ERRNOS = frozenset(
    value
    for name in ("ENOSYS", "EINVAL", "ENOTSUP")
    if (value := getattr(errno, name, None)) is not None
)


class LocalProcess:
    """Runs a worker command as a host subprocess.

    Mirrors the container ManagedProcess surface (start/communicate/kill/cancel) but
    executes on the dispatcher host. Cancellation and kill are asynchronous requests;
    the communicate thread alone signals and reaps the process. A kill request skips
    the SIGTERM grace period, while cancellation and timeout use bounded TERM -> KILL.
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
        self._waitid_state = "unknown"
        self._root_ownership = "owned"
        self._group_absent_observed = False
        self._stdout_chunks: list[str] = []
        self._stderr_chunks: list[str] = []
        self._stdout_thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._stdout_clean_eof = False
        self._stderr_clean_eof = False
        self._timed_out = False
        self._cancel_reason: str | None = None
        self._force_requested = False
        self._request_lock = threading.Lock()
        self._request_event = threading.Event()
        self._communicate_started = False
        self._finished = False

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
        process = self._process
        assert process is not None
        with self._request_lock:
            if self._communicate_started:
                raise RuntimeError("communicate() may only be called once")
            self._communicate_started = True

        wait_for = float(self._timeout_seconds) if self._timeout_seconds is not None else timeout
        wait_deadline = None if wait_for is None else time.monotonic() + wait_for
        shutdown_kind: str | None = None
        escalation_deadline: float | None = None
        reap_deadline: float | None = None
        kill_sent = False

        while process.returncode is None:
            now = time.monotonic()
            with self._request_lock:
                force_requested = self._force_requested
                cancel_requested = self._cancel_reason is not None

            if shutdown_kind is None:
                if force_requested:
                    shutdown_kind = "kill"
                    self._signal_owned_process(force=True)
                    kill_sent = True
                    reap_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
                elif cancel_requested:
                    shutdown_kind = "cancel"
                    self._signal_owned_process(force=False)
                    escalation_deadline = now + self._term_grace
                elif wait_deadline is not None and now >= wait_deadline:
                    shutdown_kind = "timeout"
                    self._timed_out = self._signal_owned_process(force=False)
                    escalation_deadline = now + self._term_grace
            elif force_requested and not kill_sent:
                self._signal_owned_process(force=True)
                kill_sent = True
                reap_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
            elif not kill_sent and escalation_deadline is not None and now >= escalation_deadline:
                self._signal_owned_process(force=True)
                kill_sent = True
                reap_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
            elif kill_sent and reap_deadline is not None and now >= reap_deadline:
                break

            next_deadline = (
                reap_deadline if kill_sent else escalation_deadline if shutdown_kind else wait_deadline
            )
            wait_slice = WAIT_SLICE_SECONDS
            if next_deadline is not None:
                wait_slice = min(wait_slice, max(0.0, next_deadline - time.monotonic()))
            if self._wait_root_slice(wait_slice):
                break

        # Stop accepting requests as soon as root ownership is gone or this owner gives up.
        # Reader joins cannot extend the period in which a cached PID/PGID may be used.
        with self._request_lock:
            self._finished = True
            cancel_reason = self._cancel_reason

        pipes_drained = self._finish_readers()
        returncode = process.returncode
        return ProcessResult(
            returncode=(137 if self._timed_out else 1) if returncode is None else returncode,
            stdout="".join(self._stdout_chunks),
            stderr="".join(self._stderr_chunks),
            timed_out=self._timed_out,
            cancelled=cancel_reason is not None,
            cancel_reason=cancel_reason,
            reaped=returncode is not None,
            pipes_drained=pipes_drained,
            processes_remaining=(
                0
                if self._group_absent_observed and self._root_ownership != "lost"
                else None
            ),
        )

    def kill(self) -> None:
        with self._request_lock:
            if self._finished:
                return
            self._force_requested = True
        self._request_event.set()

    def cancel(self, reason: str) -> None:
        with self._request_lock:
            if self._finished:
                return
            if self._cancel_reason is None:
                self._cancel_reason = reason
        self._request_event.set()

    def _wait_root_slice(self, timeout: float) -> bool:
        """Wait briefly, retaining a POSIX ownership anchor until the final group probe."""
        assert self._process is not None
        if self._root_ownership == "lost":
            return True

        observation = self._observe_root_without_reaping()
        if observation == "exited":
            return self._reap_observed_root()
        if observation == "lost":
            return True
        if observation == "running":
            self._request_event.wait(timeout)
            self._request_event.clear()
            return False

        try:
            self._process.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            return False
        except (ChildProcessError, OSError):
            self._lose_root_ownership()
            return True

    def _observe_root_without_reaping(self) -> str:
        if self._root_ownership == "lost":
            return "lost"
        if self._waitid_state == "unsupported":
            return "unsupported"

        process = self._process
        assert process is not None
        pid = getattr(process, "pid", None)
        required_attributes = ("waitid", "P_PID", "WEXITED", "WNOHANG", "WNOWAIT")
        if (
            os.name != "posix"
            or not isinstance(pid, int)
            or not all(hasattr(os, name) for name in required_attributes)
        ):
            self._waitid_state = "unsupported"
            return "unsupported"

        try:
            exited = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        except ChildProcessError:
            self._lose_root_ownership()
            return "lost"
        except OSError as exc:
            if exc.errno in WAITID_UNSUPPORTED_ERRNOS:
                self._waitid_state = "unsupported"
                return "unsupported"
            self._lose_root_ownership()
            return "lost"

        self._waitid_state = "usable"
        return "exited" if exited is not None else "running"

    def _reap_observed_root(self) -> bool:
        assert self._process is not None
        # WNOWAIT keeps the root as the ownership anchor through this final group probe.
        self._group_exists()
        try:
            self._process.wait(timeout=0)
        except (ChildProcessError, OSError, subprocess.TimeoutExpired):
            self._lose_root_ownership()
        return True

    def _preflight_signal_ownership(self) -> bool:
        observation = self._observe_root_without_reaping()
        if observation == "running":
            return True
        if observation == "exited":
            self._reap_observed_root()
            return False
        if observation == "lost":
            return False

        assert self._process is not None
        try:
            self._process.wait(timeout=0)
        except subprocess.TimeoutExpired:
            return True
        except (ChildProcessError, OSError):
            self._lose_root_ownership()
            return False
        return False

    def _lose_root_ownership(self) -> None:
        self._root_ownership = "lost"
        self._process_group = None

    def _signal_owned_process(self, *, force: bool) -> bool:
        assert self._process is not None
        if not self._preflight_signal_ownership():
            return False

        group_exists = self._group_exists()
        if group_exists is True:
            signal_name = "SIGKILL" if force else "SIGTERM"
            group_signal = getattr(signal, signal_name, None)
            if group_signal is not None:
                self._signal_group(group_signal)
                return True

        # Unknown or unavailable group signalling falls back to the owned root handle.
        action = self._process.kill if force else self._process.terminate
        with suppress(ProcessLookupError, PermissionError, ValueError):
            action()
        return True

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
