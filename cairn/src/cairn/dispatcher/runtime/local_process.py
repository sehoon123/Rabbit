from __future__ import annotations

import errno
import logging
import os
import signal
import subprocess
import sys
import threading
from pathlib import Path
import time
from collections.abc import Callable
from contextlib import suppress

from cairn.dispatcher.config import dispatcher_local_reap_supported
from cairn.dispatcher.runtime.cli_output import CliStreamCapture
from cairn.dispatcher.runtime.process import (
    ProcessPreLaunchError,
    ProcessResult,
    ProcessStartRejected,
)
from cairn.dispatcher.runtime.linux_supervisor import (
    LINUX_SUPERVISOR_ID,
    LinuxSupervisorHandle,
    LinuxSupervisorStore,
)
from cairn.dispatcher.runtime.runtime_terminal import (
    DISPATCHER_LOCAL_REAP_SUPERVISOR,
    CleanupAttempt,
    validate_cleanup_attempt_token,
)
from cairn.dispatcher.runtime.windows_job import WindowsJob

LOG = logging.getLogger(__name__)

READ_CHUNK_SIZE = 65536
STREAM_JOIN_TIMEOUT_SECONDS = 5.0
FORCE_KILL_REAP_TIMEOUT_SECONDS = 2.0
WAIT_SLICE_SECONDS = 0.05
WINDOWS_CREATE_NEW_PROCESS_GROUP = getattr(
    subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200,
)
WINDOWS_BOOTSTRAP_START_TOKEN = "rabbit-job-assigned"
WINDOWS_BOOTSTRAP_PATH = Path(__file__).with_name("windows_job_bootstrap.py")


def process_group_popen_options(platform_name: str) -> dict[str, object]:
    if platform_name == "nt":
        return {"creationflags": WINDOWS_CREATE_NEW_PROCESS_GROUP}
    return {"start_new_session": True}


def windows_bootstrap_command(command: list[str]) -> list[str]:
    return [sys.executable, "-I", "-S", str(WINDOWS_BOOTSTRAP_PATH), *command]


def windows_taskkill_command(system_root: str, pid: int) -> list[str]:
    return [
        str(Path(system_root) / "System32" / "taskkill.exe"),
        "/PID",
        str(pid),
        "/T",
        "/F",
    ]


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
        platform_name: str | None = None,
        cleanup_attempt: CleanupAttempt | None = None,
        linux_supervisor_store: LinuxSupervisorStore | None = None,
        *,
        shutdown_grace_seconds: float | None = None,
        dispatcher_reap: bool = False,
    ):
        if cleanup_attempt is not None:
            try:
                validate_cleanup_attempt_token(cleanup_attempt)
            except ValueError as exc:
                raise TypeError("cleanup_attempt must be a valid CleanupAttempt token") from exc
        selected_platform = platform_name or os.name
        if selected_platform == "posix" and sys.platform.startswith("linux"):
            if (cleanup_attempt is None) != (linux_supervisor_store is None):
                raise TypeError(
                    "Linux cleanup attempt and supervisor store must be supplied together"
                )
            if linux_supervisor_store is not None and not all(
                callable(getattr(linux_supervisor_store, method, None))
                for method in ("spec", "launch")
            ):
                raise TypeError(
                    "linux_supervisor_store must implement spec() and launch()"
                )
        self.command = command
        self.env = env
        self._cwd = cwd
        self._timeout_seconds = timeout_seconds
        self._term_grace = max(1.0, float(term_grace_seconds))
        self._shutdown_grace_seconds = shutdown_grace_seconds
        self._platform_name = selected_platform
        self._dispatcher_reap = (
            dispatcher_reap and selected_platform == "posix" and dispatcher_local_reap_supported()
        )
        self._dispatcher_reaped_root = False
        self._cleanup_attempt = cleanup_attempt
        self._linux_supervisor_store = linux_supervisor_store
        self._linux_handle: LinuxSupervisorHandle | None = None
        self._linux_complete = False
        self._uses_linux_supervisor = bool(
            self._platform_name == "posix" and sys.platform.startswith("linux")
            and cleanup_attempt is not None and linux_supervisor_store is not None
        )
        self._process: subprocess.Popen[str] | None = None
        self._windows_job: WindowsJob | None = None
        self._process_group: int | None = None
        self._waitid_state = "unknown"
        self._root_ownership = "owned"
        self._group_absent_observed = False
        self._target_released = False
        self._stdout = CliStreamCapture(response=True, normalize_newlines=True)
        self._stderr = CliStreamCapture(normalize_newlines=True)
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

    def capture_pi_cli_response(self) -> None:
        self._stdout.use_pi_jsonl()

    def start(self, admission: Callable[[], bool] | None = None) -> None:
        with self._request_lock:
            if self._cancel_reason is not None or self._force_requested:
                raise ProcessStartRejected("worker process start was cancelled")

        if self._platform_name == "nt":
            try:
                self._windows_job = WindowsJob.create_kill_on_close()
            except OSError as exc:
                raise ProcessPreLaunchError(
                    "Windows Job Object containment is required before worker launch"
                ) from exc
            popen_command = windows_bootstrap_command(self.command)
        elif self._uses_linux_supervisor:
            assert self._cleanup_attempt is not None
            assert self._linux_supervisor_store is not None
            try:
                spec = self._linux_supervisor_store.spec(
                    self._cleanup_attempt.attempt_id,
                    self._cleanup_attempt.owner_digest,
                    self._term_grace,
                )
                self._linux_handle = self._linux_supervisor_store.launch(
                    spec, self.command, cwd=self._cwd, env=self.env,
                    stdin=subprocess.DEVNULL, text=True,
                )
                self._process = self._linux_handle.process
            except Exception as exc:
                raise ProcessPreLaunchError(
                    "Linux subreaper containment is required before worker launch"
                ) from exc
            try:
                if admission is not None and not admission():
                    raise ProcessStartRejected("worker process admission rejected")
                with self._request_lock:
                    if self._cancel_reason is not None or self._force_requested:
                        raise ProcessStartRejected("worker process start was cancelled")
                    # A write may release the target even when the ACK is lost.
                    self._target_released = True
                    self._linux_handle.release_start()
                self._linux_handle.wait_started(5.0)
            except ProcessStartRejected as exc:
                rejected = self._linux_handle.reject_before_start(2.0)
                if rejected is None or rejected.state != "prelaunch_rejected":
                    raise RuntimeError(
                        "Linux helper did not durably prove prelaunch rejection"
                    ) from exc
                raise
            except Exception as exc:
                record = self._linux_handle.reject_before_start(2.0)
                if record is not None and record.state == "prelaunch_rejected":
                    with self._request_lock:
                        self._target_released = False
                    raise ProcessPreLaunchError("Linux target launch was rejected") from exc
                raise RuntimeError("Linux helper failed after target launch may have begun") from exc
            popen_command = self.command
        else:
            popen_command = self.command
            if admission is not None and not admission():
                raise ProcessStartRejected("worker process admission rejected")

        try:
            if self._uses_linux_supervisor:
                pass
            elif self._platform_name == "nt":
                self._process = subprocess.Popen(
                    popen_command,
                    cwd=self._cwd,
                    env=self.env,
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    **process_group_popen_options(self._platform_name),
                )
            else:
                # Linearize POSIX spawn against cancellation/lease failure.
                with self._request_lock:
                    if self._cancel_reason is not None or self._force_requested:
                        raise ProcessStartRejected("worker process start was cancelled")
                    self._process = subprocess.Popen(
                        popen_command,
                        cwd=self._cwd,
                        env=self.env,
                        stdin=None,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        **process_group_popen_options(self._platform_name),
                    )
        except Exception as exc:
            if self._windows_job is not None:
                self._windows_job.close()
                self._windows_job = None
            if isinstance(exc, (OSError, ValueError, subprocess.SubprocessError)):
                raise ProcessPreLaunchError(
                    "process spawn failed before target launch"
                ) from exc
            raise

        if self._windows_job is not None:
            try:
                self._windows_job.assign(self._process)
            except OSError as exc:
                self._abort_windows_bootstrap()
                raise ProcessPreLaunchError(
                    "Windows Job assignment failed before worker launch"
                ) from exc

        if self._platform_name == "nt":
            try:
                if admission is not None and not admission():
                    raise ProcessStartRejected("worker process admission rejected")
                # The token release and stop requests share this lock. If Stop wins,
                # the target is never released; if release wins, launch was admitted
                # before that Stop became known to this process.
                with self._request_lock:
                    if self._cancel_reason is not None or self._force_requested:
                        raise ProcessStartRejected("worker process start was cancelled")
                    assert self._process.stdin is not None
                    # From this point a partial write can start the real target;
                    # transient credentials stay until Job emptiness is observed.
                    self._target_released = True
                    self._process.stdin.write(WINDOWS_BOOTSTRAP_START_TOKEN + "\n")
                    self._process.stdin.flush()
                    self._process.stdin.close()
                    self._process.stdin = None
            except ProcessStartRejected:
                self._abort_windows_bootstrap()
                raise
            except (BrokenPipeError, OSError, ValueError) as exc:
                self._abort_windows_bootstrap()
                raise RuntimeError("Windows worker bootstrap failed before target launch") from exc
            except Exception:
                self._abort_windows_bootstrap()
                raise
        if (self._platform_name == "posix" and not self._uses_linux_supervisor
                and self._process.pid != os.getpgrp()):
            # start_new_session makes the child PID its stable, dispatcher-independent PGID.
            self._process_group = self._process.pid
        try:
            self._stdout_thread = threading.Thread(
                target=self._drain,
                args=(self._process.stdout, self._stdout, "stdout"),
                daemon=True,
            )
            self._stderr_thread = threading.Thread(
                target=self._drain,
                args=(self._process.stderr, self._stderr, "stderr"),
                daemon=True,
            )
            self._stdout_thread.start()
            self._stderr_thread.start()
        except Exception:
            if self._platform_name == "nt":
                self._abort_windows_bootstrap()
            raise

    def _abort_windows_bootstrap(self) -> None:
        job = self._windows_job
        self._windows_job = None
        if job is not None:
            with suppress(OSError):
                job.terminate()
            wait_empty = getattr(job, "wait_empty", None)
            if callable(wait_empty):
                with suppress(OSError, TypeError):
                    if wait_empty(FORCE_KILL_REAP_TIMEOUT_SECONDS):
                        self._group_absent_observed = True
            job.close()
        process = self._process
        if process is None:
            return
        with suppress(OSError):
            process.kill()
        with suppress(ChildProcessError, OSError, subprocess.TimeoutExpired):
            process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)
        for pipe in (process.stdin, process.stdout, process.stderr):
            if pipe is not None:
                with suppress(OSError, ValueError):
                    pipe.close()
        for reader in (self._stdout_thread, self._stderr_thread):
            if reader is not None and reader.is_alive():
                reader.join(timeout=STREAM_JOIN_TIMEOUT_SECONDS)

    def transient_state_cleanup_safe(self) -> bool:
        """Whether a released target has trusted platform-owned empty-scope proof."""
        with self._request_lock:
            return not self._target_released or self._group_absent_observed or self._linux_complete

    def communicate(self, timeout: float | None) -> ProcessResult:
        process = self._process
        assert process is not None
        if self._uses_linux_supervisor:
            return self._communicate_linux(timeout)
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
                cancel_reason = self._cancel_reason

            if shutdown_kind is None:
                if force_requested:
                    shutdown_kind = "kill"
                    self._signal_owned_process(force=True)
                    kill_sent = True
                    reap_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
                elif cancel_reason is not None:
                    shutdown_kind = "cancel"
                    self._signal_owned_process(force=False)
                    escalation_deadline = now + self._cancel_grace_seconds(cancel_reason)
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

        if self._platform_name == "nt":
            self._finalize_windows_tree()

        # Stop accepting requests as soon as root ownership is gone or this owner gives up.
        # Reader joins cannot extend the period in which a cached PID/PGID may be used.
        with self._request_lock:
            self._finished = True
            cancel_reason = self._cancel_reason

        pipes_drained = self._finish_readers()
        stdout, stdout_overflow = self._stdout.finish(complete=self._stdout_clean_eof)
        stderr, stderr_overflow = self._stderr.finish(complete=self._stderr_clean_eof)
        returncode = process.returncode
        return ProcessResult(
            returncode=(137 if self._timed_out else 1) if returncode is None else returncode,
            stdout=stdout,
            stderr=stderr,
            stdout_overflow=stdout_overflow,
            stderr_overflow=stderr_overflow,
            timed_out=self._timed_out,
            cancelled=cancel_reason is not None,
            cancel_reason=cancel_reason,
            reaped=returncode is not None,
            pipes_drained=pipes_drained,
            processes_remaining=(
                0
                if self._dispatcher_reaped_root
                or (self._group_absent_observed and self._root_ownership != "lost")
                else None
            ),
            cleanup_supervisor_id=(
                "windows-job-object-v1"
                if self._platform_name == "nt"
                and self._group_absent_observed
                and self._root_ownership != "lost"
                else DISPATCHER_LOCAL_REAP_SUPERVISOR if self._dispatcher_reaped_root else None
            ),
        )

    def _communicate_linux(self, timeout: float | None) -> ProcessResult:
        handle = self._linux_handle
        process = self._process
        assert handle is not None and process is not None
        with self._request_lock:
            if self._communicate_started:
                raise RuntimeError("communicate() may only be called once")
            self._communicate_started = True
        wait_for = float(self._timeout_seconds) if self._timeout_seconds is not None else timeout
        wait_deadline = None if wait_for is None else time.monotonic() + wait_for
        terminate_sent = False
        kill_sent = False
        escalation_deadline: float | None = None
        give_up_deadline: float | None = None
        while True:
            with self._request_lock:
                force_requested = self._force_requested
                cancel_reason = self._cancel_reason
            now = time.monotonic()
            if force_requested and not kill_sent:
                handle.request_kill("force")
                kill_sent = True
                give_up_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
            elif cancel_reason is not None and not terminate_sent:
                grace = self._cancel_grace_seconds(cancel_reason)
                if cancel_reason == "dispatcher_shutdown" and self._shutdown_grace_seconds is not None:
                    handle.request_terminate("cancel", shutdown_grace_seconds=grace)
                else:
                    handle.request_terminate("cancel")
                terminate_sent = True
                escalation_deadline = now + grace
            elif wait_deadline is not None and now >= wait_deadline and not terminate_sent:
                self._timed_out = True
                handle.request_terminate("timeout")
                terminate_sent = True
                escalation_deadline = now + self._term_grace
            elif terminate_sent and not kill_sent and escalation_deadline is not None and now >= escalation_deadline:
                handle.request_kill("force")
                kill_sent = True
                give_up_deadline = now + FORCE_KILL_REAP_TIMEOUT_SECONDS
            if give_up_deadline is not None and now >= give_up_deadline:
                break
            if process.poll() is not None:
                break
            self._request_event.wait(WAIT_SLICE_SECONDS)
            self._request_event.clear()
        record = handle.wait_record(FORCE_KILL_REAP_TIMEOUT_SECONDS)
        handle.close()
        with suppress(subprocess.TimeoutExpired, OSError):
            process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)
        with self._request_lock:
            self._finished = True
            cancel_reason = self._cancel_reason
        pipes_drained = self._finish_readers()
        stdout, stdout_overflow = self._stdout.finish(complete=self._stdout_clean_eof)
        stderr, stderr_overflow = self._stderr.finish(complete=self._stderr_clean_eof)
        complete = bool(record is not None and record.proves_empty())
        self._linux_complete = complete
        self._group_absent_observed = complete
        returncode = (
            record.target_returncode
            if complete and record is not None and record.target_returncode is not None
            else 137 if self._timed_out else 1
        )
        return ProcessResult(
            returncode=returncode,
            stdout=stdout,
            stderr=stderr,
            stdout_overflow=stdout_overflow,
            stderr_overflow=stderr_overflow,
            timed_out=self._timed_out,
            cancelled=cancel_reason is not None,
            cancel_reason=cancel_reason,
            reaped=bool(complete and record is not None and record.root_reaped),
            pipes_drained=pipes_drained,
            processes_remaining=0 if complete else None,
            cleanup_supervisor_id=LINUX_SUPERVISOR_ID if complete else None,
            cleanup_evidence_sha256=(
                record.evidence_sha256 if complete and record is not None else None
            ),
        )

    def kill(self) -> None:
        with self._request_lock:
            if self._finished:
                return
            self._force_requested = True
        self._request_event.set()

    def _cancel_grace_seconds(self, reason: str) -> float:
        if reason == "dispatcher_shutdown" and self._shutdown_grace_seconds is not None:
            return self._shutdown_grace_seconds
        return self._term_grace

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
        if self._dispatcher_reap:
            if self._poll_dispatcher_reap():
                return True
            self._request_event.wait(timeout)
            self._request_event.clear()
            return False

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
            self._platform_name != "posix"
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

    def _poll_dispatcher_reap(self) -> bool:
        """Observe the wait status itself; Popen.wait may mask ECHILD as exit 0."""
        process = self._process
        assert process is not None
        if process.returncode is not None or self._root_ownership == "lost":
            return True
        try:
            pid, status = os.waitpid(process.pid, os.WNOHANG)
        except (ChildProcessError, OSError):
            self._lose_root_ownership()
            return True
        if pid != process.pid:
            return False
        process.returncode = os.waitstatus_to_exitcode(status)
        self._dispatcher_reaped_root = True
        return True

    def _preflight_signal_ownership(self) -> bool:
        if self._dispatcher_reap:
            return not self._poll_dispatcher_reap()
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

        if self._platform_name == "nt":
            return self._signal_windows_tree(force=force)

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

    def _signal_windows_tree(self, *, force: bool) -> bool:
        assert self._process is not None
        if not force:
            ctrl_break = getattr(signal, "CTRL_BREAK_EVENT", None)
            if ctrl_break is not None:
                with suppress(ProcessLookupError, PermissionError, ValueError, OSError):
                    self._process.send_signal(ctrl_break)
                    return True
            with suppress(ProcessLookupError, PermissionError, ValueError, OSError):
                self._process.terminate()
                return True
            return False

        if self._windows_job is not None:
            try:
                self._windows_job.terminate()
                return True
            except OSError as exc:
                LOG.warning("Windows Job termination failed; using taskkill fallback: %s", exc)
        if self._taskkill_windows_tree():
            return True
        with suppress(ProcessLookupError, PermissionError, ValueError, OSError):
            self._process.kill()
            return True
        return False

    def _taskkill_windows_tree(self) -> bool:
        assert self._process is not None
        system_root = self.env.get("SystemRoot") or os.environ.get("SystemRoot")
        if not system_root:
            return False
        command = windows_taskkill_command(system_root, self._process.pid)
        try:
            completed = subprocess.run(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
                shell=False,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        # taskkill success records an attempted tree kill, not observed Job
        # emptiness. Credential cleanup remains gated on Windows Job state.
        return completed.returncode == 0

    def _finalize_windows_tree(self) -> None:
        job = self._windows_job
        self._windows_job = None
        if job is None:
            return
        try:
            count = job.active_process_count()
            if count is None or count > 0:
                try:
                    job.terminate()
                except OSError as exc:
                    LOG.warning("Windows Job final termination failed: %s", exc)
            if job.wait_empty(FORCE_KILL_REAP_TIMEOUT_SECONDS):
                self._group_absent_observed = True
            if self._process is not None and self._process.returncode is None:
                with suppress(ChildProcessError, OSError, subprocess.TimeoutExpired):
                    self._process.wait(timeout=FORCE_KILL_REAP_TIMEOUT_SECONDS)
        finally:
            # Kill-on-close is the final kernel-owned safety net.
            job.close()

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

    def _drain(self, pipe, sink: CliStreamCapture, stream_name: str) -> None:
        clean_eof = False
        # Capture raw bytes before decoding or universal newline translation.
        raw_pipe = getattr(pipe, "buffer", pipe)
        try:
            while True:
                chunk = raw_pipe.read(READ_CHUNK_SIZE)
                if not chunk:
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
