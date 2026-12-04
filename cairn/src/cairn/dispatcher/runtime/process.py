from __future__ import annotations

from contextlib import suppress
from dataclasses import dataclass, field
import logging
import threading
import time
from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable

from docker.errors import APIError, DockerException
from docker.models.containers import Container

from cairn.dispatcher.runtime.cli_output import CliOutputOverflow, CliStreamCapture

LOG = logging.getLogger(__name__)
EXEC_KILL_JOIN_TIMEOUT_SECONDS = 5.0


@dataclass(slots=True)
class ProcessResult:
    """Process output plus conservative root, stream, and child-cleanup observations."""

    returncode: int
    stdout: str
    stderr: str
    timed_out: bool = False
    cancelled: bool = False
    cancel_reason: str | None = None
    reaped: bool = False
    pipes_drained: bool = False
    processes_remaining: int | None = None
    cleanup_supervisor_id: str | None = None
    cleanup_evidence_sha256: str | None = None
    stdout_overflow: CliOutputOverflow | None = field(default=None, repr=False)
    stderr_overflow: CliOutputOverflow | None = field(default=None, repr=False)
    # The Docker Stop helper can still be waiting for exec_start to return.
    docker_stop_pending: bool = False

    @property
    def stdout_truncated(self) -> bool:
        return self.stdout_overflow is not None

    @property
    def stderr_truncated(self) -> bool:
        return self.stderr_overflow is not None

    @property
    def retained_response_stdout(self) -> str:
        return self.stdout if self.stdout_overflow is None else self.stdout_overflow.response

    @property
    def stdout_response_error(self) -> str | None:
        return self.stdout_overflow.response_error if self.stdout_overflow is not None else None

    def stdout_for_response(self) -> str:
        if self.stdout_response_error is not None:
            raise ValueError(f"CLI response unavailable: {self.stdout_response_error}")
        return self.retained_response_stdout

    def stdout_for_session(self) -> str:
        if self.stdout_overflow is None:
            return self.stdout
        return self.stdout_overflow.session_stdout or self.stdout_overflow.response


class ProcessStartRejected(RuntimeError):
    """Raised when admission or a latched stop prevents target process launch."""


class ProcessPreLaunchError(RuntimeError):
    """Raised only when containment proves the target process never started."""


@runtime_checkable
class ExecProcess(Protocol):
    """A worker process, regardless of whether it runs inside a container or on the host.

    Container mode uses ManagedProcess; local mode uses LocalProcess. Both expose this
    surface so the task runners, heartbeat lease and cancellation stay backend-agnostic.
    """

    def start(self, admission: Callable[[], bool] | None = None) -> None: ...

    def communicate(self, timeout: float | None) -> ProcessResult: ...

    def kill(self) -> None: ...

    def cancel(self, reason: str) -> None: ...


class ManagedProcess:
    def __init__(self, container: Container, command: list[str], env: dict[str, str]):
        self.command = command
        self.env = env
        self._container = container
        self._api = container.client.api
        self._exec_id: str | None = None
        self._exec_start_attempted = False
        self._reader: threading.Thread | None = None
        self._stdout = CliStreamCapture(response=True)
        self._stderr = CliStreamCapture()
        self._returncode: int | None = None
        self._returncode_observed = False
        self._streams_drained = False
        self._timed_out = False
        self._cancel_reason: str | None = None
        self._read_error: str | None = None
        self._request_lock = threading.Lock()
        self._state_changed = threading.Condition()
        self._reader_done = False
        self._phase_interrupted = False
        self._stop_deadline: float | None = None
        self._stopper: threading.Thread | None = None

    def capture_pi_cli_response(self) -> None:
        self._stdout.use_pi_jsonl()

    def start(self, admission: Callable[[], bool] | None = None) -> None:
        if admission is not None and not admission():
            raise ProcessStartRejected("worker process admission rejected")
        # exec_create only prepares the handle; the reader owns the start request.
        with self._request_lock:
            with self._state_changed:
                if self._stop_deadline is not None:
                    raise ProcessStartRejected("worker process start was cancelled")
            exec_info = self._api.exec_create(
                self._container.id,
                self.command,
                stdout=True,
                stderr=True,
                stdin=False,
                tty=False,
                environment=self.env,
            )
            self._exec_id = exec_info["Id"]
        self._reader = threading.Thread(target=self._run_reader, daemon=True)
        self._reader.start()

    def _run_reader(self) -> None:
        try:
            self._read_stream()
        finally:
            with self._state_changed:
                self._reader_done = True
                self._state_changed.notify_all()

    def communicate(self, timeout: float | None) -> ProcessResult:
        assert self._reader is not None
        with self._state_changed:
            phase_ended = self._state_changed.wait_for(
                lambda: self._reader_done or self._phase_interrupted, timeout=timeout,
            )
            deadline = self._stop_deadline
        if not phase_ended:
            self._timed_out = True
            deadline = self._request_stop(None, interrupt_phase=False)
        with self._state_changed:
            if deadline is not None and not self._state_changed.wait_for(
                lambda: self._reader_done, timeout=max(0.0, deadline - time.monotonic()),
            ):
                self._timed_out = True
            docker_stop_pending = self._stopper is not None and self._stopper.is_alive()
            cancel_reason = self._cancel_reason
            settled = not docker_stop_pending and self._reader_done
        drained = settled and self._streams_drained
        returncode = self._returncode if settled else None
        stdout, stdout_overflow = self._stdout.finish(complete=drained)
        stderr, stderr_overflow = self._stderr.finish(complete=drained, fallback=self._read_error)
        return ProcessResult(
            returncode=returncode if returncode is not None else (137 if self._timed_out else 1),
            stdout=stdout,
            stderr=stderr,
            stdout_overflow=stdout_overflow,
            stderr_overflow=stderr_overflow,
            timed_out=self._timed_out,
            cancelled=cancel_reason is not None,
            cancel_reason=cancel_reason,
            reaped=settled and self._returncode_observed,
            pipes_drained=drained,
            processes_remaining=None,
            docker_stop_pending=docker_stop_pending,
        )

    def kill(self) -> None:
        self._request_stop(None)

    def cancel(self, reason: str) -> None:
        self._request_stop(reason)

    def _request_stop(self, reason: str | None, *, interrupt_phase: bool = True) -> float:
        # Latch the launch veto without waiting for Docker. Every Stop waiter
        # and the stream reader share the first request's cleanup deadline.
        with self._state_changed:
            if self._stop_deadline is None:
                self._stop_deadline = time.monotonic() + EXEC_KILL_JOIN_TIMEOUT_SECONDS
            # A phase timing out has already ended its own wait. Only an external
            # Stop interrupts a caller waiting to observe the reader.
            if interrupt_phase:
                self._phase_interrupted = True
                self._state_changed.notify_all()
            deadline = self._stop_deadline
            if self._cancel_reason is None:
                self._cancel_reason = reason
            if not self._exec_start_attempted:
                return deadline
            if self._stopper is None or not self._stopper.is_alive():
                self._stopper = threading.Thread(target=self._stop_started_exec, daemon=True)
                self._stopper.start()
            stopper = self._stopper
        stopper.join(timeout=max(0.0, deadline - time.monotonic()))
        return deadline

    def _stop_started_exec(self) -> None:
        # Do not inspect before the winning start RPC returns. If a caller's
        # wait expires, this thread can still attempt Stop after Docker responds.
        with self._request_lock:
            exec_id = self._exec_id
            assert exec_id is not None
        try:
            details = self._api.exec_inspect(exec_id)
        except DockerException as exc:
            LOG.warning("failed to inspect exec before kill exec_id=%s error=%s", exec_id, exc)
            return
        if not details.get("Running"):
            return
        pid = details.get("Pid")
        if not pid:
            LOG.warning("container exec missing pid for kill exec_id=%s", exec_id)
            return
        self._kill_pid(int(pid))

    def _read_stream(self) -> None:
        assert self._exec_id is not None
        stream: Any | None = None
        try:
            with self._request_lock:
                with self._state_changed:
                    if self._stop_deadline is not None:
                        return
                    # A lost response is not proof that Docker did not start the target.
                    self._exec_start_attempted = True
                stream = self._api.exec_start(
                    self._exec_id,
                    detach=False,
                    tty=False,
                    stream=True,
                    demux=True,
                )
            for chunk in stream:
                stdout, stderr = self._split_chunk(chunk)
                if stdout:
                    self._stdout.append(stdout)
                if stderr:
                    self._stderr.append(stderr)
            self._streams_drained = True
        except DockerException as exc:
            self._read_error = str(exc)
        finally:
            self._close_stream(stream)
            self._returncode, self._returncode_observed = self._resolve_exit_code()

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

    def _resolve_exit_code(self) -> tuple[int, bool]:
        if not self._exec_start_attempted:
            # A prepared handle has no target exit to observe.
            return (137 if self._timed_out else 1), False
        assert self._exec_id is not None
        deadline = time.monotonic() + EXEC_KILL_JOIN_TIMEOUT_SECONDS
        while True:
            try:
                details = self._api.exec_inspect(self._exec_id)
            except DockerException as exc:
                if self._read_error is None:
                    self._read_error = str(exc)
                return (137 if self._timed_out else 1), False
            exit_code = details.get("ExitCode")
            if exit_code is not None:
                return int(exit_code), True
            if time.monotonic() >= deadline:
                return (137 if self._timed_out else 1), False
            time.sleep(0.1)

    def _kill_pid(self, pid: int) -> None:
        last_error: str | None = None
        for command in (
            ["kill", "-KILL", str(pid)],
            ["/bin/sh", "-lc", f"kill -KILL {pid}"],
            ["sh", "-lc", f"kill -KILL {pid}"],
        ):
            try:
                result = self._container.exec_run(command, stdout=False, stderr=False)
            except APIError as exc:
                last_error = str(exc)
                continue
            exit_code = result.exit_code if hasattr(result, "exit_code") else None
            if exit_code in (None, 0, 1):
                return
        if last_error is not None:
            LOG.warning("failed to kill container exec pid=%s container=%s error=%s", pid, self._container.name, last_error)

    @staticmethod
    def _split_chunk(chunk: Any) -> tuple[bytes | str | None, bytes | str | None]:
        return chunk if isinstance(chunk, tuple) else (chunk, None)
