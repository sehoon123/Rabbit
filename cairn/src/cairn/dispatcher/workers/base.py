from __future__ import annotations

import abc
import re
import uuid
from dataclasses import dataclass
from typing import Callable

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.workers.health import HealthResult


@dataclass(slots=True)
class DriverResult:
    argv: list[str]
    session: str | None = None


@dataclass(slots=True)
class WorkerProcessState:
    env: dict[str, str]
    cleanup_callback: Callable[[], None] | None = None

    def cleanup(self) -> None:
        if self.cleanup_callback is not None:
            self.cleanup_callback()


class WorkerDriver(abc.ABC):
    type_name: str

    def supports_conclude(self) -> bool:
        return True

    def local_binary(self, worker: WorkerConfig | None = None) -> str | None:
        """Executable this driver invokes in local mode, checked on PATH at startup.

        None means the driver has no host binary to verify (or is not used locally).
        """
        return None

    def local_probe_prefix(self, worker: WorkerConfig) -> tuple[str, ...] | None:
        """Return the exact command prefix whose ``--help`` path must work."""
        binary = self.local_binary(worker)
        return (binary,) if binary else None

    def prepare_process_state(self, worker: WorkerConfig) -> WorkerProcessState:
        """Return environment and an attempt-owned transient-state cleanup."""
        return WorkerProcessState(env={})

    def prepare_session(self) -> str | None:
        return None

    def candidate_model_id(self, worker: WorkerConfig) -> str | None:
        """Return only the model label this adapter actually passes for this run."""
        return None

    @abc.abstractmethod
    def check_health(self, worker: WorkerConfig, *, timeout: float) -> HealthResult:
        """Verify this worker's LLM config is usable, in-process (no container, no curl)."""
        raise NotImplementedError

    def describe_health(self, worker: WorkerConfig) -> str:
        return "in-process API ping"

    @abc.abstractmethod
    def build_execute(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        raise NotImplementedError

    def build_decide(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        """Build a graph-only run. Drivers should remove world-mutating tools."""
        return self.build_execute(worker, prompt, session)

    @abc.abstractmethod
    def build_conclude(self, worker: WorkerConfig, prompt: str, session: str) -> list[str]:
        raise NotImplementedError

    def extract_session(self, session: str | None, stdout: str, stderr: str) -> str | None:
        return session

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


class SeedSessionDriver(WorkerDriver):
    def prepare_session(self) -> str | None:
        return str(uuid.uuid4())


class RegexSessionDriver(WorkerDriver):
    session_pattern = re.compile(r"session id:\s*([0-9a-fA-F-]+)")

    def extract_session(self, session: str | None, stdout: str, stderr: str) -> str | None:
        if session:
            return session
        match = self.session_pattern.search(stderr)
        if match:
            return match.group(1)
        return None
