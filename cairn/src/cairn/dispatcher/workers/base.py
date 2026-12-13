from __future__ import annotations

import abc
import re
import uuid
from dataclasses import dataclass

from cairn.dispatcher.config import WorkerConfig


@dataclass(slots=True)
class DriverResult:
    argv: list[str]
    session: str | None = None
    watch_dir: str | None = None
    files: dict[str, str] | None = None
    env: dict[str, str] | None = None
    stdin_text: str | None = None


class WorkerDriver(abc.ABC):
    type_name: str

    def local_binary(self, worker: WorkerConfig | None = None) -> str | None:
        """Executable this driver invokes in local mode, checked on PATH at startup.

        None means the driver has no host binary to verify (or is not used locally).
        """
        return None

    def prepare_session(self) -> str | None:
        return None

    @abc.abstractmethod
    def build_execute(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        raise NotImplementedError

    def build_decide(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        """Build a graph-only run. Drivers should remove world-mutating tools."""
        return self.build_execute(worker, prompt, session)

    def build_finalize(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        """Build a tool-free synthesis/repair run on an existing session."""
        return self.build_decide(worker, prompt, session)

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
