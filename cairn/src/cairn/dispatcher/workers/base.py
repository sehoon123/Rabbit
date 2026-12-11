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
    stdin: str | None = None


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

    def build_format_repair(
        self, worker: WorkerConfig, prompt: str, session: str | None,
    ) -> DriverResult | None:
        """Build a format-only run, or return None when the driver cannot do so safely."""
        return None

    def extract_session(self, session: str | None, stdout: str, stderr: str) -> str | None:
        return session

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout

    def extract_response_text_with_stop_reason(
        self, stdout: str, stderr: str,
    ) -> tuple[str, str | None]:
        """Return response text and a stop reason, preserving legacy extraction by default."""
        return self.extract_response_text(stdout, stderr), None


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
