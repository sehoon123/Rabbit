from __future__ import annotations

import abc
import inspect
import re
import uuid
from collections.abc import Callable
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
    session_dir: str | None = None


def invoke_driver_build(
    build_fn: Callable[..., DriverResult],
    worker: WorkerConfig,
    prompt: str,
    session: str | None,
    *,
    project_id: str | None = None,
    execution_id: str | None = None,
    session_root: str | None = None,
) -> DriverResult:
    """Invoke a driver build_* method, passing execution scope kwargs only if accepted."""
    if project_id is None and execution_id is None and session_root is None:
        return build_fn(worker, prompt, session)
    try:
        params = inspect.signature(build_fn).parameters
    except (TypeError, ValueError):
        return build_fn(worker, prompt, session)
    accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs: dict[str, str | None] = {}
    if project_id is not None and (accepts_var_kw or "project_id" in params):
        kwargs["project_id"] = project_id
    if execution_id is not None and (accepts_var_kw or "execution_id" in params):
        kwargs["execution_id"] = execution_id
    if session_root is not None and (accepts_var_kw or "session_root" in params):
        kwargs["session_root"] = session_root
    return build_fn(worker, prompt, session, **kwargs)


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
    def build_execute(
        self,
        worker: WorkerConfig,
        prompt: str,
        session: str | None,
        *,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> DriverResult:
        raise NotImplementedError

    def build_decide(
        self,
        worker: WorkerConfig,
        prompt: str,
        session: str | None,
        *,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> DriverResult:
        """Build a graph-only run. Drivers should remove world-mutating tools."""
        return invoke_driver_build(
            self.build_execute,
            worker,
            prompt,
            session,
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )

    def build_finalize(
        self,
        worker: WorkerConfig,
        prompt: str,
        session: str | None,
        *,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> DriverResult:
        """Build a tool-free synthesis/repair run on an existing session."""
        return invoke_driver_build(
            self.build_decide,
            worker,
            prompt,
            session,
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )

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
