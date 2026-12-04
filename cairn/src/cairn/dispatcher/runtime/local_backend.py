from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import importlib.util
import logging
import os
import shutil
import sys
import tempfile
from pathlib import Path

from cairn.dispatcher.config import LocalConfig
from cairn.dispatcher.runtime.fs import (
    restrict_private_directory,
    restrict_private_file_descriptor,
)
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.runtime_terminal import CleanupAttempt

LOG = logging.getLogger(__name__)

_WORKER_CONTROL_ENV = frozenset(
    {
        "CAIRN_INTERNAL_TOKEN",
        "CAIRN_DISPATCHER_INTERNAL_API",
        "CAIRN_DISPATCHER_INTERNAL_HOST",
        "CAIRN_DISPATCHER_INTERNAL_PORT",
        "CAIRN_DISPATCHER_INTERNAL_TOKEN",
        "CAIRN_DISPATCHER_INTERNAL_URL",
    },
)


def resolve_local_cli_command(
    command: tuple[str, ...], *, search_path: str | None,
) -> tuple[str, ...] | None:
    """Resolve a host CLI prefix without launching it."""
    if search_path is not None and any(
        not entry or not Path(entry).is_absolute()
        for entry in search_path.split(os.pathsep)
    ):
        return None
    executable = command[0]
    if os.path.dirname(executable) and not Path(executable).is_absolute():
        return None
    # Multi-part prefixes are supported only as an interpreter plus one
    # host-absolute entry-point file. Module names, -m/-e forms, and
    # relative arguments can change meaning when the later worker cwd is a
    # checkout.
    if len(command) > 2 or (
        len(command) == 2 and not Path(command[1]).is_absolute()
    ):
        return None
    resolved_arguments = tuple(
        os.path.realpath(argument) for argument in command[1:]
    )
    if resolved_arguments and not os.path.isfile(resolved_arguments[0]):
        return None
    path = shutil.which(executable, path=search_path)
    if path is None:
        return None
    return (os.path.realpath(path), *resolved_arguments)


class LocalBackend:
    """Runs workers directly on the dispatcher host instead of in per-project containers.

    Each project gets an isolated working directory under ``workspace_root`` (defaulting
    to the directory the dispatcher was started in). Worker processes inherit the host
    environment plus the configured worker environment. A CLI may therefore use its
    host login or explicit worker provider settings. There are no containers to build
    or tear down, so the container-lifecycle methods are inert.
    """

    @staticmethod
    def environment_summary() -> dict:
        return {
            "python": sys.executable,
            "modules": {name: importlib.util.find_spec(name) is not None for name in ("PIL", "Crypto")},
            "optional_modules": {name: importlib.util.find_spec(name) is not None for name in ("jwt", "aiohttp", "numpy", "scipy", "pyDes")},
            "optional_commands": {name: shutil.which(name) is not None for name in ("convert", "magick")},
        }

    def __init__(
        self, config: LocalConfig, *, supervisor_root: Path | None = None,
        shutdown_grace_seconds: float | None = None,
    ):
        self._config = config
        self._shutdown_grace_seconds = shutdown_grace_seconds
        root = config.workspace_root
        self._root = Path(root).expanduser() if root else Path.cwd()
        private_root = config.private_root
        self._private_root = (
            Path(private_root).expanduser()
            if private_root
            else self._root / ".cairn-private"
        )
        self._private_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        restrict_private_directory(self._private_root)
        self._linux_supervisor_store = (
            LinuxSupervisorStore(supervisor_root or self._private_root / "linux-supervision")
            if sys.platform.startswith("linux") else None
        )

    @property
    def workspace_root(self) -> Path:
        return self._root

    @property
    def private_root(self) -> Path:
        return self._private_root

    @property
    def linux_supervisor_store(self) -> LinuxSupervisorStore | None:
        return self._linux_supervisor_store

    def close(self) -> None:
        return None

    def container_name(self, project_id: str) -> str:
        return str(self._project_dir(project_id))

    def ensure_running(self, project_id: str) -> str:
        project_dir = self._project_dir(project_id)
        project_dir.mkdir(parents=True, exist_ok=True)
        LOG.debug("local project workdir ready project=%s dir=%s", project_id, project_dir)
        return str(project_dir)

    @staticmethod
    def worker_environment(env: dict[str, str] | None = None) -> dict[str, str]:
        merged_env = {**os.environ, **(env or {})}
        for name in _WORKER_CONTROL_ENV:
            merged_env.pop(name, None)
        merged_env.setdefault("CAIRN_PYTHON", sys.executable)
        return merged_env

    def build_exec_process(
        self,
        container_name: str,
        env: dict[str, str],
        command: list[str],
        timeout_seconds: int | None = None,
        kill_after_seconds: int = 5,
        cleanup_attempt: CleanupAttempt | None = None,
    ) -> LocalProcess:
        supervised = cleanup_attempt is not None
        return LocalProcess(
            command,
            cwd=container_name,
            env=self.worker_environment(env),
            timeout_seconds=timeout_seconds,
            term_grace_seconds=kill_after_seconds,
            shutdown_grace_seconds=self._shutdown_grace_seconds,
            cleanup_attempt=cleanup_attempt if supervised else None,
            linux_supervisor_store=(
                self._linux_supervisor_store if supervised else None
            ),
            dispatcher_reap=self._config.cleanup_resolution == "dispatcher_reap",
        )

    def write_text_file(self, container_name: str, path: str, content: str) -> None:
        target = Path(path)
        if not target.is_absolute():
            raise ValueError(f"local file path must be absolute: {path}")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    @contextmanager
    def _stage_private_text(
        self,
        content: str,
        *,
        prefix: str,
        filename: str,
    ) -> Iterator[str]:
        directory = Path(tempfile.mkdtemp(prefix=prefix, dir=self._private_root))
        target = directory / filename
        try:
            restrict_private_directory(directory)
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
            descriptor = os.open(target, flags, 0o600)
            try:
                restrict_private_file_descriptor(descriptor)
                with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as handle:
                    handle.write(content)
                    handle.flush()
                    os.fsync(handle.fileno())
            finally:
                os.close(descriptor)
            yield str(target)
        finally:
            if directory.exists():
                shutil.rmtree(directory)

    @contextmanager
    def stage_worker_prompt(self, content: str) -> Iterator[str]:
        """Stage one private prompt so local CLIs avoid OS command-line limits."""
        with self._stage_private_text(
            content,
            prefix="worker-prompt-",
            filename="prompt.md",
        ) as path:
            yield path

    @contextmanager
    def stage_graph_snapshot(self, content: str, *, phase: str) -> Iterator[str]:
        """Stage one graph snapshot and remove it when that process attempt ends."""
        safe_phase = "".join(character for character in phase if character.isalnum() or character == "-")
        with self._stage_private_text(
            content,
            prefix=f"graph-{safe_phase or 'worker'}-",
            filename="graph.yaml",
        ) as path:
            yield path

    def needs_completed_cleanup(self, project_id: str) -> bool:
        return self._config.completed_action == "remove" and self._project_dir(project_id).exists()

    def needs_stopped_cleanup(self, project_id: str) -> bool:
        return False

    def cleanup_completed(self, project_id: str) -> bool:
        if self._config.completed_action == "remove":
            project_dir = self._project_dir(project_id)
            LOG.info("removing completed project workdir project=%s dir=%s", project_id, project_dir)
            shutil.rmtree(project_dir, ignore_errors=True)
        return True

    def cleanup_stopped(self, project_id: str) -> bool:
        return True

    def managed_container_names(self) -> list[str]:
        return []

    def _project_dir(self, project_id: str) -> Path:
        return self._root / project_id.replace("/", "-")
