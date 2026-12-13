from __future__ import annotations

import importlib.util
import logging
import os
import shutil
import sys
from collections.abc import Callable
from pathlib import Path

from cairn.dispatcher.config import LocalConfig
from cairn.dispatcher.runtime.local_process import LocalProcess

LOG = logging.getLogger(__name__)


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

    def __init__(self, config: LocalConfig):
        self._config = config
        root = config.workspace_root
        self._root = Path(root).expanduser() if root else Path.cwd()

    def close(self) -> None:
        return None

    def container_name(self, project_id: str) -> str:
        return str(self._project_dir(project_id))

    def ensure_running(self, project_id: str) -> str:
        project_dir = self._project_dir(project_id)
        project_dir.mkdir(parents=True, exist_ok=True)
        LOG.debug("local project workdir ready project=%s dir=%s", project_id, project_dir)
        return str(project_dir)

    def build_exec_process(
        self,
        container_name: str,
        env: dict[str, str],
        command: list[str],
        timeout_seconds: int | None = None,
        kill_after_seconds: int = 5,
        heartbeat_callback: Callable[[], object] | None = None,
        no_progress_seconds: float | None = None,
        watch_dir: str | None = None,
        stdin_text: str | None = None,
    ) -> LocalProcess:
        merged_env = {**os.environ, **(env or {})}
        return LocalProcess(
            command,
            cwd=container_name,
            env=merged_env,
            timeout_seconds=timeout_seconds,
            term_grace_seconds=kill_after_seconds,
            heartbeat_callback=heartbeat_callback,
            no_progress_seconds=no_progress_seconds,
            watch_dir=watch_dir,
            stdin_text=stdin_text,
        )

    def workspace_file_path(self, container_name: str, relative_path: str) -> str:
        workspace = Path(container_name).resolve(strict=True)
        relative = Path(relative_path)
        if (
            not relative_path
            or relative.is_absolute()
            or bool(relative.anchor)
            or bool(relative.drive)
            or bool(relative.root)
            or not relative.parts
            or any(part in ("", ".", "..") for part in relative.parts)
        ):
            raise ValueError(f"local file path must stay inside the workspace: {relative_path}")
        return str(workspace / relative)

    def write_text_file(
        self, container_name: str, path: str, content: str, *, mode: int = 0o600,
    ) -> None:
        workspace = Path(container_name).resolve(strict=True)
        target = Path(path)
        if not target.is_absolute():
            raise ValueError(f"local file path must be absolute: {path}")
        try:
            relative = target.relative_to(workspace)
        except ValueError as exc:
            raise ValueError(f"local file path must stay inside the workspace: {path}") from exc
        if not relative.parts or ".." in relative.parts:
            raise ValueError(f"local file path must stay inside the workspace: {path}")

        if os.name != "posix":
            parent = workspace
            for part in relative.parts[:-1]:
                parent /= part
                if parent.is_symlink():
                    raise ValueError(f"local file path must not traverse a symlink: {path}")
                parent.mkdir(mode=0o755, exist_ok=True)
            if target.is_symlink():
                raise ValueError(f"local file path must not be a symlink: {path}")
            resolved_target = target.resolve(strict=False)
            try:
                resolved_target.relative_to(workspace)
            except ValueError as exc:
                raise ValueError(
                    f"local file path must stay inside the workspace: {path}"
                ) from exc
            with target.open("wb") as artifact_file:
                artifact_file.write(content.encode("utf-8"))
            return

        directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        directory_fd = os.open(workspace, directory_flags)
        try:
            for part in relative.parts[:-1]:
                try:
                    os.mkdir(part, mode=0o755, dir_fd=directory_fd)
                except FileExistsError:
                    pass
                child_fd = os.open(part, directory_flags, dir_fd=directory_fd)
                os.close(directory_fd)
                directory_fd = child_fd

            resolved_parent = target.parent.resolve(strict=True)
            try:
                resolved_parent.relative_to(workspace)
            except ValueError as exc:
                raise ValueError(
                    f"local file path must stay inside the workspace: {path}"
                ) from exc

            # 0600: in CTF mode scrub_secrets returns the text unchanged, so a
            # long description can carry a recovered credential. Keep the copy
            # readable only by the owning user.
            file_flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW
            file_fd = os.open(
                relative.name, file_flags, mode, dir_fd=directory_fd,
            )
            with os.fdopen(file_fd, "wb") as artifact_file:
                artifact_file.write(content.encode("utf-8"))
        finally:
            os.close(directory_fd)

    def needs_completed_cleanup(self, project_id: str) -> bool:
        return self._config.completed_action == "remove" and self._project_dir(project_id).exists()

    def needs_stopped_cleanup(self, project_id: str) -> bool:
        return False

    def cleanup_completed(self, project_id: str) -> bool:
        if self._config.completed_action == "remove":
            project_dir = self._project_dir(project_id)
            LOG.info("removing completed project workdir project=%s dir=%s", project_id, project_dir)
            shutil.rmtree(project_dir, ignore_errors=True)
            return not project_dir.exists()
        return True

    def cleanup_stopped(self, project_id: str) -> bool:
        return True

    def managed_container_names(self) -> list[str]:
        return []

    def _project_dir(self, project_id: str) -> Path:
        return self._root / project_id.replace("/", "-")
