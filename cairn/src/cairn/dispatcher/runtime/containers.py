from __future__ import annotations

import io
import logging
import os
from collections.abc import Callable
from pathlib import PurePosixPath
import tarfile
import threading
import uuid

import docker
from docker.errors import APIError, DockerException, NotFound
from docker.models.containers import Container

from cairn.dispatcher.config import ContainerConfig
from cairn.dispatcher.runtime.process import ManagedProcess

LOG = logging.getLogger(__name__)


class ContainerManager:
    _STARTUP_PREFIX = "cairn-startup-healthcheck-"

    def __init__(self, config: ContainerConfig):
        self._config = config
        self._client = docker.from_env()
        self._ensure_running_locks: dict[str, threading.Lock] = {}
        self._ensure_running_locks_guard = threading.Lock()
        self._container_owners: dict[str, tuple[int, int]] = {}
        self._container_owners_lock = threading.Lock()

    def close(self) -> None:
        self._client.close()

    def container_name(self, project_id: str) -> str:
        sanitized = project_id.replace("/", "-")
        return f"{self._config.name_prefix}{sanitized}"

    def ensure_running(self, project_id: str) -> str:
        name = self.container_name(project_id)
        with self._ensure_running_lock(name):
            return self._ensure_running_locked(project_id, name)

    def _ensure_running_locked(self, project_id: str, name: str) -> str:
        state = self.inspect_state(name)
        if state == "running":
            LOG.debug("container already running project=%s container=%s", project_id, name)
            return name
        if state == "paused":
            LOG.info("unpausing existing container project=%s container=%s", project_id, name)
            container = self._require_container(name)
            try:
                container.unpause()
                return name
            except DockerException as exc:
                if self.inspect_state(name) == "running":
                    return name
                raise RuntimeError(f"failed to unpause container {name}: {exc}") from exc
        if state == "dead":
            LOG.info("removing dead container before recreate project=%s container=%s", project_id, name)
            self.remove_container(name, force=True)
            state = None
        if state is not None:
            LOG.info("starting existing container project=%s container=%s state=%s", project_id, name, state)
            self._start_existing(name)
            return name
        LOG.info("creating container project=%s container=%s image=%s", project_id, name, self._config.image)
        sessions_mount = self._sessions_volume_mount()
        run_kwargs: dict[str, object] = {
            "detach": True,
            "init": True,
            "name": name,
            "network_mode": self._config.network_mode,
            "cap_add": self._config.cap_add or None,
            "extra_hosts": self._config.extra_hosts or None,
        }
        if sessions_mount is not None:
            run_kwargs["volumes"] = sessions_mount[0]
        try:
            container = self._client.containers.run(
                self._config.image,
                ["sleep", "infinity"],
                **run_kwargs,
            )
            if sessions_mount is not None:
                self._ensure_sessions_mount_writable(container, sessions_mount[1])
            LOG.info("created container project=%s container=%s", project_id, name)
            return name
        except APIError as exc:
            if not self._is_name_conflict(exc):
                raise RuntimeError(f"failed to create container {name}: {exc}") from exc
        LOG.info("container name conflict, reusing existing container project=%s container=%s", project_id, name)
        state = self.inspect_state(name)
        if state == "running":
            return name
        if state is not None:
            LOG.info("starting conflicted existing container project=%s container=%s state=%s", project_id, name, state)
            self._start_existing(name)
            return name
        raise RuntimeError(f"failed to create container {name}")

    def sessions_mount_path(self) -> str | None:
        mount = self._sessions_volume_mount()
        return mount[1] if mount is not None else None

    def _sessions_volume_mount(self) -> tuple[dict[str, dict[str, str]], str] | None:
        configured_volume = getattr(self._config, "sessions_volume", None)
        volume = str(configured_volume or os.environ.get("CAIRN_PI_SESSION_VOLUME") or "").strip()
        if not volume:
            return None
        configured_path = getattr(self._config, "sessions_mount_path", None)
        env_path = os.environ.get("CAIRN_PI_SESSION_ROOT")
        raw_path = str(configured_path or env_path or "/cairn/sessions").replace("\\", "/").strip().rstrip("/")
        is_valid_path = (
            raw_path.startswith("/")
            and raw_path != "/"
            and ".." not in PurePosixPath(raw_path).parts
        )
        mount_path = raw_path if is_valid_path else "/cairn/sessions"
        return ({volume: {"bind": mount_path, "mode": "rw"}}, mount_path)

    @staticmethod
    def _ensure_sessions_mount_writable(container: object, mount_path: str) -> None:
        exec_run = getattr(container, "exec_run", None)
        if not callable(exec_run):
            return
        try:
            exec_run(["chmod", "1777", mount_path], user="0", stdout=False, stderr=False)
        except (DockerException, OSError):
            pass

    def _ensure_running_lock(self, name: str) -> threading.Lock:
        with self._ensure_running_locks_guard:
            lock = self._ensure_running_locks.get(name)
            if lock is None:
                lock = threading.Lock()
                self._ensure_running_locks[name] = lock
            return lock

    def create_startup_container(self) -> str:
        prefix = getattr(self._config, "startup_name_prefix", self._STARTUP_PREFIX)
        name = f"{prefix}{uuid.uuid4().hex[:12]}"
        LOG.debug("creating startup healthcheck container container=%s image=%s", name, self._config.image)
        try:
            self._client.containers.run(
                self._config.image,
                ["sleep", "infinity"],
                detach=True,
                init=True,
                name=name,
                network_mode=self._config.network_mode,
                cap_add=self._config.cap_add or None,
                extra_hosts=self._config.extra_hosts or None,
            )
        except DockerException as exc:
            raise RuntimeError(f"failed to create startup container {name}: {exc}") from exc
        return name

    def inspect_state(self, name: str) -> str | None:
        container = self._get_container(name)
        if container is None:
            return None
        try:
            container.reload()
        except NotFound:
            return None
        except DockerException as exc:
            raise RuntimeError(f"failed to inspect container {name}: {exc}") from exc
        state = container.attrs.get("State", {}).get("Status")
        return str(state) if state else None

    def _evict_container_cache(self, name: str, container_id: str | None = None) -> None:
        owners_lock = getattr(self, "_container_owners_lock", None)
        owners = getattr(self, "_container_owners", None)
        if owners is not None:
            if owners_lock is not None:
                with owners_lock:
                    owners.pop(name, None)
                    if container_id:
                        owners.pop(container_id, None)
            else:
                owners.pop(name, None)
                if container_id:
                    owners.pop(container_id, None)

    def cleanup_completed(self, project_id: str) -> bool:
        name = self.container_name(project_id)
        state = self.inspect_state(name)
        if state is None:
            self._evict_container_cache(name)
            return True
        container = self._get_container(name)
        if container is None:
            self._evict_container_cache(name)
            return True
        if self._config.completed_action == "remove":
            LOG.info("removing completed project container project=%s container=%s", project_id, name)
            try:
                container.remove(force=True)
            except NotFound:
                self._evict_container_cache(name, getattr(container, "id", None))
                return True
            except DockerException as exc:
                LOG.warning("failed to remove container=%s error=%s", name, exc)
                return False
            self._evict_container_cache(name, getattr(container, "id", None))
            return self.inspect_state(name) is None
        elif state == "running":
            LOG.info("stopping completed project container project=%s container=%s", project_id, name)
            try:
                container.stop(timeout=1)
            except NotFound:
                self._evict_container_cache(name, getattr(container, "id", None))
                return True
            except DockerException as exc:
                LOG.warning("failed to stop container=%s error=%s", name, exc)
                return False
            return self.inspect_state(name) != "running"
        return True

    def cleanup_stopped(self, project_id: str) -> bool:
        name = self.container_name(project_id)
        state = self.inspect_state(name)
        if state != "running":
            return True
        LOG.info("stopping stopped project container project=%s container=%s", project_id, name)
        container = self._get_container(name)
        if container is None:
            self._evict_container_cache(name)
            return True
        try:
            container.stop(timeout=1)
        except NotFound:
            self._evict_container_cache(name, getattr(container, "id", None))
            return True
        except DockerException as exc:
            LOG.warning("failed to stop stopped project container=%s error=%s", name, exc)
            return False
        return self.inspect_state(name) != "running"

    def cleanup_orphan(self, name: str) -> bool:
        state = self.inspect_state(name)
        if state is None:
            self._evict_container_cache(name)
            return True
        LOG.info("removing orphan project container container=%s state=%s", name, state)
        container = self._get_container(name)
        if container is None:
            self._evict_container_cache(name)
            return True
        try:
            container.remove(force=True)
        except NotFound:
            self._evict_container_cache(name, getattr(container, "id", None))
            return True
        except DockerException as exc:
            LOG.warning("failed to remove orphan container=%s error=%s", name, exc)
            return False
        self._evict_container_cache(name, getattr(container, "id", None))
        return self.inspect_state(name) is None

    def managed_container_names(self) -> list[str]:
        try:
            containers = self._client.containers.list(all=True)
        except DockerException as exc:
            LOG.warning("failed to list managed containers error=%s", exc)
            return []
        return sorted(
            container.name
            for container in containers
            if container.name.startswith(self._config.name_prefix)
        )

    def needs_completed_cleanup(self, project_id: str) -> bool:
        name = self.container_name(project_id)
        state = self.inspect_state(name)
        if state is None:
            return False
        if self._config.completed_action == "remove":
            return True
        return state == "running"

    def needs_orphan_cleanup(self, name: str) -> bool:
        return self.inspect_state(name) is not None

    def needs_stopped_cleanup(self, project_id: str) -> bool:
        return self.inspect_state(self.container_name(project_id)) == "running"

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
    ) -> ManagedProcess:
        if stdin_text is not None:
            raise ValueError(
                "ContainerManager.build_exec_process does not support stdin_text; stage input via DriverResult.files"
            )
        container = self._require_container(container_name)
        argv: list[str] = []
        if timeout_seconds is not None:
            argv.extend(
                [
                    "timeout",
                    "-k",
                    f"{kill_after_seconds}s",
                    f"{timeout_seconds}s",
                ]
            )
        argv.extend(command)
        return ManagedProcess(
            container,
            argv,
            env,
            heartbeat_callback=heartbeat_callback,
            no_progress_seconds=no_progress_seconds,
        )

    def _workspace_dir(self, container_name: str) -> str:
        configured = getattr(getattr(self, "_config", None), "workspace_dir", None)
        if configured:
            return configured.rstrip("/") or "/"
        if getattr(self, "_client", None) is not None:
            container = self._get_container(container_name)
            if container is not None:
                workdir = container.attrs.get("Config", {}).get("WorkingDir")
                if isinstance(workdir, str) and workdir.startswith("/"):
                    return workdir.rstrip("/") or "/"
        return "/root/workspace"

    def workspace_file_path(
        self, container_name: str, relative_path: str,
    ) -> str:
        relative = PurePosixPath(relative_path)
        if (
            not relative_path
            or relative.is_absolute()
            or not relative.parts
            or any(part in ("", ".", "..") for part in relative.parts)
        ):
            raise ValueError(f"container file path must stay inside the workspace: {relative_path}")
        return str(PurePosixPath(self._workspace_dir(container_name)) / relative)

    def _container_uid_gid(self, container: Container) -> tuple[int, int] | None:
        user = str(getattr(container, "attrs", {}).get("Config", {}).get("User") or "").strip()
        if not user or user in {"0", "root", "0:0", "root:root"}:
            return 0, 0
        if ":" in user:
            left, right = user.split(":", 1)
            if left.isdigit() and right.isdigit():
                return int(left), int(right)
        elif user.isdigit():
            uid = int(user)
            return uid, uid

        owners_lock = getattr(self, "_container_owners_lock", None)
        if owners_lock is None:
            self._container_owners_lock = owners_lock = threading.Lock()
        owners = getattr(self, "_container_owners", None)
        if owners is None:
            self._container_owners = owners = {}
        cache_key = getattr(container, "id", None) or getattr(container, "name", None)
        if cache_key:
            with owners_lock:
                if cache_key in owners:
                    return owners[cache_key]

        exec_run = getattr(container, "exec_run", None)
        if not callable(exec_run):
            return None
        try:
            result = exec_run(["sh", "-c", "id -u && id -g"], stdout=True, stderr=False)
        except DockerException:
            return None
        exit_code = getattr(result, "exit_code", None)
        output = getattr(result, "output", b"")
        if exit_code not in (None, 0) or not output:
            return None
        text = output.decode("utf-8", errors="ignore") if isinstance(output, bytes) else str(output)
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        if len(lines) >= 2 and lines[0].isdigit() and lines[1].isdigit():
            owner = (int(lines[0]), int(lines[1]))
            if cache_key:
                with owners_lock:
                    owners[cache_key] = owner
            return owner
        return None

    def write_text_file(
        self, container_name: str, path: str, content: str, *, mode: int = 0o600,
    ) -> None:
        container = self._require_container(container_name)
        owner = self._container_uid_gid(container)
        if owner is None:
            uid, gid = 0, 0
            effective_mode = mode | 0o044
        else:
            uid, gid = owner
            effective_mode = mode
        workdir = self._workspace_dir(container_name)
        base_dir = workdir if workdir != "/" and path.startswith(workdir + "/") else None
        archive_path, archive = self._text_file_archive(
            path, content, mode=effective_mode, uid=uid, gid=gid, base_dir=base_dir,
        )
        try:
            ok = container.put_archive(archive_path, archive)
        except DockerException as exc:
            raise RuntimeError(f"failed to write container file {path}: {exc}") from exc
        if not ok:
            raise RuntimeError(f"failed to write container file {path}")

    def remove_container(self, name: str, *, force: bool = True) -> None:
        container = self._get_container(name)
        if container is None:
            self._evict_container_cache(name)
            return
        try:
            container.remove(force=force)
        except NotFound:
            self._evict_container_cache(name, getattr(container, "id", None))
            return
        except DockerException as exc:
            LOG.warning("failed to remove container=%s error=%s", name, exc)
            return
        self._evict_container_cache(name, getattr(container, "id", None))

    def _start_existing(self, name: str) -> None:
        LOG.debug("starting container=%s", name)
        container = self._require_container(name)
        try:
            container.start()
            return
        except DockerException as exc:
            if self.inspect_state(name) == "running":
                return
            raise RuntimeError(f"failed to start container {name}: {exc}") from exc

    def _get_container(self, name: str) -> Container | None:
        try:
            return self._client.containers.get(name)
        except NotFound:
            return None
        except DockerException as exc:
            raise RuntimeError(f"failed to get container {name}: {exc}") from exc

    def _require_container(self, name: str) -> Container:
        container = self._get_container(name)
        if container is None:
            raise RuntimeError(f"container not found: {name}")
        return container

    @staticmethod
    def _is_name_conflict(exc: APIError) -> bool:
        status_code = getattr(getattr(exc, "response", None), "status_code", None)
        explanation = str(getattr(exc, "explanation", "") or exc)
        return status_code == 409 or "is already in use" in explanation

    @staticmethod
    def _text_file_archive(
        path: str,
        content: str,
        *,
        mode: int = 0o600,
        uid: int = 0,
        gid: int = 0,
        base_dir: str | None = None,
    ) -> tuple[str, bytes]:
        if not path or path.endswith("/"):
            raise ValueError(f"container file path must be an absolute file path: {path}")
        target = PurePosixPath(path)
        if not target.is_absolute() or target.name in ("", ".", ".."):
            raise ValueError(f"container file path must be absolute: {path}")
        parts = target.parts[1:]
        if not parts or any(part in ("", ".", "..") for part in parts):
            raise ValueError(f"invalid container file path: {path}")
        if base_dir and base_dir != "/" and path.startswith(base_dir.rstrip("/") + "/"):
            archive_path = base_dir.rstrip("/")
            archive_parts = target.relative_to(PurePosixPath(archive_path)).parts
        elif len(parts) >= 4 and parts[0] == "home" and parts[2] == "workspace":
            archive_path = f"/home/{parts[1]}/workspace"
            archive_parts = parts[3:]
        elif len(parts) >= 3 and parts[0] == "home":
            archive_path = f"/home/{parts[1]}"
            archive_parts = parts[2:]
        elif len(parts) >= 3 and parts[0] == "root" and parts[1] == "workspace":
            archive_path = "/root/workspace"
            archive_parts = parts[2:]
        elif len(parts) >= 3 and parts[0] == "var" and parts[1] == "tmp":
            archive_path = "/var/tmp"
            archive_parts = parts[2:]
        elif len(parts) == 1:
            archive_path = "/"
            archive_parts = parts
        else:
            archive_path = f"/{parts[0]}"
            archive_parts = parts[1:]

        if not archive_parts:
            raise ValueError(f"invalid container file path: {path}")

        dir_mode = 0o700 if (mode == 0o600 and parts[0] == "tmp") else 0o755
        payload = content.encode("utf-8")
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w") as archive:
            parent = ""
            for part in archive_parts[:-1]:
                parent = f"{parent}/{part}" if parent else part
                info = tarfile.TarInfo(parent)
                info.type = tarfile.DIRTYPE
                info.mode = dir_mode
                info.uid = uid
                info.gid = gid
                archive.addfile(info)

            file_name = "/".join(archive_parts)
            info = tarfile.TarInfo(file_name)
            info.size = len(payload)
            info.mode = mode
            info.uid = uid
            info.gid = gid
            archive.addfile(info, io.BytesIO(payload))
        return archive_path, stream.getvalue()
