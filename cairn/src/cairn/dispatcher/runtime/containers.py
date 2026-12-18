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
from cairn.dispatcher.runtime.session_export import (
    archive_root,
    has_pending_or_dead_letter,
    list_records,
)

LOG = logging.getLogger(__name__)


def _container_attrs(inspect_info: object) -> dict:
    attrs = getattr(inspect_info, "attrs", None)
    if attrs is None and isinstance(inspect_info, dict):
        attrs = inspect_info
    if not isinstance(attrs, dict):
        raise ValueError("container inspect data is missing")
    return attrs


def assert_worker_has_no_mounts(inspect_info: object) -> None:
    """Fail closed unless a worker container is mount-free, tmpfs-free, and container-mode."""
    attrs = _container_attrs(inspect_info)
    mounts = attrs.get("Mounts")
    if not isinstance(mounts, list):
        raise ValueError("container inspect Mounts is missing or malformed")
    if mounts:
        first = mounts[0] if isinstance(mounts[0], dict) else {}
        raise ValueError(
            "worker container has mounts "
            f"destination={first.get('Destination', '?')} source={first.get('Name') or first.get('Source', '?')}"
        )

    host_config = attrs.get("HostConfig")
    if host_config is not None:
        if not isinstance(host_config, dict):
            raise ValueError("container HostConfig is malformed")
        for key in ("Binds", "Mounts", "VolumesFrom"):
            configured = host_config.get(key)
            if configured:
                raise ValueError(f"worker container has configured HostConfig.{key}")
        tmpfs = host_config.get("Tmpfs")
        if tmpfs:
            raise ValueError("worker container has configured HostConfig.Tmpfs")

    config = attrs.get("Config")
    if config is not None:
        if not isinstance(config, dict):
            raise ValueError("container Config is malformed")
        volumes = config.get("Volumes")
        if volumes:
            raise ValueError("worker container declares Config.Volumes")
        env = config.get("Env")
        if env is not None:
            if not isinstance(env, list):
                raise ValueError("container Config.Env is malformed")
            for item in env:
                if not isinstance(item, str) or "=" not in item:
                    continue
                key, value = item.split("=", 1)
                if key in {"CAIRN_PI_SESSION_ROOT", "CAIRN_PI_SESSION_VOLUME"}:
                    raise ValueError(f"worker container env contains {key}")
                if key == "CAIRN_PI_SESSION_MODE" and value.strip() != "container":
                    raise ValueError("worker container CAIRN_PI_SESSION_MODE must be container")


class ContainerManager:
    _STARTUP_PREFIX = "cairn-startup-healthcheck-"
    supports_session_ledger = True

    def __init__(self, config: ContainerConfig):
        self._config = config
        self._client = docker.from_env(timeout=60)
        self._ensure_running_locks: dict[str, threading.RLock] = {}
        self._ensure_running_locks_guard = threading.Lock()
        self._container_owners: dict[str, tuple[int, int]] = {}
        self._container_owners_lock = threading.Lock()

    def close(self) -> None:
        self._client.close()

    def container_name(self, project_id: str) -> str:
        sanitized = project_id.replace("/", "-")
        return f"{self._config.name_prefix}{sanitized}"

    def container_interlock(self, name: str) -> threading.RLock:
        """Per-container interlock used by task startup and lifecycle cleanup."""
        return self._ensure_running_lock(name)

    def ensure_running(self, project_id: str) -> str:
        name = self.container_name(project_id)
        with self.container_interlock(name):
            return self._ensure_running_locked(project_id, name)

    def inspect_container_id(self, name: str) -> str:
        container = self._require_container(name)
        container_id = str(getattr(container, "id", "") or "")
        if not container_id:
            raise RuntimeError(f"container has no immutable id: {name}")
        return container_id

    def get_container_by_id(self, container_id: str) -> Container | None:
        if not container_id:
            return None
        try:
            container = self._client.containers.get(container_id)
        except NotFound:
            return None
        except DockerException as exc:
            raise RuntimeError(f"failed to get container by id {container_id}: {exc}") from exc
        actual_id = str(getattr(container, "id", "") or "")
        if actual_id and actual_id != str(container_id):
            return None
        return container

    def _ledger_blocks(
        self,
        project_id: str | None,
        name: str | None,
        container_id: str | None,
        *,
        dead_letter_only: bool = False,
    ) -> bool:
        try:
            root = archive_root()
            if dead_letter_only:
                for record in list_records("dead-letter", root=root):
                    if (
                        (project_id is not None and record.get("project_id") == project_id)
                        or (container_id is not None and record.get("container_id") == container_id)
                        or (name is not None and record.get("container_name") == name)
                    ):
                        return True
                return False
            return has_pending_or_dead_letter(
                project_id=project_id,
                container_id=container_id,
                container_name=name,
                root=root,
            )
        except Exception as exc:
            LOG.warning(
                "session ledger check failed project=%s container=%s reason=%s; failing closed",
                project_id, name, type(exc).__name__,
            )
            return True

    def _validate_worker_container(self, container: Container, name: str) -> bool:
        try:
            container.reload()
            assert_worker_has_no_mounts(container)
            return True
        except NotFound:
            raise
        except ValueError as exc:
            LOG.warning(
                "worker container validation failed container=%s reason=%s",
                name, str(exc)[:200],
            )
            return False
        except DockerException as exc:
            raise RuntimeError(f"failed to inspect worker container {name}: {exc}") from exc

    def _remove_container_object(self, container: Container, name: str) -> None:
        container_id = str(getattr(container, "id", "") or "") or None
        try:
            container.remove(force=True)
        except NotFound:
            self._evict_container_cache(name, container_id)
            return
        except DockerException as exc:
            raise RuntimeError(f"failed to remove worker container {name}: {exc}") from exc
        self._evict_container_cache(name, container_id)

    def _refuse_create_if_retained(self, project_id: str, name: str) -> None:
        if self._ledger_blocks(project_id, name, None):
            raise RuntimeError(
                f"pending or dead-letter session export record references project/container {name}; refusing to create/reuse worker"
            )

    def _ensure_running_locked(self, project_id: str, name: str) -> str:
        container = self._get_container(name)
        if container is not None:
            try:
                valid = self._validate_worker_container(container, name)
            except NotFound:
                self._evict_container_cache(name)
                container = None
            if container is not None and not valid:
                container_id = str(getattr(container, "id", "") or "")
                if self._ledger_blocks(project_id, name, container_id):
                    raise RuntimeError(
                        f"worker container {name} requires replacement but pending/dead-letter session exports reference it"
                    )
                self._remove_container_object(container, name)
                container = None
            if container is not None:
                state = str(container.attrs.get("State", {}).get("Status") or "")
                container_id = str(getattr(container, "id", "") or "")
                if state == "running":
                    if self._ledger_blocks(project_id, name, container_id, dead_letter_only=True):
                        raise RuntimeError(
                            f"dead-letter session export references container {name}; refusing worker reuse"
                        )
                    LOG.debug("container already running project=%s container=%s", project_id, name)
                    return name
                if state == "paused":
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references container {name}; refusing to unpause/reuse it"
                        )
                    LOG.info("unpausing existing container project=%s container=%s", project_id, name)
                    try:
                        container.unpause()
                    except DockerException as exc:
                        if self.inspect_state(name) != "running":
                            raise RuntimeError(f"failed to unpause container {name}: {exc}") from exc
                    if not self._validate_worker_container(container, name):
                        raise RuntimeError(f"unpaused container failed worker validation: {name}")
                    return name
                if state == "dead":
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references dead container {name}; retaining it"
                        )
                    LOG.info("removing dead container before recreate project=%s container=%s", project_id, name)
                    self._remove_container_object(container, name)
                    container = None
                elif state in {"created", "exited", "stopped"}:
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references stopped container {name}; refusing to start/reuse it"
                        )
                    LOG.info("starting existing container project=%s container=%s state=%s", project_id, name, state)
                    try:
                        container.start()
                    except DockerException as exc:
                        if self.inspect_state(name) != "running":
                            raise RuntimeError(f"failed to start container {name}: {exc}") from exc
                    if not self._validate_worker_container(container, name):
                        raise RuntimeError(f"started container failed worker validation: {name}")
                    return name
                else:
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references container {name}; unknown state={state!r}"
                        )
                    raise RuntimeError(f"worker container {name} has unknown state: {state!r}")

        self._refuse_create_if_retained(project_id, name)
        return self._create_fresh_locked(project_id, name)

    def _create_fresh_locked(self, project_id: str, name: str) -> str:
        LOG.info("creating container project=%s container=%s image=%s", project_id, name, self._config.image)
        for attempt in range(2):
            try:
                container = self._client.containers.run(
                    self._config.image,
                    ["sleep", "infinity"],
                    detach=True,
                    init=True,
                    name=name,
                    network_mode=self._config.network_mode,
                    cap_add=self._config.cap_add or None,
                    extra_hosts=self._config.extra_hosts or None,
                    environment={"CAIRN_PI_SESSION_MODE": "container"},
                )
            except APIError as exc:
                if not self._is_name_conflict(exc):
                    raise RuntimeError(f"failed to create container {name}: {exc}") from exc
                LOG.info("container name conflict, validating existing container project=%s container=%s", project_id, name)
                existing = self._get_container(name)
                if existing is None:
                    if attempt == 0:
                        continue
                    raise RuntimeError(f"failed to create container {name}")
                try:
                    valid = self._validate_worker_container(existing, name)
                except NotFound:
                    self._evict_container_cache(name)
                    if attempt == 0:
                        continue
                    raise RuntimeError(f"failed to create container {name}")
                if not valid:
                    container_id = str(getattr(existing, "id", "") or "")
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"name-conflict container {name} is invalid but retained by pending/dead-letter session exports"
                        )
                    self._remove_container_object(existing, name)
                    if attempt == 0:
                        continue
                    raise RuntimeError(f"failed to create container {name}")
                state = str(existing.attrs.get("State", {}).get("Status") or "")
                container_id = str(getattr(existing, "id", "") or "")
                if state == "running":
                    if self._ledger_blocks(project_id, name, container_id, dead_letter_only=True):
                        raise RuntimeError(
                            f"dead-letter session export references name-conflict container {name}"
                        )
                    return name
                if state == "paused":
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references name-conflict container {name}"
                        )
                    try:
                        existing.unpause()
                    except DockerException as exc:
                        raise RuntimeError(f"failed to unpause conflicted container {name}: {exc}") from exc
                    if not self._validate_worker_container(existing, name):
                        raise RuntimeError(f"unpaused conflicted container failed validation: {name}")
                    return name
                if state in {"created", "exited", "stopped"}:
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references name-conflict container {name}"
                        )
                    try:
                        existing.start()
                    except DockerException as exc:
                        raise RuntimeError(f"failed to start conflicted container {name}: {exc}") from exc
                    if not self._validate_worker_container(existing, name):
                        raise RuntimeError(f"started conflicted container failed validation: {name}")
                    return name
                if state == "dead":
                    if self._ledger_blocks(project_id, name, container_id):
                        raise RuntimeError(
                            f"pending/dead-letter session export references dead name-conflict container {name}"
                        )
                    self._remove_container_object(existing, name)
                    if attempt == 0:
                        continue
                    raise RuntimeError(f"failed to recreate container {name}")
                raise RuntimeError(f"name-conflict container {name} has unknown state: {state!r}")

            if not self._validate_worker_container(container, name):
                container_id = str(getattr(container, "id", "") or "")
                # Fresh validation failure: try to remove the broken container
                # (no pending record can reference it yet).
                if not self._ledger_blocks(project_id, name, container_id):
                    try:
                        self._remove_container_object(container, name)
                    except Exception:
                        LOG.exception("failed to remove invalid fresh container=%s", name)
                raise RuntimeError(f"fresh worker container has mounts or invalid environment: {name}")
            LOG.info("created container project=%s container=%s", project_id, name)
            return name
        raise RuntimeError(f"failed to create container {name}")

    def _ensure_running_lock(self, name: str) -> threading.RLock:
        with self._ensure_running_locks_guard:
            lock = self._ensure_running_locks.get(name)
            if lock is None:
                lock = threading.RLock()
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
        with self.container_interlock(name):
            container = self._get_container(name)
            if container is None:
                self._evict_container_cache(name)
                return True
            try:
                container.reload()
            except NotFound:
                self._evict_container_cache(name)
                return True
            except DockerException as exc:
                LOG.warning("failed to inspect container=%s error=%s", name, exc)
                return False
            container_id = str(getattr(container, "id", "") or "")
            if self._ledger_blocks(project_id, name, container_id):
                LOG.warning(
                    "session_cleanup_blocked project=%s container=%s id=%s reason=pending_or_dead_letter",
                    project_id, name, container_id,
                )
                return False
            state = str(container.attrs.get("State", {}).get("Status") or "")
            if self._config.completed_action == "remove":
                LOG.info("removing completed project container project=%s container=%s", project_id, name)
                try:
                    container.remove(force=True)
                except NotFound:
                    self._evict_container_cache(name, container_id)
                    return True
                except DockerException as exc:
                    LOG.warning("failed to remove container=%s error=%s", name, exc)
                    return False
                self._evict_container_cache(name, container_id)
                try:
                    return self.get_container_by_id(container_id) is None
                except RuntimeError:
                    return False
            if state == "running":
                LOG.info("stopping completed project container project=%s container=%s", project_id, name)
                try:
                    container.stop(timeout=1)
                except NotFound:
                    self._evict_container_cache(name, container_id)
                    return True
                except DockerException as exc:
                    LOG.warning("failed to stop container=%s error=%s", name, exc)
                    return False
                try:
                    container.reload()
                    return str(container.attrs.get("State", {}).get("Status") or "") != "running"
                except DockerException:
                    return False
            return True

    def cleanup_stopped(self, project_id: str) -> bool:
        name = self.container_name(project_id)
        with self.container_interlock(name):
            container = self._get_container(name)
            if container is None:
                self._evict_container_cache(name)
                return True
            try:
                container.reload()
            except NotFound:
                self._evict_container_cache(name)
                return True
            except DockerException as exc:
                LOG.warning("failed to inspect container=%s error=%s", name, exc)
                return False
            state = str(container.attrs.get("State", {}).get("Status") or "")
            if state != "running":
                return True
            container_id = str(getattr(container, "id", "") or "")
            if self._ledger_blocks(project_id, name, container_id):
                LOG.warning(
                    "session_cleanup_blocked project=%s container=%s id=%s reason=pending_or_dead_letter",
                    project_id, name, container_id,
                )
                return False
            LOG.info("stopping stopped project container project=%s container=%s", project_id, name)
            try:
                container.stop(timeout=1)
            except NotFound:
                self._evict_container_cache(name, container_id)
                return True
            except DockerException as exc:
                LOG.warning("failed to stop stopped project container=%s error=%s", name, exc)
                return False
            try:
                container.reload()
                return str(container.attrs.get("State", {}).get("Status") or "") != "running"
            except DockerException:
                return False

    def cleanup_orphan(self, name: str) -> bool:
        with self.container_interlock(name):
            container = self._get_container(name)
            if container is None:
                self._evict_container_cache(name)
                return True
            try:
                container.reload()
            except NotFound:
                self._evict_container_cache(name)
                return True
            except DockerException as exc:
                LOG.warning("failed to inspect orphan container=%s error=%s", name, exc)
                return False
            container_id = str(getattr(container, "id", "") or "")
            if self._ledger_blocks(None, name, container_id):
                LOG.warning(
                    "session_cleanup_blocked container=%s id=%s reason=pending_or_dead_letter",
                    name, container_id,
                )
                return False
            LOG.info("removing orphan project container container=%s", name)
            try:
                container.remove(force=True)
            except NotFound:
                self._evict_container_cache(name, container_id)
                return True
            except DockerException as exc:
                LOG.warning("failed to remove orphan container=%s error=%s", name, exc)
                return False
            self._evict_container_cache(name, container_id)
            try:
                return self.get_container_by_id(container_id) is None
            except RuntimeError:
                return False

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
