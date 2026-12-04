from __future__ import annotations

from collections.abc import Iterator
import hashlib
import json
import logging
import os
import re
import tempfile
import threading
from pathlib import Path
import uuid
from typing import Any

from cairn.dispatcher.config import WorkerConfig, parse_pi_cli_command_json
from cairn.dispatcher.output_parser import parse_pi_event, pi_assistant_message
from cairn.dispatcher.runtime.fs import (
    restrict_private_directory,
    restrict_private_file_descriptor,
)
from cairn.dispatcher.workers.base import (
    DriverResult,
    WorkerDriver,
    WorkerProcessState,
)
from cairn.dispatcher.workers.health import HealthResult, http_ping, proxies_from_env


LOG = logging.getLogger(__name__)


class PiDriver(WorkerDriver):
    type_name = "pi"

    def __init__(
        self,
        local: bool = False,
        *,
        frozen_local_command: tuple[str, ...] | None = None,
    ):
        self.local = local
        self._frozen_local_command = frozen_local_command
        self._local_resolution_lock = threading.Lock()
        self._local_resolutions: dict[str, tuple[str, ...]] = {}

    @staticmethod
    def _configured_local_command(worker: WorkerConfig | None) -> list[str]:
        if worker is not None:
            configured = worker.env.get("PI_CLI_COMMAND_JSON", "").strip()
            if configured:
                return list(parse_pi_cli_command_json(configured))
            binary = worker.env.get("PI_CLI", "").strip()
            if binary:
                return [binary]
        return ["pi"]

    @staticmethod
    def _local_resolution_key(
        worker: WorkerConfig, prefix: tuple[str, ...],
    ) -> str:
        material = json.dumps(
            [worker.name, list(prefix), worker.env.get("PATH", "")],
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode()
        return hashlib.sha256(material).hexdigest()

    def local_command(self, worker: WorkerConfig | None = None) -> list[str]:
        configured = self._configured_local_command(worker)
        if not self.local or worker is None:
            return configured
        if self._frozen_local_command is not None:
            return list(self._frozen_local_command)
        resolved = self.resolved_local_command(worker)
        return list(resolved) if resolved is not None else configured

    def resolved_local_command(
        self, worker: WorkerConfig,
    ) -> tuple[str, ...] | None:
        prefix = tuple(self._configured_local_command(worker))
        key = self._local_resolution_key(worker, prefix)
        with self._local_resolution_lock:
            return self._local_resolutions.get(key)

    def bind_local_probe_resolution(
        self,
        worker: WorkerConfig,
        prefix: tuple[str, ...],
        resolved_command: tuple[str, ...],
    ) -> None:
        key = self._local_resolution_key(worker, prefix)
        with self._local_resolution_lock:
            # Admission copies this tuple into the task before executor submit, so
            # already-admitted tasks remain immutable. A successful later probe
            # must replace the shared value used by tasks admitted afterward.
            self._local_resolutions[key] = resolved_command

    def with_frozen_local_command(
        self, command: tuple[str, ...],
    ) -> "PiDriver":
        if not self.local or not command:
            raise ValueError("a local Pi command is required")
        return PiDriver(local=True, frozen_local_command=tuple(command))

    def local_binary(self, worker: WorkerConfig | None = None) -> str | None:
        return self.local_command(worker)[0]

    def local_probe_prefix(self, worker: WorkerConfig) -> tuple[str, ...]:
        return tuple(self._configured_local_command(worker))

    def prepare_process_state(self, worker: WorkerConfig) -> WorkerProcessState:
        if not self.local or not self._has_custom_provider(worker):
            return WorkerProcessState(env={})
        attempts_root = Path(self._agent_dir(worker)) / "attempts"
        self._ensure_private_directory(str(attempts_root))
        attempt_dir = self._create_attempt_directory(attempts_root)
        try:
            self._write_custom_provider_config(worker, attempt_dir)
        except Exception:
            self._cleanup_attempt_directory(attempt_dir)
            raise
        return WorkerProcessState(
            env={"PI_CODING_AGENT_DIR": str(attempt_dir)},
            cleanup_callback=lambda: self._cleanup_attempt_directory(attempt_dir),
        )

    @staticmethod
    def _create_attempt_directory(attempts_root: Path) -> Path:
        for _attempt in range(8):
            attempt_dir = attempts_root / uuid.uuid4().hex
            try:
                attempt_dir.mkdir(mode=0o700)
            except FileExistsError:
                continue
            try:
                restrict_private_directory(attempt_dir)
            except Exception:
                try:
                    attempt_dir.rmdir()
                except OSError:
                    LOG.warning(
                        "failed to roll back Pi attempt directory path=%s",
                        attempt_dir,
                    )
                raise
            return attempt_dir
        raise OSError("failed to allocate an exclusive Pi attempt directory")

    @staticmethod
    def _cleanup_attempt_directory(attempt_dir: Path) -> None:
        try:
            (attempt_dir / "models.json").unlink(missing_ok=True)
        except OSError:
            LOG.warning(
                "failed to remove transient Pi provider configuration path=%s",
                attempt_dir,
            )
            return
        try:
            # Keep the shared parent stable while another attempt is allocating.
            attempt_dir.rmdir()
        except OSError:
            # Pi may leave non-credential state. Never recurse through an attempt.
            LOG.info("Pi attempt directory retained without models.json path=%s", attempt_dir)

    def check_health(self, worker: WorkerConfig, *, timeout: float) -> HealthResult:
        if worker.pi_execute_backend == "sdk":
            return HealthResult(
                ok=False,
                status=None,
                detail="Pi SDK health uses the local startup preflight",
            )
        env = worker.env
        if "PI_BASE_URL" not in env:
            configured = env.get("PI_CLI_COMMAND_JSON", "").strip()
            if configured:
                import json as _json
                import shutil as _shutil
                try:
                    command = _json.loads(configured)
                    binary = command[0] if command else ""
                    if binary and _shutil.which(binary):
                        return HealthResult(
                            ok=True,
                            status=None,
                            detail=f"CLI command available: {binary}",
                        )
                    return HealthResult(
                        ok=False,
                        status=None,
                        detail=f"CLI binary not found: {binary}",
                    )
                except (ValueError, IndexError):
                    pass
            return HealthResult(
                ok=False,
                status=None,
                detail="no PI_BASE_URL or PI_CLI_COMMAND_JSON configured",
            )
        base = env["PI_BASE_URL"].rstrip("/")
        model = env["PI_MODEL"]
        api = env["PI_PROVIDER_API"]
        proxies = proxies_from_env(env)
        headers = {"Authorization": f"Bearer {env['PI_API_KEY']}", "content-type": "application/json"}
        if "anthropic" in api:
            return http_ping(
                f"{base}/v1/messages",
                headers={**headers, "anthropic-version": "2023-06-01"},
                json_body={"model": model, "max_tokens": 10, "messages": [{"role": "user", "content": "ping"}]},
                timeout=timeout,
                proxies=proxies,
            )
        if "responses" in api:
            return http_ping(
                f"{base}/responses",
                headers=headers,
                json_body={"model": model, "input": [{"role": "user", "content": "ping"}], "stream": False},
                timeout=timeout,
                proxies=proxies,
            )
        return http_ping(
            f"{base}/chat/completions",
            headers=headers,
            json_body={"model": model, "max_tokens": 10, "messages": [{"role": "user", "content": "ping"}]},
            timeout=timeout,
            proxies=proxies,
        )

    def describe_health(self, worker: WorkerConfig) -> str:
        if worker.pi_execute_backend == "sdk":
            return "local Pi SDK preflight (no provider request)"
        env = worker.env
        if "PI_BASE_URL" not in env:
            configured = env.get("PI_CLI_COMMAND_JSON", "").strip()
            if configured:
                import json as _json
                try:
                    command = _json.loads(configured)
                    return f"CLI command: {' '.join(command)}"
                except (ValueError, IndexError):
                    pass
            return "no PI_BASE_URL or PI_CLI_COMMAND_JSON configured"
        return f"POST {env['PI_BASE_URL']} (api={env['PI_PROVIDER_API']}, model={env['PI_MODEL']})"

    def _has_custom_provider(self, worker: WorkerConfig) -> bool:
        env = worker.env
        return all(
            env.get(key, "").strip()
            for key in ("PI_MODEL", "PI_BASE_URL", "PI_API_KEY", "PI_PROVIDER_API")
        )

    def candidate_model_id(self, worker: WorkerConfig) -> str | None:
        # The label is authoritative only on paths that pass --model PI_MODEL.
        if self.local and not self._has_custom_provider(worker):
            return None
        return worker.env.get("PI_MODEL")

    def build_execute(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        if self.local and self._has_custom_provider(worker):
            return DriverResult(argv=self._custom_local_argv(worker, prompt, session, tools="read,write,edit,bash,grep,find,ls"), session=session)
        if self.local:
            return DriverResult(argv=self._local_argv(worker, prompt, session, tools="read,write,edit,bash,grep,find,ls"), session=session)
        return DriverResult(argv=self._container_argv(worker, prompt, session, tools="read,write,edit,bash,grep,find,ls"), session=session)

    def build_decide(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        if self.local and self._has_custom_provider(worker):
            return DriverResult(argv=self._custom_local_argv(worker, prompt, session, tools="read"), session=session)
        if self.local:
            return DriverResult(argv=self._local_argv(worker, prompt, session, tools="read"), session=session)
        return DriverResult(argv=self._container_argv(worker, prompt, session, tools="read"), session=session)

    def build_conclude(self, worker: WorkerConfig, prompt: str, session: str) -> list[str]:
        if self.local and self._has_custom_provider(worker):
            return self._custom_local_argv(worker, prompt, session, tools="read")
        if self.local:
            return self._local_argv(worker, prompt, session, tools="read")
        return self._container_argv(worker, prompt, session, tools="read")

    def _custom_local_argv(self, worker: WorkerConfig, prompt: str, session: str | None, *, tools: str) -> list[str]:
        """Build local custom-provider argv without materializing credentials."""
        env = worker.env
        session_dir = self._session_dir(worker)
        self._ensure_private_directory(session_dir)

        argv = [
            *self.local_command(worker),
            "--provider", "cairn",
            "--model", env["PI_MODEL"],
            "--mode", "json",
            "--session-dir", session_dir,
            "--no-extensions", "--no-skills", "--no-prompt-templates",
            "--no-themes", "--no-context-files",
            "--tools", tools,
        ]
        if session:
            argv.extend(["--session", session])
        if "bash" in tools.split(","):
            argv.extend(["-e", str(Path(__file__).with_name("pi_tool_timeout.mjs"))])
        argv.extend(["-p", prompt])

        # Credentials and PI_CODING_AGENT_DIR are passed in the subprocess
        # environment. Prompt and path values remain separate argv elements.
        return argv

    def _write_custom_provider_config(
        self, worker: WorkerConfig, agent_dir: Path,
    ) -> None:
        self._ensure_private_directory(str(agent_dir))
        models_path = agent_dir / "models.json"
        descriptor = os.open(
            models_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
        )
        try:
            restrict_private_file_descriptor(descriptor)
            with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as handle:
                handle.write(self._models_json(worker))
                handle.flush()
                os.fsync(handle.fileno())
        finally:
            os.close(descriptor)

    def _local_argv(self, worker: WorkerConfig, prompt: str, session: str | None, *, tools: str) -> list[str]:
        """Local mode without custom provider: use pi's own host configuration."""
        session_dir = self._session_dir(worker)
        self._ensure_private_directory(session_dir)
        pi_argv = [
            "--mode", "json",
            "--session-dir", session_dir,
            "--no-extensions", "--no-skills", "--no-prompt-templates",
            "--no-themes", "--no-context-files",
            "--tools", tools,
        ]
        if session:
            pi_argv.extend(["--session", session])
        if "bash" in tools.split(","):
            pi_argv.extend(["-e", str(Path(__file__).with_name("pi_tool_timeout.mjs"))])
        pi_argv.extend(["-p", prompt])
        return [*self.local_command(worker), *pi_argv]

    def _container_argv(self, worker: WorkerConfig, prompt: str, session: str | None, *, tools: str) -> list[str]:
        """Container mode: inject models.json via shell wrapper."""
        env = worker.env
        argv = [
            "--provider", "cairn",
            "--model", env["PI_MODEL"],
            "--mode", "json",
            "--session-dir", self._session_dir(worker),
        ]
        if session:
            argv.extend(["--session", session])
        argv.extend(["-p", prompt])
        return self._wrap_with_models(worker, argv, tools=tools)

    def extract_session(self, session: str | None, stdout: str, stderr: str) -> str | None:
        if session:
            return session
        for event in self._iter_events(stdout):
            if event.get("type") != "session":
                continue
            session_id = event.get("id")
            if isinstance(session_id, str) and session_id:
                return session_id
        return None

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        assistant_message: dict[str, Any] | None = None
        for event in self._iter_events(stdout):
            message = pi_assistant_message(event)
            if message is not None:
                assistant_message = message
        if assistant_message is None:
            category = " with stderr" if stderr.strip() else ""
            raise ValueError(f"Pi returned no assistant message{category}")

        stop_reason_present = "stopReason" in assistant_message
        stop_reason = assistant_message.get("stopReason")
        error_message = assistant_message.get("errorMessage")
        if stop_reason == "error" or error_message:
            raise RuntimeError("Pi assistant reported a provider error")

        completed_stop_reasons = {"stop"}
        known_stop_reasons = completed_stop_reasons | {
            "length", "toolUse", "aborted", "error",
        }
        safe_stop_category = (
            stop_reason
            if isinstance(stop_reason, str) and stop_reason in known_stop_reasons
            else "unknown"
        )
        if stop_reason_present and (
            not isinstance(stop_reason, str)
            or stop_reason not in completed_stop_reasons
        ):
            raise ValueError(
                f"Pi response is not a completed answer (stopReason={safe_stop_category})"
            )

        content = assistant_message.get("content")
        if not isinstance(content, list):
            raise ValueError(
                f"Pi returned invalid assistant content (stopReason={safe_stop_category})"
            )
        parts: list[str] = []
        for item in content:
            if not isinstance(item, dict):
                continue
            if item.get("type") != "text":
                continue
            text = item.get("text")
            if isinstance(text, str) and text:
                parts.append(text)
        response = "\n".join(parts).strip()
        if not response:
            raise ValueError(
                f"Pi returned no assistant text (stopReason={safe_stop_category})"
            )
        return response

    def _wrap_with_models(self, worker: WorkerConfig, pi_argv: list[str], *, tools: str) -> list[str]:
        script = (
            'agent_dir="$1"\n'
            'models_json="$2"\n'
            "shift 2\n"
            'mkdir -p "$agent_dir"\n'
            'mkdir -p "$agent_dir/sessions"\n'
            'printf "%s" "$models_json" > "$agent_dir/models.json"\n'
            'exec env PI_CODING_AGENT_DIR="$agent_dir" pi "$@"\n'
        )
        argv = [
            "--no-extensions", "--no-skills", "--no-prompt-templates",
            "--no-themes", "--no-context-files",
        ]
        argv.extend(["--tools", tools])
        if "bash" in tools.split(","):
            # The timeout extension is baked into the worker image at a fixed path.
            argv.extend(["-e", "/opt/cairn/pi_tool_timeout.mjs"])
        return [
            "/bin/sh", "-lc", script, "--",
            self._agent_dir(worker),
            self._models_json(worker),
            *argv, *pi_argv,
        ]

    @staticmethod
    def _agent_dir(worker: WorkerConfig) -> str:
        configured = worker.env.get("PI_CODING_AGENT_DIR", "").strip()
        if configured:
            return configured
        return str(Path(tempfile.gettempdir()) / "cairn-pi" / worker.name)

    @staticmethod
    def _session_dir(worker: WorkerConfig) -> str:
        return str(Path(PiDriver._agent_dir(worker)) / "sessions")

    @staticmethod
    def _ensure_private_directory(path: str) -> None:
        target = Path(path)
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        restrict_private_directory(target)

    @staticmethod
    def _iter_events(stdout: str) -> Iterator[dict[str, Any]]:
        for line in re.split(r"\r\n|\n|\r", stdout):
            if (event := parse_pi_event(line.strip())) is not None:
                yield event

    @staticmethod
    def _models_json(worker: WorkerConfig) -> str:
        env = worker.env
        model: dict[str, Any] = {
            "id": env["PI_MODEL"],
            "name": env["PI_MODEL"],
        }
        context_window = env.get("PI_MODEL_CONTEXT_WINDOW", "").strip()
        if context_window:
            model["contextWindow"] = int(context_window)

        provider: dict[str, Any] = {
            "baseUrl": env["PI_BASE_URL"],
            "api": env["PI_PROVIDER_API"],
            # Pi 0.84 treats an environment-variable name as a literal API key.
            # Write the configured value so custom providers work consistently.
            "apiKey": env["PI_API_KEY"],
            "models": [model],
        }
        payload = {"providers": {"cairn": provider}}
        return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))
