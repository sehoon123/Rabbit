from __future__ import annotations

import json
import os
import re
import tempfile
import uuid
from pathlib import Path, PurePosixPath
from typing import Any

from cairn.dispatcher.config import PI_THINKING_LEVELS, WorkerConfig, _ENV_PLACEHOLDER_RE
from cairn.dispatcher.workers.base import DriverResult, WorkerDriver

_SAFE_SESSION_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")


class PiDriver(WorkerDriver):
    type_name = "pi"

    def __init__(self, local: bool = False):
        self.local = local

    def local_binary(self, worker: WorkerConfig | None = None) -> str | None:
        if worker is not None:
            raw_cmd = worker.env.get("PI_CLI_COMMAND_JSON")
            if raw_cmd:
                try:
                    parsed = json.loads(raw_cmd)
                    if (
                        isinstance(parsed, list)
                        and parsed
                        and all(isinstance(x, str) and x.strip() for x in parsed)
                    ):
                        return parsed[0]
                except (ValueError, TypeError):
                    pass
            configured = (worker.env.get("PI_CLI") or "").strip()
            if configured:
                return configured
        return "pi"

    def _local_command_argv(self, worker: WorkerConfig | None = None) -> list[str]:
        """Return the pi invocation prefix, honoring PI_CLI_COMMAND_JSON."""
        raw = worker.env.get("PI_CLI_COMMAND_JSON") if worker else None
        if raw:
            try:
                parsed = json.loads(raw)
                if (
                    isinstance(parsed, list)
                    and parsed
                    and all(isinstance(x, str) and x.strip() for x in parsed)
                ):
                    return parsed
            except (ValueError, TypeError):
                pass
        return [self.local_binary(worker) or "pi"]

    def _has_custom_provider(self, worker: WorkerConfig) -> bool:
        env = worker.env
        return all(
            bool(str(env.get(k, "")).strip())
            for k in ("PI_MODEL", "PI_BASE_URL", "PI_API_KEY", "PI_PROVIDER_API")
        )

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
        watch_dir = (
            self._session_dir(
                worker,
                local=True,
                project_id=project_id,
                execution_id=execution_id,
                session_root=session_root,
            )
            if self.local
            else None
        )
        if self.local and self._has_custom_provider(worker):
            return DriverResult(
                argv=self._custom_local_argv(
                    worker,
                    session,
                    tools="read,write,edit,bash,grep,find,ls,publish_milestone",
                    task_type="execute",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                env={"PI_CODING_AGENT_DIR": self._agent_dir(worker, local=True)},
                stdin_text=prompt,
            )
        if self.local:
            return DriverResult(
                argv=self._local_argv(
                    worker,
                    session,
                    tools="read,write,edit,bash,grep,find,ls,publish_milestone",
                    task_type="execute",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                stdin_text=prompt,
            )
        return self._container_invocation(
            worker,
            prompt,
            session,
            tools="read,write,edit,bash,grep,find,ls,publish_milestone",
            task_type="execute",
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )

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
        watch_dir = (
            self._session_dir(
                worker,
                local=True,
                project_id=project_id,
                execution_id=execution_id,
                session_root=session_root,
            )
            if self.local
            else None
        )
        if self.local and self._has_custom_provider(worker):
            return DriverResult(
                argv=self._custom_local_argv(
                    worker,
                    session,
                    tools="read",
                    task_type="decide",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                env={"PI_CODING_AGENT_DIR": self._agent_dir(worker, local=True)},
                stdin_text=prompt,
            )
        if self.local:
            return DriverResult(
                argv=self._local_argv(
                    worker,
                    session,
                    tools="read",
                    task_type="decide",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                stdin_text=prompt,
            )
        return self._container_invocation(
            worker,
            prompt,
            session,
            tools="read",
            task_type="decide",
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
        """Tool-free synthesis/repair run (`--no-tools`) on an existing session."""
        watch_dir = (
            self._session_dir(
                worker,
                local=True,
                project_id=project_id,
                execution_id=execution_id,
                session_root=session_root,
            )
            if self.local
            else None
        )
        if self.local and self._has_custom_provider(worker):
            return DriverResult(
                argv=self._custom_local_argv(
                    worker,
                    session,
                    tools=None,
                    task_type="execute",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                env={"PI_CODING_AGENT_DIR": self._agent_dir(worker, local=True)},
                stdin_text=prompt,
            )
        if self.local:
            return DriverResult(
                argv=self._local_argv(
                    worker,
                    session,
                    tools=None,
                    task_type="execute",
                    project_id=project_id,
                    execution_id=execution_id,
                    session_root=session_root,
                ),
                session=session,
                watch_dir=watch_dir,
                stdin_text=prompt,
            )
        return self._container_invocation(
            worker,
            prompt,
            session,
            tools=None,
            task_type="execute",
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )

    def _custom_local_argv(
        self,
        worker: WorkerConfig,
        session: str | None,
        *,
        tools: str | None,
        task_type: str | None = None,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> list[str]:
        """Local mode with custom provider: write models.json, run pi with --provider cairn."""
        env = worker.env
        agent_dir = self._agent_dir(worker, local=True)
        session_dir = self._session_dir(
            worker,
            local=True,
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )
        self._ensure_private_directory(agent_dir)
        self._ensure_private_directory(session_dir)

        models_path = os.path.join(agent_dir, "models.json")
        self._write_private_file(models_path, self._models_json(worker))

        is_execute = bool(tools) and "bash" in tools.split(",")
        tool_flags = ["--tools", tools] if tools else ["--no-tools"]
        argv = [
            *self._local_command_argv(worker),
            "--provider", "cairn",
            "--model", env["PI_MODEL"],
            "--mode", "json",
            "--session-dir", session_dir,
            "--no-extensions", "--no-prompt-templates", "--no-themes",
            *([] if is_execute else ["--no-skills", "--no-context-files"]),
            *tool_flags,
        ]
        thinking = self._thinking_level(worker, task_type=task_type)
        if thinking:
            argv.extend(["--thinking", thinking])
        if session:
            argv.extend(["--session", session])
        if is_execute:
            argv.extend(["-e", str(Path(__file__).with_name("pi_tool_timeout.mjs"))])
            argv.extend(["-e", str(Path(__file__).with_name("pi_milestone.mjs"))])
        argv.append("-p")

        # Credentials and PI_CODING_AGENT_DIR are passed in the subprocess
        # environment, and the prompt is delivered via stdin to avoid OS argv limits.
        return argv

    def _local_argv(
        self,
        worker: WorkerConfig,
        session: str | None,
        *,
        tools: str | None,
        task_type: str | None = None,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> list[str]:
        """Local mode without custom provider: use pi's own host configuration."""
        session_dir = self._session_dir(
            worker,
            local=True,
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )
        self._ensure_private_directory(session_dir)
        is_execute = bool(tools) and "bash" in tools.split(",")
        tool_flags = ["--tools", tools] if tools else ["--no-tools"]
        pi_argv = [
            "--mode", "json",
            "--session-dir", session_dir,
            "--no-extensions", "--no-prompt-templates", "--no-themes",
            *([] if is_execute else ["--no-skills", "--no-context-files"]),
            *tool_flags,
        ]
        model = (worker.env.get("PI_MODEL") or "").strip()
        if model:
            pi_argv.extend(["--model", model])
        thinking = self._thinking_level(worker, task_type=task_type)
        if thinking:
            pi_argv.extend(["--thinking", thinking])
        if session:
            pi_argv.extend(["--session", session])
        if is_execute:
            pi_argv.extend(["-e", str(Path(__file__).with_name("pi_tool_timeout.mjs"))])
            pi_argv.extend(["-e", str(Path(__file__).with_name("pi_milestone.mjs"))])
        pi_argv.append("-p")
        return [*self._local_command_argv(worker), *pi_argv]

    def _container_invocation(
        self,
        worker: WorkerConfig,
        prompt: str,
        session: str | None,
        *,
        tools: str | None,
        task_type: str | None = None,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> DriverResult:
        """Container mode: stage models.json and prompt as private files to avoid argv E2BIG."""
        agent_dir = PurePosixPath(self._agent_dir(worker, local=False))
        models_path = str(agent_dir / "models.json")
        prompt_path = str(agent_dir / f"prompt-{uuid.uuid4().hex}.txt")
        files = {
            models_path: self._models_json(worker),
            prompt_path: prompt,
        }
        if tools and "bash" in tools.split(","):
            files["/opt/cairn/pi_tool_timeout.mjs"] = (
                Path(__file__).with_name("pi_tool_timeout.mjs").read_text(encoding="utf-8")
            )
            files["/opt/cairn/pi_milestone.mjs"] = (
                Path(__file__).with_name("pi_milestone.mjs").read_text(encoding="utf-8")
            )
        return DriverResult(
            argv=self._container_argv(
                worker,
                prompt_path,
                session,
                tools=tools,
                task_type=task_type,
                project_id=project_id,
                execution_id=execution_id,
                session_root=session_root,
            ),
            session=session,
            files=files,
        )

    def _container_argv(
        self,
        worker: WorkerConfig,
        prompt_path: str,
        session: str | None,
        *,
        tools: str | None,
        task_type: str | None = None,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> list[str]:
        """Container mode: launch pi with agent dir and stdin-redirected staged prompt file."""
        env = worker.env
        session_dir = self._session_dir(
            worker,
            local=False,
            project_id=project_id,
            execution_id=execution_id,
            session_root=session_root,
        )
        argv = [
            "--provider", "cairn",
            "--model", env["PI_MODEL"],
            "--mode", "json",
        ]
        thinking = self._thinking_level(worker, task_type=task_type)
        if thinking:
            argv.extend(["--thinking", thinking])
        if session:
            argv.extend(["--session", session])
        argv.append("-p")
        return self._wrap_with_models(worker, prompt_path, session_dir, argv, tools=tools)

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
            event_type = event.get("type")
            if event_type in {"message", "message_end", "turn_end"}:
                message = event.get("message")
                if isinstance(message, dict) and message.get("role") == "assistant":
                    assistant_message = message
            elif event_type == "agent_end":
                messages = event.get("messages")
                if isinstance(messages, list):
                    for message in reversed(messages):
                        if isinstance(message, dict) and message.get("role") == "assistant":
                            assistant_message = message
                            break
        if assistant_message is None:
            detail = stderr.strip()
            suffix = f": {detail[:500]}" if detail else ""
            raise ValueError(f"Pi returned no assistant message{suffix}")

        stop_reason = assistant_message.get("stopReason")
        error_message = assistant_message.get("errorMessage")
        if stop_reason == "error" or error_message:
            detail = str(error_message or "unknown provider error").strip()
            raise RuntimeError(f"Pi assistant error: {detail}")

        content = assistant_message.get("content")
        if not isinstance(content, list):
            raise ValueError(f"Pi returned invalid assistant content (stopReason={stop_reason or 'unknown'})")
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
            raise ValueError(f"Pi returned no assistant text (stopReason={stop_reason or 'unknown'})")
        if stop_reason == "aborted":
            raise ValueError(f"Pi response was aborted (stopReason={stop_reason})")
        return response

    def _wrap_with_models(
        self,
        worker: WorkerConfig,
        prompt_path: str,
        session_dir: str,
        pi_argv: list[str],
        *,
        tools: str | None,
    ) -> list[str]:
        is_execute = bool(tools) and "bash" in tools.split(",")
        tool_flags = ["--tools", tools] if tools else ["--no-tools"]
        if is_execute:
            script = (
                'agent_dir="$1"\n'
                'prompt_file="$2"\n'
                'session_dir="$3"\n'
                "shift 3\n"
                'mkdir -p "$agent_dir" "$agent_dir/sessions"\n'
                'if ! mkdir -p "$session_dir" 2>/dev/null || [ ! -w "$session_dir" ]; then\n'
                '  session_dir="$agent_dir/sessions"\n'
                "fi\n"
                'exec 0<"$prompt_file"\n'
                'rm -f "$prompt_file"\n'
                'if [ -f /opt/cairn/pi_tool_timeout.mjs ]; then\n'
                '  if [ -f /opt/cairn/pi_milestone.mjs ]; then\n'
                '    exec env PI_CODING_AGENT_DIR="$agent_dir" pi -e /opt/cairn/pi_tool_timeout.mjs -e /opt/cairn/pi_milestone.mjs --session-dir "$session_dir" "$@"\n'
                '  fi\n'
                '  exec env PI_CODING_AGENT_DIR="$agent_dir" pi -e /opt/cairn/pi_tool_timeout.mjs --session-dir "$session_dir" "$@"\n'
                'fi\n'
                'if [ -f /opt/cairn/pi_milestone.mjs ]; then\n'
                '  exec env PI_CODING_AGENT_DIR="$agent_dir" pi -e /opt/cairn/pi_milestone.mjs --session-dir "$session_dir" "$@"\n'
                'fi\n'
                'exec env PI_CODING_AGENT_DIR="$agent_dir" pi --session-dir "$session_dir" "$@"\n'
            )
            argv = ["--no-extensions", "--no-prompt-templates", "--no-themes", *tool_flags]
        else:
            script = (
                'agent_dir="$1"\n'
                'prompt_file="$2"\n'
                'session_dir="$3"\n'
                "shift 3\n"
                'mkdir -p "$agent_dir" "$agent_dir/sessions"\n'
                'if ! mkdir -p "$session_dir" 2>/dev/null || [ ! -w "$session_dir" ]; then\n'
                '  session_dir="$agent_dir/sessions"\n'
                "fi\n"
                'exec 0<"$prompt_file"\n'
                'rm -f "$prompt_file"\n'
                'exec env PI_CODING_AGENT_DIR="$agent_dir" pi --session-dir "$session_dir" "$@"\n'
            )
            argv = [
                "--no-extensions", "--no-skills", "--no-prompt-templates",
                "--no-themes", "--no-context-files", *tool_flags,
            ]
        return [
            "/bin/sh", "-lc", script, "--",
            self._agent_dir(worker, local=False),
            prompt_path,
            session_dir,
            *argv, *pi_argv,
        ]

    @staticmethod
    def _thinking_level(worker: WorkerConfig, task_type: str | None = None) -> str | None:
        keys: list[str] = []
        if task_type == "decide":
            keys.append("PI_DECIDE_THINKING_LEVEL")
        elif task_type == "execute":
            keys.append("PI_EXECUTE_THINKING_LEVEL")
        keys.append("PI_THINKING_LEVEL")
        for key in keys:
            raw = (worker.env.get(key) or "").strip()
            if not raw or _ENV_PLACEHOLDER_RE.fullmatch(raw) is not None:
                continue
            level = raw.lower()
            if level not in PI_THINKING_LEVELS:
                allowed = ", ".join(sorted(PI_THINKING_LEVELS))
                raise ValueError(f"{key} must be one of: {allowed}")
            return level
        return None

    @staticmethod
    def _agent_dir(worker: WorkerConfig, *, local: bool = False) -> str:
        configured = (worker.env.get("PI_CODING_AGENT_DIR") or "").strip()
        if configured:
            return configured if local else configured.replace("\\", "/")
        if local and os.name != "posix":
            return os.path.join(tempfile.gettempdir(), "rabbit-pi", worker.name)
        return str(PurePosixPath("/tmp/rabbit-pi") / worker.name)

    @staticmethod
    def _is_safe_session_segment(value: str | None) -> bool:
        return bool(
            isinstance(value, str)
            and value not in {"", ".", ".."}
            and _SAFE_SESSION_SEGMENT_RE.fullmatch(value)
        )

    @staticmethod
    def _normalize_container_root(raw: str | None) -> str | None:
        if not raw:
            return None
        normalized = raw.replace("\\", "/").strip().rstrip("/")
        if (
            not normalized
            or not normalized.startswith("/")
            or normalized == "/"
            or ".." in PurePosixPath(normalized).parts
        ):
            return None
        return normalized

    @staticmethod
    def _shared_session_root(*, local: bool, session_root: str | None = None) -> str | None:
        if local:
            explicit = (session_root or "").strip()
            if explicit:
                return os.path.expanduser(explicit)
            configured = (os.environ.get("CAIRN_PI_SESSION_ROOT") or "").strip()
            if configured:
                return os.path.expanduser(configured)
            if os.name != "posix":
                return os.path.join(tempfile.gettempdir(), "rabbit-pi")
            return "/tmp/rabbit-pi"
        explicit_norm = PiDriver._normalize_container_root(session_root)
        if explicit_norm:
            return explicit_norm
        configured_norm = PiDriver._normalize_container_root(os.environ.get("CAIRN_PI_SESSION_ROOT"))
        if configured_norm:
            return configured_norm
        if (os.environ.get("CAIRN_PI_SESSION_VOLUME") or "").strip():
            return "/cairn/sessions"
        return None

    @staticmethod
    def _session_dir(
        worker: WorkerConfig,
        *,
        local: bool = False,
        project_id: str | None = None,
        execution_id: str | None = None,
        session_root: str | None = None,
    ) -> str:
        if (
            PiDriver._is_safe_session_segment(project_id)
            and PiDriver._is_safe_session_segment(execution_id)
        ):
            shared_root = PiDriver._shared_session_root(local=local, session_root=session_root)
            if shared_root:
                assert project_id is not None and execution_id is not None
                if local:
                    return os.path.join(shared_root, project_id, execution_id)
                return str(PurePosixPath(shared_root) / project_id / execution_id)
        base = PiDriver._agent_dir(worker, local=local)
        if local:
            return os.path.join(base, "sessions")
        return str(PurePosixPath(base) / "sessions")

    @staticmethod
    def _ensure_private_directory(path: str) -> None:
        os.makedirs(path, mode=0o700, exist_ok=True)
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass

    @staticmethod
    def _write_private_file(path: str, content: str) -> None:
        parent = os.path.dirname(path) or "."
        fd, tmp_path = tempfile.mkstemp(prefix=".models.", suffix=".tmp", dir=parent)
        try:
            if os.name == "posix":
                os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(content)
            os.replace(tmp_path, path)
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
        except Exception:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    @staticmethod
    def _iter_events(stdout: str) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for line in stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                events.append(payload)
        return events

    @staticmethod
    def _models_json(worker: WorkerConfig) -> str:
        env = worker.env
        model: dict[str, Any] = {
            "id": env["PI_MODEL"],
            "name": env["PI_MODEL"],
        }
        context_window = (env.get("PI_MODEL_CONTEXT_WINDOW") or "").strip()
        if context_window and _ENV_PLACEHOLDER_RE.fullmatch(context_window) is None:
            model["contextWindow"] = int(context_window)
        max_tokens = (env.get("PI_MODEL_MAX_TOKENS") or "").strip()
        if max_tokens and _ENV_PLACEHOLDER_RE.fullmatch(max_tokens) is None:
            model["maxTokens"] = int(max_tokens)
        if (env.get("PI_MODEL_REASONING") or "").strip().lower() in {"1", "true", "yes"}:
            model["reasoning"] = True
            extended = sorted(
                {
                    lvl
                    for lvl in (
                        PiDriver._thinking_level(worker, task_type="decide"),
                        PiDriver._thinking_level(worker, task_type="execute"),
                    )
                    if lvl in {"xhigh", "max"}
                }
            )
            if extended:
                model["thinkingLevelMap"] = {lvl: lvl for lvl in extended}

        provider: dict[str, Any] = {
            "baseUrl": env["PI_BASE_URL"],
            "api": env["PI_PROVIDER_API"],
            # Pi 0.84 treats an environment-variable name as a literal API key.
            # Write the configured value so custom providers work consistently.
            "apiKey": env["PI_API_KEY"],
            "models": [model],
        }
        # Optional provider headers (e.g. a User-Agent required by an API
        # gateway). Values are literal strings supplied by the operator.
        headers_json = (env.get("PI_PROVIDER_HEADERS_JSON") or "").strip()
        if headers_json:
            headers = json.loads(headers_json)
            if not isinstance(headers, dict) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in headers.items()
            ):
                raise ValueError("PI_PROVIDER_HEADERS_JSON must be a JSON object of string values")
            provider["headers"] = headers
        if env.get("PI_PROVIDER_AUTH_HEADER", "").lower() in {"1", "true", "yes"}:
            provider["authHeader"] = True
        payload = {"providers": {"cairn": provider}}
        return json.dumps(payload, ensure_ascii=True, separators=(",", ":"))
