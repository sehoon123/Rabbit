from __future__ import annotations

import copy
import json
import os
import re
import secrets
import tempfile
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, ValidationError

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.server import db
from cairn.server.routers.auth import _ensure_users_table, _hash_password, current_user
from cairn.server.routers.projects import (
    ReopenBody,
    TitleBody,
    _build_timeline_events,
    export_project_data,
    get_project_execution_trace,
    list_project_execution_traces,
    reopen_project as _reopen_project_impl,
    update_project_title as _update_project_title_impl,
)
from cairn.server.routers.steps import conclude_step_atomic
from cairn.server.services import lease_expired, utcnow

router = APIRouter(prefix="/api", tags=["web-api"])
report_router = APIRouter(tags=["web-api"])

_SCHEDULER_STATE_LOCK = threading.Lock()
_scheduler_state: dict = {}

_WORKER_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_SECRET_ENV_KEY_RE = re.compile(r"(API_KEY|TOKEN|SECRET|PASSWORD|HEADERS_JSON|AUTHORIZATION)", re.IGNORECASE)
_ENV_PLACEHOLDER_RE = re.compile(r"^\$\{[A-Z_][A-Z0-9_]*\}$")
_MASKED_SECRET_VALUES = {"***", "****", "******", "••••••••", "[masked]", "[redacted]"}

_FINDING_KEYWORDS = (
    "password",
    "credential",
    "injection",
    "vulnerability",
    "admin",
    "rce",
    "xss",
    "ssrf",
    "비밀번호",
    "자격",
    "취약",
    "관리자",
    "권한",
    "토큰",
    "주입",
)


def _dispatch_yaml_path() -> Path:
    for var in ("CAIRN_DISPATCH_CONFIG", "CAIRN_REPORT_COMPOSER_CONFIG_PATH"):
        configured = os.environ.get(var)
        if configured:
            return Path(configured).expanduser()
    mac_path = Path.home() / "Library" / "Application Support" / "Rabbit" / "local" / "dispatch.yaml"
    if mac_path.is_file():
        return mac_path
    return Path.home() / ".config" / "rabbit" / "dispatch.yaml"


def _read_dispatch_config() -> dict:
    path = _dispatch_yaml_path()
    if not path.is_file():
        return {}
    try:
        import yaml
        with open(path, encoding="utf-8") as f:
            loaded = yaml.safe_load(f)
            return loaded if isinstance(loaded, dict) else {}
    except Exception:
        return {}


def _write_text_atomic(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            tmp.write(text)
            tmp.flush()
            tmp_path = Path(tmp.name)
        os.replace(tmp_path, path)
        tmp_path = None
    except OSError:
        # Single-file Docker bind mounts can raise EBUSY/EXDEV on atomic rename.
        path.write_text(text, encoding="utf-8")
    finally:
        if tmp_path is not None:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def _write_dispatch_config(config: dict) -> None:
    import yaml
    rendered = yaml.safe_dump(config, default_flow_style=False, allow_unicode=True, sort_keys=False)
    _write_text_atomic(_dispatch_yaml_path(), rendered)


def _configured_workers() -> list[dict]:
    workers = _read_dispatch_config().get("workers", [])
    return workers if isinstance(workers, list) else []


def _dispatch_workers() -> list[dict]:
    """Read worker definitions and overlay actual execution status."""
    status_available = True
    now = utcnow()
    active_by_worker: dict[str, list[str]] = defaultdict(list)
    try:
        with db.get_conn() as conn:
            for row in conn.execute(
                "SELECT worker, step_id, project_id, kind, lease_expires_at FROM executions "
                "WHERE status IN ('claimed', 'running')"
            ).fetchall():
                if lease_expired(row["lease_expires_at"], now):
                    continue
                task_label = (
                    f"{row['kind']} {row['project_id']}/{row['step_id']}"
                    if row["step_id"]
                    else f"{row['kind']} {row['project_id']}"
                )
                active_by_worker[row["worker"]].append(task_label)
            completed = {
                row["worker"]: row["cnt"]
                for row in conn.execute(
                    "SELECT worker, COUNT(*) as cnt FROM executions "
                    "WHERE status = 'succeeded' GROUP BY worker"
                ).fetchall()
            }
    except Exception:
        active_by_worker = defaultdict(list)
        completed = {}
        status_available = False
    result = []
    for worker in _configured_workers():
        if not isinstance(worker, dict):
            continue
        raw_name = worker.get("name")
        name = raw_name if isinstance(raw_name, str) and raw_name else "unknown"
        tasks = active_by_worker.get(name, [])
        result.append({
            "name": name,
            "type": worker.get("type", "pi"),
            "enabled": worker.get("enabled", True),
            "status": (
                "unknown" if not status_available
                else "busy" if tasks
                else "idle" if worker.get("enabled", True) else "disabled"
            ),
            "task_types": worker.get("task_types", []),
            "max_running": worker.get("max_running", 1),
            "current_task": ", ".join(tasks) if tasks else None,
            "current_tasks": tasks,
            "last_heartbeat_seconds_ago": None,
            "tasks_completed": completed.get(name, 0),
        })
    return result


# ── Scheduler state ─────────────────────────────────────────────────


@report_router.post("/scheduler/state")
def post_scheduler_state(state: dict):
    global _scheduler_state
    snapshot = dict(state)
    snapshot["_received_at"] = time.time()
    with _SCHEDULER_STATE_LOCK:
        _scheduler_state = snapshot
    return {"ok": True}


@router.get("/scheduler/state")
def get_scheduler_state():
    with _SCHEDULER_STATE_LOCK:
        snapshot = dict(_scheduler_state)
    if not snapshot:
        return {
            "reported_at": None,
            "stale": True,
            "decide_queue": [],
            "decide_running": [],
        }
    age = max(0.0, time.time() - snapshot.get("_received_at", 0))
    result = {
        key: value for key, value in snapshot.items()
        if key != "_received_at"
    }
    result["stale"] = age > 30
    result["age_seconds"] = round(age, 1)
    return result


# ── Workers ─────────────────────────────────────────────────────────

def _default_pi_session_root() -> Path:
    configured = os.environ.get("CAIRN_PI_SESSION_ROOT")
    if configured:
        return Path(configured).expanduser()
    if os.name != "posix":
        return Path(tempfile.gettempdir()) / "rabbit-pi"
    return Path("/tmp/rabbit-pi")


PI_SESSION_ROOT = _default_pi_session_root()

PROGRESS_RE = re.compile(
    r"^\[(?P<mark>[.*+!])\]\s+(?P<done>\d+)/(?P<total>\d+)\s+(?P<rate>[\d.]+)/s"
)
_SLEEP_RE = re.compile(r"\bsleep\s+(\d+(?:\.\d+)?)")


def summarize_output(text: str, max_tail_lines: int = 6, max_chars: int = 600) -> dict:
    """Keep the newest log lines and separately extract the newest progress sample."""
    lines = [line for line in text.splitlines() if line.strip()]
    progress = None
    for line in reversed(lines):
        match = PROGRESS_RE.match(line)
        if match:
            done = int(match["done"])
            total = int(match["total"])
            rate = float(match["rate"])
            progress = {
                "line": line,
                "done": done,
                "total": total,
                "rate_per_s": rate,
                "percent": round(100.0 * done / max(1, total), 1),
                "eta_seconds": int((total - done) / max(0.1, rate)),
            }
            break
    tail = "\n".join(lines[-max_tail_lines:])[-max_chars:]
    return {
        "tail": tail,
        "total_chars": len(text),
        "line_count": len(lines),
        "truncated": len(text) > len(tail),
        "progress": progress,
        "is_error": "Command exited with code" in text,
    }


def classify_error(text: str, is_error: bool) -> str:
    if "Command timed out after" in text:
        return "blind_window"
    if not is_error and "Command exited with code" not in text:
        return "none"
    if "No such file or directory" in text or "cannot access" in text:
        return "noise"
    if "Traceback" in text or "command not found" in text:
        return "bug"
    if "NETERR" in text or "Connection" in text:
        return "infra"
    return "nonzero_exit"


def _iso_datetime(value: object) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _age_seconds(value: object, now: datetime) -> int | None:
    parsed = _iso_datetime(value)
    if parsed is None:
        return None
    return max(0, int((now - parsed).total_seconds()))


def _tool_arguments(item: dict) -> dict | str:
    value = item.get("arguments", item.get("input", {}))
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
            return decoded if isinstance(decoded, (dict, str)) else str(decoded)
        except json.JSONDecodeError:
            return value
    return value if isinstance(value, dict) else str(value)


def _command_summary(arguments: dict | str) -> str:
    if isinstance(arguments, dict):
        value = arguments.get("command") or arguments.get("path")
        if value is None and arguments:
            value = next(iter(arguments.values()))
    else:
        value = arguments
    return " ".join(str(value or "").split())[:200]


def _event_base(line_number: int, content_index: int, data: dict, message: dict | None = None) -> dict:
    message = message or {}
    return {
        "id": f"{line_number}:{content_index}",
        "timestamp": data.get("timestamp") or message.get("timestamp"),
        "durationMs": message.get("durationMs", data.get("durationMs")),
    }


@router.get("/workers")
def list_workers():
    return _dispatch_workers()


@router.get("/workers/{worker_name}/session")
def worker_session(worker_name: str, limit: int = 60):
    """Return classified events and current state from the latest Pi session."""
    if (
        worker_name in {"", ".", ".."}
        or not _WORKER_NAME_RE.fullmatch(worker_name)
        or Path(worker_name).name != worker_name
    ):
        return {"events": [], "error": "no session directory"}
    session_dir = PI_SESSION_ROOT / worker_name / "sessions"
    try:
        root_resolved = PI_SESSION_ROOT.resolve()
        session_dir_resolved = session_dir.resolve()
        if not session_dir_resolved.is_relative_to(root_resolved):
            return {"events": [], "error": "no session directory"}
    except OSError:
        return {"events": [], "error": "no session directory"}
    if not session_dir.is_dir():
        return {"events": [], "error": "no session directory"}

    events: list[dict] = []
    pending_calls: dict[str, dict] = {}
    latest_progress: dict | None = None
    latest_thinking: dict | None = None
    latest_assistant_text: dict | None = None
    last_message_role: str | None = None
    started_at = None
    cwd = ""
    model = None
    thinking_level = None
    message_count = 0
    tool_call_count = 0
    tool_error_count = 0
    thinking_count = 0
    parse_warning = None
    last_record_timestamp = None

    try:
        files = sorted(session_dir.glob("*.jsonl"), key=lambda file: file.stat().st_mtime)
        if not files:
            return {"events": [], "error": "no sessions"}

        latest = files[-1]
        if not latest.resolve().is_relative_to(session_dir_resolved):
            return {"events": [], "error": "no sessions"}
        with latest.open(encoding="utf-8", errors="replace") as session_file:
            lines = session_file.readlines()
        for line_number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                data = json.loads(line)
            except json.JSONDecodeError as exc:
                # A producer can be observed between writing the final record and newline.
                if line_number == len(lines):
                    parse_warning = "latest record is incomplete"
                    continue
                parse_warning = f"record {line_number} could not be read: {exc.msg}"
                continue
            if not isinstance(data, dict):
                continue

            record_timestamp = data.get("timestamp")
            if record_timestamp:
                last_record_timestamp = record_timestamp
            event_type = data.get("type")
            if event_type == "session":
                started_at = record_timestamp
                cwd = data.get("cwd", "")
                events.append({
                    **_event_base(line_number, 0, data),
                    "kind": "session_start",
                    "cwd": cwd,
                })
                continue
            if event_type == "model_change":
                model = data.get("modelId")
                continue
            if event_type == "thinking_level_change":
                thinking_level = data.get("thinkingLevel")
                continue
            if event_type != "message":
                continue

            message_count += 1
            message = data.get("message", {})
            if not isinstance(message, dict):
                continue
            role = message.get("role", "unknown")
            last_message_role = role
            content = message.get("content", [])
            if isinstance(content, str):
                content = [{"type": "text", "text": content}]
            if not isinstance(content, list):
                content = []
            if role == "toolResult" and not content and message.get("toolCallId"):
                pending_calls.pop(str(message["toolCallId"]), None)

            for content_index, item in enumerate(content):
                if not isinstance(item, dict):
                    continue
                item_type = item.get("type")
                base = _event_base(line_number, content_index, data, message)

                if item_type == "thinking" and item.get("thinking"):
                    full_text = str(item["thinking"])
                    event = {
                        **base,
                        "kind": "thinking",
                        "role": role,
                        "text": full_text[:400],
                        "total_chars": len(full_text),
                        "truncated": len(full_text) > 400,
                    }
                    events.append(event)
                    latest_thinking = event
                    thinking_count += 1
                    continue

                if item_type in {"toolCall", "toolUse"}:
                    arguments = _tool_arguments(item)
                    command = _command_summary(arguments)
                    call_id = str(item.get("id") or f"{line_number}:{content_index}")
                    event = {
                        **base,
                        "kind": "tool_call",
                        "role": role,
                        "toolName": item.get("name", "unknown"),
                        "toolCallId": call_id,
                        "arguments": arguments,
                        "command": command,
                    }
                    events.append(event)
                    pending_calls[call_id] = event
                    tool_call_count += 1
                    continue

                if item_type == "toolResult":
                    nested = item.get("content")
                    if isinstance(nested, str):
                        text = nested
                    elif isinstance(nested, list):
                        text = "".join(
                            str(part.get("text", ""))
                            for part in nested
                            if isinstance(part, dict)
                        )
                    else:
                        text = ""
                    result_message = {
                        **message,
                        "toolName": item.get("toolName", message.get("toolName")),
                        "toolCallId": item.get("toolCallId", message.get("toolCallId")),
                        "isError": item.get("isError", message.get("isError", False)),
                        "durationMs": item.get("durationMs", message.get("durationMs")),
                    }
                    base = _event_base(line_number, content_index, data, result_message)
                elif item_type == "text" and role == "toolResult":
                    text = str(item.get("text", ""))
                    result_message = message
                else:
                    text = ""
                    result_message = message

                if item_type == "toolResult" or (role == "toolResult" and item_type == "text"):
                    summary = summarize_output(text)
                    error_class = classify_error(text, bool(result_message.get("isError")))
                    call_id = result_message.get("toolCallId")
                    event = {
                        **base,
                        "kind": "error" if error_class != "none" else "tool_result",
                        "role": role,
                        "toolName": result_message.get("toolName"),
                        "toolCallId": call_id,
                        "isError": bool(result_message.get("isError")),
                        "durationMs": result_message.get("durationMs", base.get("durationMs")),
                        "error_class": error_class,
                        **summary,
                    }
                    events.append(event)
                    if error_class != "none":
                        tool_error_count += 1
                    if call_id:
                        pending_calls.pop(str(call_id), None)
                    if summary["progress"]:
                        latest_progress = {
                            **summary["progress"],
                            "observed_at": base.get("timestamp"),
                            "source_tool_call_id": call_id,
                        }
                    continue

                if item_type == "text" and item.get("text"):
                    full_text = str(item["text"])
                    is_json = False
                    try:
                        json.loads(full_text)
                        is_json = True
                    except (json.JSONDecodeError, TypeError):
                        pass
                    if role == "user" and len(full_text) > 1000:
                        kind = "task_prompt"
                        text = full_text
                    elif role == "assistant" and (len(full_text) >= 1500 or is_json):
                        kind = "final_answer"
                        text = full_text
                    else:
                        kind = "assistant_text"
                        text = full_text[:800]
                    event = {
                        **base,
                        "kind": kind,
                        "role": role,
                        "text": text,
                        "total_chars": len(full_text),
                        "truncated": len(text) < len(full_text),
                    }
                    events.append(event)
                    if role == "assistant":
                        latest_assistant_text = event

        file_mtime = datetime.fromtimestamp(latest.stat().st_mtime, timezone.utc)
    except OSError as exc:
        return {"events": [], "error": str(exc)}

    now = datetime.now(timezone.utc)
    file_mtime_age = max(0, int((now - file_mtime).total_seconds()))
    pending_call = max(
        pending_calls.values(),
        key=lambda event: event["id"].split(":")[0].zfill(12) + event["id"].split(":")[-1].zfill(6),
        default=None,
    )
    if pending_call:
        phase = "tool_running"
        phase_since = pending_call.get("timestamp")
    elif last_message_role in {"toolResult", "user"}:
        phase = "thinking"
        phase_since = last_record_timestamp
    else:
        phase = "idle"
        phase_since = (latest_assistant_text or {}).get("timestamp") or last_record_timestamp

    current_action = None
    if pending_call:
        sleep_match = _SLEEP_RE.search(pending_call.get("command", ""))
        expected_seconds = min(float(sleep_match.group(1)) + 2, 46) if sleep_match else None
        current_action = {
            "kind": "tool",
            "tool": pending_call.get("toolName"),
            "toolCallId": pending_call.get("toolCallId"),
            "command": pending_call.get("command"),
            "summary": pending_call.get("command"),
            "started_at": pending_call.get("timestamp"),
            "expected_seconds": expected_seconds,
        }
    elif phase == "thinking":
        current_action = {
            "kind": "generation",
            "summary": (latest_thinking or {}).get("text", "Generating the next response"),
            "started_at": phase_since,
        }

    last_event_at = last_record_timestamp
    elapsed_seconds = None
    start_dt = _iso_datetime(started_at)
    if start_dt is not None:
        elapsed_seconds = max(0, int((now - start_dt).total_seconds()))

    limit = min(max(limit, 1), 200)
    result = {
        "worker": worker_name,
        "session_file": latest.name,
        "session_id": latest.stem,
        "session_started_at": started_at,
        "cwd": cwd,
        "model": model,
        "thinking_level": thinking_level,
        "elapsed_seconds": elapsed_seconds,
        "phase": phase,
        "phase_since": phase_since,
        "phase_age_seconds": _age_seconds(phase_since, now),
        "stalled": phase in {"tool_running", "thinking"} and file_mtime_age > 120,
        "last_event_at": last_event_at,
        "last_event_age_seconds": _age_seconds(last_event_at, now),
        "file_mtime_age_seconds": file_mtime_age,
        "current_action": current_action,
        "progress": latest_progress,
        "events": events[-limit:],
        "total_events": len(events),
        "counters": {
            "messages": message_count,
            "tool_calls": tool_call_count,
            "tool_errors": tool_error_count,
            "thinking_blocks": thinking_count,
        },
        "server_now": now.isoformat().replace("+00:00", "Z"),
    }
    if parse_warning:
        result["warning"] = parse_warning
    return result


@router.get("/workers/observability")
def workers_observability():
    workers = _dispatch_workers()
    status_available = all(worker["status"] != "unknown" for worker in workers)
    if not status_available:
        return {
            "summary": {
                "total": len(workers),
                "online": None,
                "busy": None,
                "idle": None,
                "offline": None,
            }
        }
    busy = sum(1 for worker in workers if worker["status"] == "busy")
    idle = sum(1 for worker in workers if worker["status"] == "idle")
    online = busy + idle
    return {
        "summary": {
            "total": len(workers),
            "online": online,
            "busy": busy,
            "idle": idle,
            "offline": len(workers) - online,
        }
    }


def _mask_env_mapping(env: object) -> object:
    if not isinstance(env, dict):
        return env
    masked = {}
    for key, val in env.items():
        if (
            _SECRET_ENV_KEY_RE.search(str(key))
            and isinstance(val, str)
            and val.strip()
            and _ENV_PLACEHOLDER_RE.fullmatch(val.strip()) is None
        ):
            masked[key] = "***"
        else:
            masked[key] = val
    return masked


def _mask_config_secrets(config: dict) -> dict:
    sanitized = copy.deepcopy(config)
    if isinstance(sanitized.get("common_env"), dict):
        sanitized["common_env"] = _mask_env_mapping(sanitized["common_env"])
    workers = sanitized.get("workers")
    if isinstance(workers, list):
        for worker in workers:
            if isinstance(worker, dict) and isinstance(worker.get("env"), dict):
                worker["env"] = _mask_env_mapping(worker["env"])
    return sanitized


@router.get("/workers/config")
def workers_config():
    """Return a secret-masked YAML config and parsed workers for the UI."""
    import yaml
    config = _read_dispatch_config()
    sanitized = _mask_config_secrets(config)
    path = _dispatch_yaml_path()
    raw = (
        yaml.safe_dump(sanitized, default_flow_style=False, allow_unicode=True, sort_keys=False)
        if sanitized
        else ""
    )
    workers = sanitized.get("workers", [])
    return {
        "config": raw,
        "source": str(path),
        "workers": workers if isinstance(workers, list) else [],
        "server": sanitized.get("server", ""),
        "runtime": sanitized.get("runtime", {}),
    }


class WorkerEntry(BaseModel):
    name: str = ""
    type: str = "pi"
    enabled: bool = True
    task_types: list[str] = []
    max_running: int = 1
    priority: int = 0
    env: dict[str, str] = {}


class WorkersConfigUpdate(BaseModel):
    """Accepts the format the UI sends: a list of worker objects."""
    workers: list[WorkerEntry] = []
    config: str = ""  # legacy: raw YAML string


class WorkersConfigTestBody(BaseModel):
    worker: dict = {}
    config: str = ""


def _preserve_existing_secrets(existing_workers: list[dict], incoming_workers: list[dict]) -> list[dict]:
    existing_by_name = {
        worker["name"]: worker.get("env") or {}
        for worker in existing_workers
        if isinstance(worker, dict) and isinstance(worker.get("name"), str) and worker.get("name")
    }
    merged: list[dict] = []
    for worker in incoming_workers:
        if not isinstance(worker, dict):
            merged.append(copy.deepcopy(worker))
            continue
        worker_copy = copy.deepcopy(worker)
        worker_name = worker_copy.get("name")
        existing_env = existing_by_name.get(worker_name, {}) if isinstance(worker_name, str) else {}
        env = worker_copy.get("env")
        if isinstance(env, dict) and isinstance(existing_env, dict):
            for key, old_val in existing_env.items():
                if not _SECRET_ENV_KEY_RE.search(str(key)) or not old_val:
                    continue
                new_val = env.get(key)
                if new_val is None or str(new_val).strip() == "" or str(new_val).strip() in _MASKED_SECRET_VALUES:
                    env[key] = old_val
        merged.append(worker_copy)
    return merged


def _preserve_common_env_secrets(existing_common: object, incoming_common: object) -> object:
    if not isinstance(existing_common, dict) or not isinstance(incoming_common, dict):
        return incoming_common
    merged = dict(incoming_common)
    for key, old_val in existing_common.items():
        if not _SECRET_ENV_KEY_RE.search(str(key)) or not old_val:
            continue
        new_val = merged.get(key)
        if new_val is None or str(new_val).strip() == "" or str(new_val).strip() in _MASKED_SECRET_VALUES:
            merged[key] = old_val
    return merged


def _validate_dispatch_mapping(config: dict) -> DispatchConfig:
    # Never expand server os.environ placeholders on untrusted HTTP request payloads;
    # runtime expansion happens only inside DispatchConfig.load() on the dispatcher host.
    return DispatchConfig.model_validate(copy.deepcopy(config))


def _format_config_error(exc: Exception) -> str:
    """Format validation errors without echoing input_value (which may contain restored secrets)."""
    if isinstance(exc, ValidationError):
        parts = []
        for err in exc.errors():
            loc = ".".join(str(part) for part in err.get("loc", ()))
            msg = str(err.get("msg", "invalid value"))
            parts.append(f"{loc}: {msg}" if loc else msg)
        return "; ".join(parts) or "invalid configuration"
    return str(exc)


@router.put("/workers/config")
def update_workers_config(body: WorkersConfigUpdate):
    """Update worker definitions in dispatch.yaml.

    Accepts either a workers list (from the UI) or a raw config string.
    When given a workers list, merges it into the existing config so
    non-worker settings (server, runtime, tasks) are preserved.
    """
    path = _dispatch_yaml_path()
    path.parent.mkdir(parents=True, exist_ok=True)

    if body.workers:
        # UI sends worker objects — merge into existing config.
        config = _read_dispatch_config()
        existing_workers = config.get("workers", [])
        if not isinstance(existing_workers, list):
            existing_workers = []
        config["workers"] = _preserve_existing_secrets(
            existing_workers,
            [worker.model_dump() for worker in body.workers],
        )
        try:
            _validate_dispatch_mapping(config)
        except (ValueError, ValidationError) as exc:
            raise HTTPException(422, f"Invalid dispatcher configuration: {_format_config_error(exc)}") from exc
        _write_dispatch_config(config)
    elif body.config:
        # Legacy: raw YAML string (restore any masked secret placeholders from existing config)
        import yaml
        try:
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                raise ValueError("expected a mapping")
            existing = _read_dispatch_config()
            if "common_env" in parsed and isinstance(existing.get("common_env"), dict):
                parsed["common_env"] = _preserve_common_env_secrets(existing.get("common_env"), parsed.get("common_env"))
            if isinstance(parsed.get("workers"), list) and isinstance(existing.get("workers"), list):
                parsed["workers"] = _preserve_existing_secrets(existing["workers"], parsed["workers"])
            _validate_dispatch_mapping(parsed)
        except (yaml.YAMLError, ValueError, ValidationError) as exc:
            raise HTTPException(422, f"Invalid dispatcher configuration: {_format_config_error(exc)}") from exc
        _write_dispatch_config(parsed)
    else:
        raise HTTPException(422, "No workers or config provided")

    return {"accepted": True, **workers_config()}


@router.post("/workers/config/test")
def test_workers_config(body: WorkersConfigTestBody):
    """Validate a worker configuration without saving."""
    if body.config:
        import yaml
        try:
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                return {"accepted": False, "valid": False, "ok": False, "error": "Expected a mapping"}
            existing = _read_dispatch_config()
            if "common_env" in parsed and isinstance(existing.get("common_env"), dict):
                parsed["common_env"] = _preserve_common_env_secrets(existing.get("common_env"), parsed.get("common_env"))
            if isinstance(parsed.get("workers"), list) and isinstance(existing.get("workers"), list):
                parsed["workers"] = _preserve_existing_secrets(existing["workers"], parsed["workers"])
            _validate_dispatch_mapping(parsed)
            return {"accepted": True, "valid": True, "ok": True}
        except (yaml.YAMLError, ValueError, ValidationError) as exc:
            return {"accepted": False, "valid": False, "ok": False, "error": _format_config_error(exc)}

    if body.worker:
        worker_name = body.worker.get("name", "")
        try:
            # Normalize through WorkerEntry (matching PUT /workers/config) so UI-only
            # metadata fields like pi_execute_backend / secret_env_keys are ignored.
            normalized_worker = WorkerEntry.model_validate(body.worker).model_dump()
            existing = _read_dispatch_config()
            existing_workers = existing.get("workers", [])
            if isinstance(existing_workers, list):
                normalized_worker = _preserve_existing_secrets(
                    existing_workers, [normalized_worker],
                )[0]
            validated = WorkerConfig.model_validate(normalized_worker)
            return {"accepted": True, "valid": True, "ok": True, "worker_name": validated.name}
        except (ValueError, ValidationError) as exc:
            return {
                "accepted": False,
                "valid": False,
                "ok": False,
                "worker_name": worker_name,
                "error": _format_config_error(exc),
            }

    return {"accepted": False, "valid": False, "ok": False, "error": "No config or worker provided"}


# ── Vulnerabilities ──────────────────────────────────────────────────

@router.get("/vulnerabilities")
def list_vulnerabilities(project_id: str | None = None):
    with db.get_conn() as conn:
        if project_id:
            rows = conn.execute(
                "SELECT findings.*, projects.title AS project_name FROM findings "
                "JOIN projects ON projects.id=findings.project_id "
                "WHERE findings.project_id=? "
                "ORDER BY findings.created_at DESC, findings.id DESC LIMIT 200",
                (project_id,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT findings.*, projects.title AS project_name FROM findings "
                "JOIN projects ON projects.id=findings.project_id "
                "ORDER BY findings.created_at DESC, findings.id DESC LIMIT 200"
            ).fetchall()
    return [
        {
            "id": row["id"],
            "fact_id": row["fact_id"],
            "project_id": row["project_id"],
            "project_name": row["project_name"],
            "kind": row["kind"],
            "title": row["title"],
            "description": row["description"],
            "severity": row["severity"],
            "verification": row["verification"],
            "verification_detail": row["verification_detail"],
            "discovered_at": row["created_at"],
            "review_status": "pending",
            "data": {
                "step_id": row["step_id"],
                "location": row["location"],
                "evidence_artifact_id": row["evidence_artifact_id"],
            },
        }
        for row in rows
    ]


class VulnBatchBody(BaseModel):
    ids: list[str] = []
    status: str = "confirmed"


@router.post("/vulnerabilities/batch/status")
def vuln_batch_status(body: VulnBatchBody):
    return {"accepted": False, "error": "Review status persistence is not supported"}


@router.get("/vulnerabilities/export-records")
def vuln_export(project_id: str | None = None):
    return list_vulnerabilities(project_id=project_id)


# ── Audit ────────────────────────────────────────────────────────────

@router.get("/audit")
def list_audit(limit: int = 100):
    limit = max(1, min(limit, 500))
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, kind, worker, project_id, created_at FROM executions "
            "ORDER BY created_at DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return [
        {
            "id": row["id"],
            "action": row["kind"],
            "actor": row["worker"],
            "summary": f"{row['kind']} on {row['project_id']}",
            "detail": "",
            "target": row["project_id"],
            "created_at": row["created_at"],
        }
        for row in rows
    ]


# ── Notifications ────────────────────────────────────────────────────

@router.get("/notifications")
def list_notifications(limit: int = 50):
    return []


@router.get("/notifications/unread-count")
def unread_count():
    return {"count": 0}


class NotifReadBody(BaseModel):
    ids: list[str] = []


@router.post("/notifications/read")
def mark_read(body: NotifReadBody):
    return {"accepted": True}


# ── Templates ────────────────────────────────────────────────────────

@router.get("/templates")
def list_templates():
    return []


@router.get("/report-templates")
def list_report_templates():
    return []


# ── Timeline (project detail) ───────────────────────────────────────

@router.get("/projects/{project_id}/timeline")
def project_timeline(project_id: str):
    """Timeline events for the project detail page."""
    with db.get_conn() as conn:
        events = _build_timeline_events(conn, project_id)
    return {"events": events}


# ── Campaign and results ─────────────────────────────────────────────

def _project_results(project_id: str) -> tuple[dict, list[dict]]:
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        goals = conn.execute(
            "SELECT id, description, status, completion_description, completed_at "
            "FROM goals WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, created_at FROM facts WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        findings = conn.execute(
            "SELECT id, title, description, severity, kind, location, verification, created_at "
            "FROM findings WHERE project_id=? ORDER BY created_at, id",
            (project_id,),
        ).fetchall()
        total_steps = conn.execute(
            "SELECT COUNT(*) AS c FROM steps WHERE project_id=?", (project_id,)
        ).fetchone()["c"]

    fact_records = [dict(fact) for fact in facts]
    finding_records = [dict(finding) for finding in findings]
    key_findings = [
        {
            "id": fact["id"],
            "description": fact["description"][:500],
            "created_at": fact["created_at"],
        }
        for fact in fact_records
        if any(keyword in fact["description"].lower() for keyword in _FINDING_KEYWORDS)
    ]
    result = {
        "project": dict(project),
        "goals": [dict(goal) for goal in goals],
        "findings": finding_records,
        "key_findings": key_findings,
        "total_steps": total_steps,
        "total_facts": len(fact_records),
    }
    return result, fact_records


@router.get("/projects/{project_id}/campaign")
def project_campaign(project_id: str):
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        step_rows = conn.execute(
            "SELECT id, description, concluded_at, abandoned FROM steps WHERE project_id=?",
            (project_id,),
        ).fetchall()
        fact_count = conn.execute(
            "SELECT COUNT(*) as c FROM facts WHERE project_id=?", (project_id,)
        ).fetchone()["c"]
        active_goal_count = conn.execute(
            "SELECT COUNT(*) as c FROM goals WHERE project_id=? AND status='active'",
            (project_id,),
        ).fetchone()["c"]
        completed_goal = conn.execute(
            "SELECT id, completion_description FROM goals "
            "WHERE project_id=? AND status='completed' "
            "ORDER BY completed_at DESC, created_at DESC LIMIT 1",
            (project_id,),
        ).fetchone()
        supporting_fact_ids = []
        if completed_goal:
            supporting_fact_ids = [
                row["fact_id"]
                for row in conn.execute(
                    "SELECT fact_id FROM goal_sources WHERE project_id=? AND goal_id=? ORDER BY fact_id",
                    (project_id, completed_goal["id"]),
                ).fetchall()
            ]
    open_steps = [step for step in step_rows if not step["concluded_at"] and not step["abandoned"]]
    goal_status = "active" if active_goal_count else "completed"
    result = {
        "goal_status": goal_status,
        "project_status": project["status"],
        "lead": project["title"],
        "summary": f"{len(open_steps)} open steps and {fact_count} recorded facts.",
        "counts": {
            "open_steps": len(open_steps),
            "total_steps": len(step_rows),
            "total_facts": fact_count,
            "high_value_vulnerabilities": None,
        },
        "top_findings": [],
        "blockers": [],
        "open_steps": [step["id"] for step in open_steps[:10]],
        "next_steps": [
            (step["description"] or step["id"])[:120]
            for step in open_steps[:5]
        ],
    }
    if goal_status == "completed" and completed_goal:
        result.update({
            "completion_description": completed_goal["completion_description"],
            "supporting_fact_ids": supporting_fact_ids,
        })
    return result


@router.get("/projects/{project_id}/results")
def project_results(project_id: str):
    """Return a human-readable summary of the project's findings."""
    result, _facts = _project_results(project_id)
    return result


@report_router.get("/projects/{project_id}/report")
def project_report(project_id: str):
    """Generate a Markdown report of the project's findings."""
    result, facts = _project_results(project_id)
    lines = [f"# {result['project']['title']}", ""]
    for goal in result["goals"]:
        lines.extend([
            f"## Goal: {goal['description']}",
            f"Status: {goal['status']}",
        ])
        if goal["completion_description"]:
            lines.extend(["", "### Result", goal["completion_description"]])
        lines.append("")
    lines.append("## Key Findings")
    structured_findings = result.get("findings") or []
    if structured_findings:
        for finding in structured_findings:
            severity = finding.get("severity") or "info"
            title = finding.get("title") or finding.get("id")
            desc = (finding.get("description") or "")[:200]
            lines.append(f"- [{severity}] {title}: {desc}")
    if result["key_findings"]:
        for finding in result["key_findings"]:
            lines.append(f"- {finding['description'][:200]}")
    elif not structured_findings:
        lines.append("- None recorded")
    lines.extend(["", "## All Facts"])
    for fact in facts:
        lines.append(f"- [{fact['id']}] {fact['description'][:150]}")
    return PlainTextResponse("\n".join(lines), media_type="text/markdown")


# ── Password change ──────────────────────────────────────────────────

class PasswordBody(BaseModel):
    current_password: str = ""
    new_password: str = ""


@router.post("/auth/password")
def change_password(body: PasswordBody, request: Request):
    user = current_user(request)
    if not user:
        raise HTTPException(401, "Not authenticated")
    if len(body.new_password) < 8 or len(body.new_password) > 128:
        raise HTTPException(422, "New password must be between 8 and 128 characters")
    _ensure_users_table()
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT password_hash,password_salt FROM web_users WHERE id=?",
            (user["id"],),
        ).fetchone()
        if row is None or not secrets.compare_digest(
            _hash_password(body.current_password, row["password_salt"]),
            row["password_hash"],
        ):
            raise HTTPException(400, "Current password is incorrect")
        salt = secrets.token_hex(16)
        new_hash = _hash_password(body.new_password, salt)
        conn.execute(
            "UPDATE web_users SET password_hash=?, password_salt=? WHERE id=?",
            (new_hash, salt, user["id"]),
        )
    return {"accepted": True}


# ── Missing project endpoints ────────────────────────────────────────

@router.post("/vulnerabilities/refresh")
def vulnerabilities_refresh():
    """Re-scan facts for vulnerability-like content."""
    return {"accepted": True, "refreshed": 0}


@router.get("/projects/{project_id}/export")
def export_project(project_id: str, format: str = "json"):
    """Export project data."""
    return export_project_data(project_id, format=format)


@router.post("/projects/{project_id}/reopen")
def reopen_project(project_id: str, body: ReopenBody | None = None):
    """Reopen a completed project."""
    return _reopen_project_impl(project_id, body)


@router.get("/projects/{project_id}/execution-traces")
def list_execution_traces(project_id: str):
    """List execution traces for the project."""
    return list_project_execution_traces(project_id)


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def get_execution_trace(project_id: str, execution_id: str):
    """Get a single execution trace."""
    return get_project_execution_trace(project_id, execution_id)


class ConcludeBody(BaseModel):
    description: str = ""
    worker: str = ""


@router.post("/projects/{project_id}/steps/{step_id}/conclude")
def conclude_step_api(project_id: str, step_id: str, body: ConcludeBody, request: Request, response: Response):
    """Conclude a step with a result."""
    return conclude_step_atomic(project_id, step_id, body.description, request, response)


@router.put("/projects/{project_id}/title")
def update_project_title(project_id: str, body: TitleBody):
    """Update a project title."""
    return _update_project_title_impl(project_id, body)
