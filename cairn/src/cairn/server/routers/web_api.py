from __future__ import annotations

import base64
import binascii
import copy
import errno
import io
import json
import os
import re
import secrets
import stat
import tempfile
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ValidationError

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.runtime.session_export import canonical_complete_state, is_safe_session_segment
from cairn.server import db, librarian, reporting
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
    configured = (os.environ.get("CAIRN_PI_SESSION_ROOT") or "").strip()
    if configured:
        return Path(configured).expanduser()
    if os.name != "posix":
        return Path(tempfile.gettempdir()) / "rabbit-pi"
    return Path("/tmp/rabbit-pi")


_INITIAL_PI_SESSION_ROOT = _default_pi_session_root()
PI_SESSION_ROOT = _INITIAL_PI_SESSION_ROOT
_MAX_FULL_EVENT_CHARS = 200_000
_ACTIVE_EXECUTION_STATUSES = frozenset({"claimed", "running"})


def _pi_session_root() -> Path:
    if PI_SESSION_ROOT != _INITIAL_PI_SESSION_ROOT:
        return PI_SESSION_ROOT
    return _default_pi_session_root()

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


def _is_safe_session_segment(value: object) -> bool:
    return is_safe_session_segment(value)


class _SessionFileUnsafe(OSError):
    pass


class _SessionFileMiss(Exception):
    pass


def _resolve_session_dir(relative_parts: tuple[str, ...]) -> tuple[Path, Path] | None:
    if not relative_parts or not all(_is_safe_session_segment(part) for part in relative_parts):
        return None
    session_root = _pi_session_root()
    current = session_root
    try:
        root_resolved = session_root.resolve()
        for part in relative_parts:
            current = current / part
            entry_stat = os.lstat(current)
            if stat.S_ISLNK(entry_stat.st_mode) or not stat.S_ISDIR(entry_stat.st_mode):
                return None
        session_dir_resolved = current.resolve()
        if (
            session_dir_resolved == root_resolved
            or not session_dir_resolved.is_relative_to(root_resolved)
        ):
            return None
    except OSError:
        return None
    return current, session_dir_resolved


def _latest_session_file(
    session_dir: Path, session_dir_resolved: Path, *, strict: bool = False,
) -> Path | None:
    candidates: list[tuple[int, str, Path]] = []
    try:
        with os.scandir(session_dir) as entries:
            for entry in entries:
                name = entry.name
                if not name.endswith(".jsonl") or name.startswith("."):
                    continue
                try:
                    if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                        continue
                    path = Path(entry.path)
                    entry_stat = os.lstat(path)
                    if stat.S_ISLNK(entry_stat.st_mode) or not stat.S_ISREG(entry_stat.st_mode):
                        continue
                    resolved = path.resolve()
                    if not resolved.is_relative_to(session_dir_resolved):
                        continue
                except FileNotFoundError as exc:
                    if strict:
                        raise _SessionFileMiss(str(exc)) from exc
                    continue
                except OSError as exc:
                    if strict:
                        raise _SessionFileUnsafe(str(exc)) from exc
                    continue
                candidates.append((entry_stat.st_mtime_ns, name, resolved))
    except FileNotFoundError as exc:
        if strict:
            raise _SessionFileMiss(str(exc)) from exc
        return None
    except OSError as exc:
        if strict:
            raise _SessionFileUnsafe(str(exc)) from exc
        return None
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item[0], item[1]))
    return candidates[-1][2]


def _resolve_live_session_dir(project_id: str, execution_id: str) -> tuple[Path, Path] | None:
    if not _is_safe_session_segment(project_id) or not _is_safe_session_segment(execution_id):
        raise _SessionFileUnsafe("unsafe execution identifiers")
    live_root = _pi_session_root() / ".live"
    try:
        root_stat = os.lstat(live_root)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise _SessionFileUnsafe(str(exc)) from exc
    if stat.S_ISLNK(root_stat.st_mode) or not stat.S_ISDIR(root_stat.st_mode):
        raise _SessionFileUnsafe("live root is not a real directory")
    try:
        root_resolved = live_root.resolve()
    except OSError as exc:
        raise _SessionFileUnsafe(str(exc)) from exc
    current = live_root
    for part in (project_id, execution_id):
        current = current / part
        try:
            entry_stat = os.lstat(current)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise _SessionFileUnsafe(str(exc)) from exc
        if stat.S_ISLNK(entry_stat.st_mode) or not stat.S_ISDIR(entry_stat.st_mode):
            raise _SessionFileUnsafe("live path component is not a real directory")
    try:
        resolved = current.resolve()
    except OSError as exc:
        raise _SessionFileUnsafe(str(exc)) from exc
    if resolved == root_resolved or not resolved.is_relative_to(root_resolved):
        raise _SessionFileUnsafe("live path escapes live root")
    return current, resolved


def _resolve_execution_session_file(project_id: str, execution_id: str) -> tuple[Path | None, str]:
    """Return (path, status=file|no_file|miss|unsafe) with canonical precedence."""
    if not _is_safe_session_segment(project_id) or not _is_safe_session_segment(execution_id):
        return None, "unsafe"
    session_root = _pi_session_root()
    try:
        canonical_state = canonical_complete_state(project_id, execution_id, root=session_root)
    except Exception:
        return None, "unsafe"
    if canonical_state == "unsafe":
        return None, "unsafe"
    canonical_resolved = _resolve_session_dir((project_id, execution_id))
    if canonical_resolved is not None:
        try:
            latest = _latest_session_file(*canonical_resolved, strict=True)
        except _SessionFileMiss:
            return None, "miss"
        except _SessionFileUnsafe:
            return None, "unsafe"
        if latest is not None:
            return latest, "file"
    if canonical_state == "complete":
        return None, "no_file"
    try:
        live_resolved = _resolve_live_session_dir(project_id, execution_id)
    except _SessionFileUnsafe:
        return None, "unsafe"
    if live_resolved is not None:
        try:
            latest_live = _latest_session_file(*live_resolved, strict=True)
        except _SessionFileMiss:
            return None, "miss"
        except _SessionFileUnsafe:
            return None, "unsafe"
        if latest_live is not None:
            return latest_live, "file"
    return None, "miss"


def _open_session_file_raw(path: Path):
    if not hasattr(os, "O_NOFOLLOW"):
        raise _SessionFileUnsafe("O_NOFOLLOW unavailable")
    flags = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.EINVAL, getattr(errno, "EOPNOTSUPP", 95)}:
            raise _SessionFileUnsafe(str(exc)) from exc
        raise
    try:
        file_stat = os.fstat(fd)
        if not stat.S_ISREG(file_stat.st_mode):
            raise _SessionFileUnsafe("session file is not a regular file")
    except Exception:
        os.close(fd)
        raise
    return os.fdopen(fd, "rb")


def _open_execution_session_stream(project_id: str, execution_id: str):
    for attempt in range(2):
        path, status = _resolve_execution_session_file(project_id, execution_id)
        if status in {"unsafe", "no_file"}:
            return None, None
        if path is None:
            if attempt == 0:
                continue
            return None, None
        try:
            return path, _open_session_file_raw(path)
        except _SessionFileUnsafe:
            return None, None
        except FileNotFoundError:
            if attempt == 0:
                continue
            return None, None
        except OSError:
            return None, None
    return None, None


def _execution_session_response_without_file(execution: dict) -> dict:
    now = datetime.now(timezone.utc)
    exec_status = str(execution.get("status") or "unknown")
    is_active = exec_status in _ACTIVE_EXECUTION_STATUSES
    started_at = execution.get("started_at") or execution.get("created_at")
    finished_at = execution.get("finished_at")
    start_dt = _iso_datetime(started_at)
    end_dt = now if is_active else (_iso_datetime(finished_at) or now)
    elapsed_seconds = (
        max(0, int((end_dt - start_dt).total_seconds()))
        if start_dt is not None and (is_active or finished_at)
        else None
    )
    phase = (
        "starting"
        if is_active
        else ("completed" if exec_status == "succeeded" else exec_status)
    )
    return {
        "worker": execution.get("worker"),
        "project_id": execution.get("project_id"),
        "execution_id": execution.get("id"),
        "execution_kind": execution.get("kind"),
        "step_id": execution.get("step_id"),
        "execution_status": exec_status,
        "is_active": is_active,
        "has_session_file": False,
        "session_file": None,
        "session_id": None,
        "session_bytes": 0,
        "session_started_at": started_at,
        "started_at": execution.get("started_at"),
        "finished_at": finished_at,
        "cwd": "",
        "model": None,
        "thinking_level": None,
        "elapsed_seconds": elapsed_seconds,
        "phase": phase,
        "phase_since": started_at if is_active else (finished_at or started_at),
        "phase_age_seconds": _age_seconds(started_at, now) if is_active else 0,
        "stalled": False,
        "last_event_at": None,
        "last_event_age_seconds": None,
        "file_mtime_age_seconds": None,
        "current_action": (
            {
                "kind": "starting",
                "summary": "Waiting for Pi session output",
                "started_at": started_at,
            }
            if is_active
            else None
        ),
        "progress": None,
        "events": [],
        "total_events": 0,
        "counters": {
            "messages": 0,
            "tool_calls": 0,
            "tool_errors": 0,
            "thinking_blocks": 0,
        },
        "error": None if is_active else "no session file",
        "server_now": now.isoformat().replace("+00:00", "Z"),
    }


def _parse_pi_session_file(
    latest: Path,
    *,
    worker_name: str,
    limit: int = 60,
    max_limit: int = 200,
    execution_meta: dict | None = None,
    opened_stream: Any | None = None,
) -> dict:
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
        if opened_stream is not None:
            stat_info = os.fstat(opened_stream.fileno())
            raw_bytes = opened_stream.read()
        else:
            with _open_session_file_raw(latest) as raw:
                stat_info = os.fstat(raw.fileno())
                raw_bytes = raw.read()
        lines = io.StringIO(
            raw_bytes.decode("utf-8", errors="replace"), newline=None,
        ).readlines()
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
                        "full_text": full_text[:_MAX_FULL_EVENT_CHARS],
                        "full_text_truncated": len(full_text) > _MAX_FULL_EVENT_CHARS,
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
                        "full_text": text[:_MAX_FULL_EVENT_CHARS],
                        "full_text_truncated": len(text) > _MAX_FULL_EVENT_CHARS,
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
                        text = full_text[:_MAX_FULL_EVENT_CHARS]
                    elif role == "assistant" and (len(full_text) >= 1500 or is_json):
                        kind = "final_answer"
                        text = full_text[:_MAX_FULL_EVENT_CHARS]
                    else:
                        kind = "assistant_text"
                        text = full_text[:800]
                    event = {
                        **base,
                        "kind": kind,
                        "role": role,
                        "text": text,
                        "full_text_truncated": len(full_text) > _MAX_FULL_EVENT_CHARS,
                        "total_chars": len(full_text),
                        "truncated": len(text) < len(full_text),
                    }
                    if kind == "assistant_text":
                        event["full_text"] = full_text[:_MAX_FULL_EVENT_CHARS]
                    events.append(event)
                    if role == "assistant":
                        latest_assistant_text = event

        file_mtime = datetime.fromtimestamp(stat_info.st_mtime, timezone.utc)
        session_bytes = stat_info.st_size
    except OSError as exc:
        return {"events": [], "error": str(exc)}

    now = datetime.now(timezone.utc)
    file_mtime_age = max(0, int((now - file_mtime).total_seconds()))
    exec_status = str(execution_meta.get("status")) if execution_meta and execution_meta.get("status") else None
    is_active = exec_status in _ACTIVE_EXECUTION_STATUSES if exec_status is not None else None

    pending_call = max(
        pending_calls.values(),
        key=lambda event: event["id"].split(":")[0].zfill(12) + event["id"].split(":")[-1].zfill(6),
        default=None,
    )
    if is_active is False:
        phase = "completed" if exec_status == "succeeded" else (exec_status or "idle")
        phase_since = (execution_meta or {}).get("finished_at") or last_record_timestamp
        phase_age_seconds = 0
        stalled = False
        current_action = None
    else:
        if pending_call:
            phase = "tool_running"
            phase_since = pending_call.get("timestamp")
        elif last_message_role in {"toolResult", "user"}:
            phase = "thinking"
            phase_since = last_record_timestamp
        else:
            phase = "idle"
            phase_since = (latest_assistant_text or {}).get("timestamp") or last_record_timestamp
        phase_age_seconds = _age_seconds(phase_since, now)
        stalled = phase in {"tool_running", "thinking"} and file_mtime_age > 120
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
    start_dt = (
        _iso_datetime(started_at)
        or _iso_datetime((execution_meta or {}).get("started_at"))
        or _iso_datetime((execution_meta or {}).get("created_at"))
    )
    if start_dt is not None:
        end_dt = (
            (_iso_datetime((execution_meta or {}).get("finished_at")) or file_mtime)
            if is_active is False
            else now
        )
        elapsed_seconds = max(0, int((end_dt - start_dt).total_seconds()))

    clamped_limit = min(max(limit, 1), max_limit)
    result = {
        "worker": worker_name,
        "session_file": latest.name,
        "session_id": latest.stem,
        "session_bytes": session_bytes,
        "has_session_file": True,
        "session_started_at": started_at,
        "cwd": cwd,
        "model": model,
        "thinking_level": thinking_level,
        "elapsed_seconds": elapsed_seconds,
        "phase": phase,
        "phase_since": phase_since,
        "phase_age_seconds": phase_age_seconds,
        "stalled": stalled,
        "last_event_at": last_event_at,
        "last_event_age_seconds": _age_seconds(last_event_at, now),
        "file_mtime_age_seconds": file_mtime_age,
        "current_action": current_action,
        "progress": latest_progress,
        "events": events[-clamped_limit:],
        "total_events": len(events),
        "counters": {
            "messages": message_count,
            "tool_calls": tool_call_count,
            "tool_errors": tool_error_count,
            "thinking_blocks": thinking_count,
        },
        "server_now": now.isoformat().replace("+00:00", "Z"),
    }
    if execution_meta is not None:
        result.update({
            "project_id": execution_meta.get("project_id"),
            "execution_id": execution_meta.get("id"),
            "execution_kind": execution_meta.get("kind"),
            "step_id": execution_meta.get("step_id"),
            "execution_status": exec_status,
            "is_active": bool(is_active),
            "started_at": execution_meta.get("started_at"),
            "finished_at": execution_meta.get("finished_at"),
        })
    if parse_warning:
        result["warning"] = parse_warning
    return result


def _parse_execution_session_for(
    execution: dict, *, worker_name: str, limit: int, max_limit: int,
) -> dict:
    project_id = str(execution.get("project_id") or "")
    execution_id = str(execution.get("id") or "")
    path, stream = _open_execution_session_stream(project_id, execution_id)
    if path is None or stream is None:
        return _execution_session_response_without_file(execution)
    with stream:
        return _parse_pi_session_file(
            path,
            worker_name=worker_name,
            limit=limit,
            max_limit=max_limit,
            execution_meta=execution,
            opened_stream=stream,
        )


def _lookup_execution_row(project_id: str, execution_id: str) -> dict:
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, project_id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? AND id=?",
            (project_id, execution_id),
        ).fetchone()
    if row is None:
        raise HTTPException(404, "Execution not found")
    return dict(row)


def _lookup_latest_worker_execution(
    worker_name: str,
    *,
    project_id: str | None = None,
    step_id: str | None = None,
    kind: str | None = None,
) -> dict | None:
    try:
        now = utcnow()
        clauses = ["worker=?"]
        params: list[object] = [worker_name]
        if project_id:
            clauses.append("project_id=?")
            params.append(project_id)
        if step_id:
            clauses.append("step_id=?")
            params.append(step_id)
        if kind:
            clauses.append("kind=?")
            params.append(kind)
        query = (
            "SELECT id, project_id, step_id, kind, status, worker, created_at, started_at, "
            "finished_at, lease_expires_at "
            f"FROM executions WHERE {' AND '.join(clauses)} "
            "ORDER BY CASE WHEN status IN ('claimed','running') "
            "AND (lease_expires_at IS NULL OR lease_expires_at > ?) THEN 0 ELSE 1 END, "
            "COALESCE(started_at, created_at) DESC, rowid DESC LIMIT 1"
        )
        try:
            with db.get_conn() as conn:
                row = conn.execute(query, [*params, now]).fetchone()
        except Exception as exc:
            raise RuntimeError(f"execution lookup failed: {type(exc).__name__}") from exc
        return dict(row) if row is not None else None
    except RuntimeError:
        raise


def _stream_file_chunks(stream, chunk_size: int = 65536):
    try:
        while True:
            chunk = stream.read(chunk_size)
            if not chunk:
                break
            yield chunk
    finally:
        stream.close()


@router.get("/projects/{project_id}/executions/{execution_id}/session")
def execution_session(project_id: str, execution_id: str, limit: int = 500):
    """Return structured verbatim Pi session events for a specific Decide or Execute run."""
    execution = _lookup_execution_row(project_id, execution_id)
    return _parse_execution_session_for(
        execution,
        worker_name=str(execution["worker"]),
        limit=limit,
        max_limit=2000,
    )


@router.get("/projects/{project_id}/executions/{execution_id}/session.jsonl")
def execution_session_jsonl(project_id: str, execution_id: str, download: bool = False):
    """Stream the raw verbatim Pi JSONL file for a specific Decide or Execute run."""
    _lookup_execution_row(project_id, execution_id)
    _path, stream = _open_execution_session_stream(project_id, execution_id)
    if stream is None:
        raise HTTPException(404, "Session file not found")
    headers = {
        "Cache-Control": "no-store",
        "X-Content-Type-Options": "nosniff",
    }
    if download:
        filename = f"{project_id}-{execution_id}.jsonl"
        headers["Content-Disposition"] = f'attachment; filename="{filename}"'
    try:
        return StreamingResponse(
            _stream_file_chunks(stream),
            media_type="application/x-ndjson; charset=utf-8",
            headers=headers,
        )
    except Exception:
        stream.close()
        raise


@router.get("/workers")
def list_workers():
    return _dispatch_workers()


@router.get("/workers/{worker_name}/session")
def worker_session(
    worker_name: str,
    limit: int = 60,
    project_id: str | None = None,
    step_id: str | None = None,
    kind: str | None = None,
):
    """Return classified events and current state from the latest Pi session."""
    if not _is_safe_session_segment(worker_name):
        return {"events": [], "error": "no session directory"}

    scoped = bool(project_id or step_id or kind)
    try:
        execution = _lookup_latest_worker_execution(
            worker_name,
            project_id=project_id,
            step_id=step_id,
            kind=kind,
        )
    except Exception:
        return {
            "events": [],
            "error": "session lookup failed",
            "has_session_file": False,
            "is_active": False,
        }
    if execution is not None:
        return _parse_execution_session_for(
            execution,
            worker_name=worker_name,
            limit=limit,
            max_limit=2000,
        )
    if scoped:
        return {"events": [], "error": "no session directory", "is_active": False}

    resolved_legacy = _resolve_session_dir((worker_name, "sessions"))
    if resolved_legacy is None:
        return {"events": [], "error": "no session directory"}

    latest = _latest_session_file(*resolved_legacy)
    if latest is None:
        return {"events": [], "error": "no sessions"}

    return _parse_pi_session_file(
        latest,
        worker_name=worker_name,
        limit=limit,
        max_limit=200,
    )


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


# ── Vulnerabilities & Reports ────────────────────────────────────────

def _content_disposition(filename: str, fallback: str = "report.md") -> str:
    cleaned = re.sub(r'[\r\n"/\\<>:|?*]+', "_", (filename or "").strip()).strip(". ")
    if not cleaned:
        cleaned = fallback
    ascii_name = "".join(ch if 32 <= ord(ch) < 127 and ch not in {'"', ";"} else "_" for ch in cleaned)
    ascii_name = ascii_name.strip("._ ") or fallback
    encoded = quote(cleaned, safe="")
    return f'attachment; filename="{ascii_name}"; filename*=UTF-8\'\'{encoded}'


def _decode_base64_payload(raw: str, label: str = "file", *, max_bytes: int | None = None) -> bytes:
    if not isinstance(raw, str) or not raw.strip():
        raise HTTPException(422, f"{label} content_base64 is required")
    stripped = raw.strip()
    if max_bytes is not None:
        # Base64 expands 3 bytes into 4 characters (+ small padding/whitespace margin).
        if len(stripped) > ((max_bytes + 2) // 3) * 4 + 1024:
            raise HTTPException(422, f"{label} exceeds size limit")
    try:
        decoded = base64.b64decode(stripped, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise HTTPException(422, f"Invalid base64 encoding for {label}") from exc
    if max_bytes is not None and len(decoded) > max_bytes:
        raise HTTPException(422, f"{label} exceeds size limit")
    return decoded


def _is_truthy_flag(value: str | int | bool | None) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return False


def _is_folded_duplicate(
    conn,
    project_id: str,
    finding_id: str,
    review_status: str,
    curation_cache: dict[str, dict[str, dict]],
    active_cache: dict[str, set[str]],
) -> bool:
    if review_status == "ignored":
        return False
    if project_id not in curation_cache:
        curation_cache[project_id] = reporting.load_project_curations(conn, project_id)
        if curation_cache[project_id]:
            active_cache[project_id] = {
                r["id"]
                for r in conn.execute(
                    "SELECT id FROM findings WHERE project_id=? AND COALESCE(review_status, 'confirmed') != 'ignored'",
                    (project_id,),
                ).fetchall()
            }
        else:
            active_cache[project_id] = set()
    if not curation_cache[project_id]:
        return False
    return (
        reporting.get_effective_canonical_id(
            conn,
            project_id,
            finding_id,
            curations=curation_cache[project_id],
            active_ids=active_cache[project_id],
        )
        is not None
    )


@router.get("/vulnerabilities")
def list_vulnerabilities(
    project_id: str | None = None,
    severity: str | None = None,
    status: str | None = None,
    limit: int = 200,
    curated: bool = True,
):
    limit = max(1, min(limit, 500))
    clauses: list[str] = []
    params: list[object] = []
    if project_id:
        clauses.append("findings.project_id=?")
        params.append(project_id)
    if severity:
        clauses.append("LOWER(findings.severity)=?")
        params.append(severity.strip().lower())
    normalized_status = status.strip().lower() if status else None
    if normalized_status:
        clauses.append("COALESCE(findings.review_status, 'confirmed')=?")
        params.append(normalized_status)
    where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
    fetch_limit = min(max(limit * 3, 200), 1000) if curated and normalized_status != "ignored" else limit
    params.append(fetch_limit)
    with db.get_conn() as conn:
        rows = conn.execute(
            f"SELECT findings.project_id, findings.id, COALESCE(findings.review_status, 'confirmed') AS review_status "
            f"FROM findings JOIN projects ON projects.id=findings.project_id "
            f"{where_sql}"
            f"ORDER BY findings.created_at DESC, findings.project_id DESC, findings.id DESC LIMIT ?",
            tuple(params),
        ).fetchall()
        curation_cache: dict[str, dict[str, dict]] = {}
        active_cache: dict[str, set[str]] = {}
        items = []
        for row in rows:
            pid, fid, rev_st = row["project_id"], row["id"], row["review_status"]
            if curated and _is_folded_duplicate(conn, pid, fid, rev_st, curation_cache, active_cache):
                continue
            items.append(
                reporting.serialize_vulnerability_item(
                    reporting.load_finding_context(
                        conn,
                        pid,
                        fid,
                        include_report_context=False,
                        include_curated_duplicates=curated,
                    )
                )
            )
            if len(items) >= limit:
                break
    return items


@router.post("/projects/{project_id}/curate")
def curate_project_findings_endpoint(project_id: str, force: bool = False):
    """Run server-side Librarian deduplication and evidence-grounding audit for a project."""
    try:
        return librarian.curate_project_findings(
            project_id, _read_dispatch_config(), force=force
        )
    except reporting.ReportModelError as exc:
        raise HTTPException(exc.status_code, exc.message) from exc


@router.post("/vulnerabilities/refresh")
def vulnerabilities_refresh():
    """Invalidate cached report drafts whose underlying evidence changed."""
    stale_keys: list[tuple[str, str, str]] = []
    with db.get_conn() as conn:
        cached_rows = conn.execute(
            "SELECT project_id, finding_id, evidence_fingerprint FROM vulnerability_reports"
        ).fetchall()
        for row in cached_rows:
            try:
                ctx = reporting.load_finding_context(
                    conn, row["project_id"], row["finding_id"], include_report_context=False
                )
            except HTTPException:
                stale_keys.append((row["project_id"], row["finding_id"], row["evidence_fingerprint"]))
                continue
            if ctx["evidence_fingerprint"] != row["evidence_fingerprint"]:
                stale_keys.append((row["project_id"], row["finding_id"], row["evidence_fingerprint"]))
    refreshed = 0
    if stale_keys:
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            for proj_id, fid, fp in stale_keys:
                res = conn.execute(
                    "DELETE FROM vulnerability_reports WHERE project_id=? AND finding_id=? AND evidence_fingerprint=?",
                    (proj_id, fid, fp),
                )
                refreshed += res.rowcount
    return {"accepted": True, "refreshed": refreshed}


class VulnStatusBody(BaseModel):
    status: str = "confirmed"


class VulnBatchBody(BaseModel):
    ids: list[str] = []
    status: str = "confirmed"


@router.post("/vulnerabilities/batch/status")
def vuln_batch_status(body: VulnBatchBody):
    status = body.status.strip().lower()
    if status not in reporting.VALID_REVIEW_STATUSES:
        raise HTTPException(422, f"Unsupported review status: {body.status}")
    if not body.ids:
        raise HTTPException(422, "At least one vulnerability id is required")
    updated = 0
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        targets: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()
        for raw_id in body.ids:
            row = reporting.resolve_finding_row(conn, raw_id)
            key = (row["project_id"], row["id"])
            if key not in seen:
                seen.add(key)
                targets.append(key)
        for proj_id, fid in targets:
            res = conn.execute(
                "UPDATE findings SET review_status=? WHERE project_id=? AND id=?",
                (status, proj_id, fid),
            )
            updated += res.rowcount
    return {"accepted": True, "updated": updated, "status": status}


def _record_export(
    conn,
    *,
    project_id: str | None,
    project_name: str | None,
    scope: str,
    fmt: str,
    severity: str | None,
    status: str | None,
    vulnerability_ids: list[str] | None,
    count: int,
    filename: str,
) -> str:
    record_id = f"exp_{uuid.uuid4().hex[:12]}"
    conn.execute(
        "INSERT INTO export_records("
        "id, project_id, project_name, scope, format, severity, status, "
        "vulnerability_ids, vulnerability_count, filename, created_at"
        ") VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (
            record_id,
            project_id,
            project_name,
            scope,
            fmt,
            severity,
            status,
            ",".join(vulnerability_ids) if vulnerability_ids else None,
            count,
            filename,
            utcnow(),
        ),
    )
    return record_id


@router.get("/vulnerabilities/export")
def export_vulnerabilities(
    format: str = "md",
    vulnerability_ids: str | None = None,
    project_id: str | None = None,
    severity: str | None = None,
    status: str | None = None,
    curated: bool = True,
    auto_curate: bool = False,
):
    fmt = (format or "md").strip().lower()
    if fmt == "markdown":
        fmt = "md"
    if fmt == "word":
        fmt = "docx"
    if fmt == "docx":
        if not project_id:
            raise HTTPException(422, "project_id is required for DOCX export")
        with db.get_conn() as conn:
            active_tpl = conn.execute(
                "SELECT id FROM report_templates WHERE is_active=1 ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            if active_tpl is None:
                active_tpl = conn.execute(
                    "SELECT id FROM report_templates ORDER BY created_at DESC LIMIT 1"
                ).fetchone()
        if active_tpl is None:
            raise HTTPException(404, "No active DOCX report template available")
        return export_template_report(
            active_tpl["id"],
            project_id=project_id,
            curated=curated,
            auto_curate=auto_curate,
        )

    if fmt not in {"md", "json", "csv"}:
        raise HTTPException(422, f"Unsupported export format: {format}")

    requested_ids = [
        item.strip() for item in (vulnerability_ids or "").split(",") if item.strip()
    ]
    if curated and auto_curate and project_id and not requested_ids:
        librarian.try_auto_curate_project(project_id, _read_dispatch_config())
    with db.get_conn() as conn:
        target_keys: list[tuple[str, str]] = []
        seen: set[tuple[str, str]] = set()
        if requested_ids:
            for raw_id in requested_ids:
                row = reporting.resolve_finding_row(conn, raw_id, project_id=project_id)
                key = (row["project_id"], row["id"])
                if key not in seen:
                    seen.add(key)
                    target_keys.append(key)
        else:
            clauses: list[str] = []
            params: list[object] = []
            if project_id:
                clauses.append("findings.project_id=?")
                params.append(project_id)
            if severity:
                clauses.append("LOWER(findings.severity)=?")
                params.append(severity.strip().lower())
            normalized_status = status.strip().lower() if status else None
            if normalized_status:
                clauses.append("COALESCE(findings.review_status, 'confirmed')=?")
                params.append(normalized_status)
            where_sql = f"WHERE {' AND '.join(clauses)} " if clauses else ""
            rows = conn.execute(
                f"SELECT findings.project_id, findings.id, COALESCE(findings.review_status, 'confirmed') AS review_status "
                f"FROM findings JOIN projects ON projects.id=findings.project_id "
                f"{where_sql}ORDER BY findings.created_at DESC, findings.id DESC LIMIT 500",
                tuple(params),
            ).fetchall()
            curation_cache: dict[str, dict[str, dict]] = {}
            active_cache: dict[str, set[str]] = {}
            for row in rows:
                pid, fid, rev_st = row["project_id"], row["id"], row["review_status"]
                if curated and _is_folded_duplicate(conn, pid, fid, rev_st, curation_cache, active_cache):
                    continue
                target_keys.append((pid, fid))

        bundles: list[tuple[dict, dict]] = []
        canonical_ids: list[str] = []
        project_names: set[str] = set()
        project_ids: set[str] = set()
        for proj_id, fid in target_keys:
            ctx = reporting.load_finding_context(
                conn,
                proj_id,
                fid,
                include_report_context=True,
                include_curated_duplicates=curated,
            )
            draft = reporting.get_cached_model_report(conn, proj_id, fid) or reporting.compose_template_report(ctx)
            bundles.append((ctx, draft))
            canonical_ids.append(reporting.make_vulnerability_id(proj_id, fid))
            project_names.add(ctx["project_name"])
            project_ids.add(proj_id)

    single_proj_id = next(iter(project_ids)) if len(project_ids) == 1 else project_id
    single_proj_name = next(iter(project_names)) if len(project_names) == 1 else None
    if len(bundles) == 1:
        base_name = f"{bundles[0][0]['project_id']}-{bundles[0][0]['finding']['id']}"
        title = bundles[0][0]["finding"]["title"]
        scope = f"Single finding ({canonical_ids[0]})"
    elif single_proj_id:
        base_name = f"{single_proj_id}-vulnerabilities"
        title = f"{single_proj_name or single_proj_id} Vulnerability Report"
        scope = f"Project ({single_proj_id})"
    else:
        base_name = "rabbit-vulnerabilities"
        title = "Rabbit Vulnerability Report"
        scope = f"Selected ({len(bundles)})" if requested_ids else "Filtered vulnerabilities"

    filename = f"{base_name}.{fmt}"
    if fmt == "json":
        body_content = json.dumps(
            [
                {
                    "vulnerability": reporting.serialize_vulnerability_item(ctx),
                    "report": draft,
                }
                for ctx, draft in bundles
            ],
            ensure_ascii=False,
            indent=2,
        )
        media_type = "application/json; charset=utf-8"
    elif fmt == "csv":
        body_content = reporting.render_vulnerabilities_csv(bundles)
        media_type = "text/csv; charset=utf-8"
    else:
        body_content = reporting.render_vulnerabilities_markdown(bundles, title=title)
        media_type = "text/markdown; charset=utf-8"

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _record_export(
            conn,
            project_id=single_proj_id,
            project_name=single_proj_name,
            scope=scope,
            fmt=fmt,
            severity=severity,
            status=status,
            vulnerability_ids=canonical_ids if requested_ids else None,
            count=len(bundles),
            filename=filename,
        )

    headers = {"Content-Disposition": _content_disposition(filename, fallback=f"report.{fmt}")}
    return Response(content=body_content, media_type=media_type, headers=headers)


@router.get("/vulnerabilities/export-records")
def list_export_records(project_id: str | None = None, limit: int = 100):
    limit = max(1, min(limit, 500))
    with db.get_conn() as conn:
        if project_id:
            rows = conn.execute(
                "SELECT * FROM export_records WHERE project_id=? ORDER BY created_at DESC LIMIT ?",
                (project_id, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM export_records ORDER BY created_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
    return [dict(row) for row in rows]


@router.delete("/vulnerabilities/export-records/{record_id}")
def delete_export_record(record_id: str):
    with db.get_conn() as conn:
        res = conn.execute("DELETE FROM export_records WHERE id=?", (record_id,))
        if res.rowcount == 0:
            raise HTTPException(404, "Export record not found")
    return {"accepted": True}


@router.delete("/vulnerabilities/export-records")
def clear_export_records():
    with db.get_conn() as conn:
        conn.execute("DELETE FROM export_records")
    return {"accepted": True}


@router.patch("/vulnerabilities/{vuln_id}/status")
def update_vulnerability_status(vuln_id: str, body: VulnStatusBody, project_id: str | None = None):
    status = body.status.strip().lower()
    if status not in reporting.VALID_REVIEW_STATUSES:
        raise HTTPException(422, f"Unsupported review status: {body.status}")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = reporting.resolve_finding_row(conn, vuln_id, project_id=project_id)
        conn.execute(
            "UPDATE findings SET review_status=? WHERE project_id=? AND id=?",
            (status, row["project_id"], row["id"]),
        )
    return {
        "accepted": True,
        "id": reporting.make_vulnerability_id(row["project_id"], row["id"]),
        "status": status,
    }


@router.get("/vulnerabilities/{vuln_id}/report")
def get_vulnerability_report(
    vuln_id: str,
    use_model: str | None = None,
    project_id: str | None = None,
):
    want_model = _is_truthy_flag(use_model)
    force_template = isinstance(use_model, str) and use_model.strip().lower() in {"0", "false", "no"}

    with db.get_conn() as conn:
        row = reporting.resolve_finding_row(conn, vuln_id, project_id=project_id)
        proj_id, fid = row["project_id"], row["id"]
        if not want_model and not force_template:
            cached = reporting.get_cached_model_report(conn, proj_id, fid)
            if cached is not None:
                return cached
        context = reporting.load_finding_context(conn, proj_id, fid, include_report_context=True)

    if not want_model:
        return reporting.compose_template_report(context)

    try:
        model_report = reporting.compose_model_report(context, _read_dispatch_config())
    except reporting.ReportModelError as exc:
        raise HTTPException(exc.status_code, exc.message) from exc

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        # Ensure the finding still exists before caching the generated draft.
        exists = conn.execute(
            "SELECT 1 FROM findings WHERE project_id=? AND id=?", (proj_id, fid)
        ).fetchone()
        if exists is not None:
            reporting.save_cached_model_report(
                conn, proj_id, fid, model_report, context["evidence_fingerprint"]
            )
    return model_report


@router.get("/vulnerabilities/{vuln_id}/evidence")
def list_vulnerability_evidence(vuln_id: str, project_id: str | None = None):
    with db.get_conn() as conn:
        row = reporting.resolve_finding_row(conn, vuln_id, project_id=project_id)
        rows = conn.execute(
            "SELECT id, filename, mime_type, byte_length, created_at "
            "FROM vulnerability_evidence WHERE project_id=? AND finding_id=? "
            "ORDER BY created_at ASC, id ASC",
            (row["project_id"], row["id"]),
        ).fetchall()
    return [dict(item) for item in rows]


class ScreenshotUploadBody(BaseModel):
    filename: str = "evidence.png"
    mime_type: str = ""
    content_base64: str = ""


@router.post("/vulnerabilities/{vuln_id}/evidence/screenshot", status_code=201)
def upload_vulnerability_screenshot(
    vuln_id: str, body: ScreenshotUploadBody, project_id: str | None = None
):
    raw_bytes = _decode_base64_payload(
        body.content_base64, label="screenshot", max_bytes=reporting.MAX_SCREENSHOT_BYTES
    )
    detected_mime = reporting.validate_screenshot_bytes(raw_bytes, body.mime_type)
    safe_filename = re.sub(r"[^A-Za-z0-9._ -]+", "_", Path(body.filename or "evidence.png").name).strip() or "evidence.png"
    evidence_id = f"ev_{uuid.uuid4().hex[:12]}"
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = reporting.resolve_finding_row(conn, vuln_id, project_id=project_id)
        conn.execute(
            "INSERT INTO vulnerability_evidence("
            "id, project_id, finding_id, filename, mime_type, content, byte_length, created_at"
            ") VALUES(?,?,?,?,?,?,?,?)",
            (
                evidence_id,
                row["project_id"],
                row["id"],
                safe_filename,
                detected_mime,
                raw_bytes,
                len(raw_bytes),
                now,
            ),
        )
    return {
        "id": evidence_id,
        "filename": safe_filename,
        "mime_type": detected_mime,
        "byte_length": len(raw_bytes),
        "created_at": now,
    }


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


class ReportTemplateUploadBody(BaseModel):
    name: str = ""
    filename: str = "template.docx"
    content_base64: str = ""


@router.get("/report-templates")
def list_report_templates():
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, name, filename, byte_length, is_active, created_at "
            "FROM report_templates ORDER BY is_active DESC, created_at DESC"
        ).fetchall()
    return [
        {
            "id": row["id"],
            "name": row["name"],
            "filename": row["filename"],
            "byte_length": row["byte_length"],
            "is_active": bool(row["is_active"]),
            "created_at": row["created_at"],
        }
        for row in rows
    ]


@router.post("/report-templates", status_code=201)
def upload_report_template(body: ReportTemplateUploadBody):
    raw_bytes = _decode_base64_payload(
        body.content_base64, label="template", max_bytes=reporting.MAX_DOCX_UPLOAD_BYTES
    )
    reporting.validate_docx_template(raw_bytes)
    safe_filename = re.sub(r"[^A-Za-z0-9._ -]+", "_", Path(body.filename or "template.docx").name).strip() or "template.docx"
    if not safe_filename.lower().endswith(".docx"):
        safe_filename += ".docx"
    name = (body.name or "").strip() or Path(safe_filename).stem
    template_id = f"tpl_{uuid.uuid4().hex[:12]}"
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE report_templates SET is_active=0 WHERE is_active=1")
        conn.execute(
            "INSERT INTO report_templates(id, name, filename, content, byte_length, is_active, created_at) "
            "VALUES(?,?,?,?,?,?,?)",
            (template_id, name, safe_filename, raw_bytes, len(raw_bytes), 1, now),
        )
    return {
        "id": template_id,
        "name": name,
        "filename": safe_filename,
        "byte_length": len(raw_bytes),
        "is_active": True,
        "created_at": now,
    }


@router.get("/report-templates/{template_id}/export")
def export_template_report(
    template_id: str,
    project_id: str,
    curated: bool = True,
    auto_curate: bool = False,
):
    with db.get_conn() as conn:
        if conn.execute("SELECT 1 FROM report_templates WHERE id=?", (template_id,)).fetchone() is None:
            raise HTTPException(404, "Report template not found")
        if conn.execute("SELECT 1 FROM projects WHERE id=?", (project_id,)).fetchone() is None:
            raise HTTPException(404, "Project not found")
    if curated and auto_curate:
        librarian.try_auto_curate_project(project_id, _read_dispatch_config())
    with db.get_conn() as conn:
        tpl = conn.execute(
            "SELECT id, name, content FROM report_templates WHERE id=?",
            (template_id,),
        ).fetchone()
        if tpl is None:
            raise HTTPException(404, "Report template not found")
        project = conn.execute(
            "SELECT id, title, status, mode FROM projects WHERE id=?",
            (project_id,),
        ).fetchone()
        if project is None:
            raise HTTPException(404, "Project not found")
        goals = [
            dict(r)
            for r in conn.execute(
                "SELECT id, description, status, completion_description FROM goals "
                "WHERE project_id=? ORDER BY created_at, id",
                (project_id,),
            ).fetchall()
        ]
        finding_rows = conn.execute(
            "SELECT id FROM findings WHERE project_id=? AND COALESCE(review_status, 'confirmed')='confirmed' "
            "ORDER BY created_at ASC, id ASC",
            (project_id,),
        ).fetchall()
        curations = reporting.load_project_curations(conn, project_id) if curated else {}
        active_ids = {r["id"] for r in finding_rows}
        bundles = []
        for frow in finding_rows:
            if curated and curations:
                eff_canon = reporting.get_effective_canonical_id(
                    conn,
                    project_id,
                    frow["id"],
                    curations=curations,
                    active_ids=active_ids,
                )
                if eff_canon is not None:
                    continue
            ctx = reporting.load_finding_context(
                conn,
                project_id,
                frow["id"],
                include_report_context=True,
                include_curated_duplicates=curated,
            )
            draft = reporting.get_cached_model_report(conn, project_id, frow["id"]) or reporting.compose_template_report(ctx)
            shot_fids = [frow["id"], *(d["id"] for d in ctx.get("consolidated_duplicates") or [])]
            placeholders = ",".join("?" for _ in shot_fids)
            shots = [
                dict(s)
                for s in conn.execute(
                    f"SELECT filename, mime_type, content FROM vulnerability_evidence "
                    f"WHERE project_id=? AND finding_id IN ({placeholders}) ORDER BY created_at ASC, id ASC",
                    (project_id, *shot_fids),
                ).fetchall()
            ]
            bundles.append((ctx, draft, shots))
        tpl_name = tpl["name"]
        tpl_content = tpl["content"]
        project_dict = dict(project)

    docx_bytes = reporting.render_client_docx_report(
        tpl_content, project_dict, goals, bundles
    )
    filename = f"{project_dict['title'] or project_id}-report.docx"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _record_export(
            conn,
            project_id=project_id,
            project_name=project_dict["title"],
            scope=f"Client DOCX ({tpl_name})",
            fmt="docx",
            severity=None,
            status="confirmed",
            vulnerability_ids=None,
            count=len(bundles),
            filename=filename,
        )

    return Response(
        content=docx_bytes,
        media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        headers={"Content-Disposition": _content_disposition(filename, fallback=f"{project_id}-report.docx")},
    )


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
            "SELECT id, description, created_at, kind, test_result "
            "FROM facts WHERE project_id=? ORDER BY created_at",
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
        finding_rows = conn.execute(
            "SELECT id, title, description, severity, kind, location, verification FROM findings "
            "WHERE project_id=? AND COALESCE(review_status, 'confirmed')='confirmed' "
            "ORDER BY created_at DESC, id DESC",
            (project_id,),
        ).fetchall()
    open_steps = [step for step in step_rows if not step["concluded_at"] and not step["abandoned"]]
    goal_status = "active" if active_goal_count else "completed"
    high_value_count = sum(
        1 for row in finding_rows if (row["severity"] or "").lower() in {"critical", "high"}
    )
    ranked_findings = sorted(
        finding_rows,
        key=lambda row: reporting.SEVERITY_RANK.get((row["severity"] or "info").lower(), 9),
    )
    top_findings = [
        {
            "id": reporting.make_vulnerability_id(project_id, row["id"]),
            "source_type": "vulnerability",
            "source_id": row["id"],
            "title": row["title"],
            "severity": (row["severity"] or "info").lower(),
            "confidence": "confirmed" if row["verification"] else "supported",
            "summary": (row["description"] or "")[:240],
            "kind": row["kind"],
            "location": row["location"],
        }
        for row in ranked_findings[:5]
    ]
    result = {
        "goal_status": goal_status,
        "project_status": project["status"],
        "lead": project["title"],
        "summary": f"{len(open_steps)} open steps and {fact_count} recorded facts.",
        "counts": {
            "open_steps": len(open_steps),
            "total_steps": len(step_rows),
            "total_facts": fact_count,
            "high_value_vulnerabilities": high_value_count,
        },
        "top_findings": top_findings,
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
def project_report(
    project_id: str,
    curated: bool = True,
    auto_curate: bool = False,
    include_all_facts: bool = False,
):
    """Generate a Markdown report of the project's findings and supporting facts."""
    if curated and auto_curate:
        librarian.try_auto_curate_project(project_id, _read_dispatch_config())
    result, facts = _project_results(project_id)
    with db.get_conn() as conn:
        content = reporting.render_project_markdown_report(
            conn,
            result,
            facts,
            curated=curated,
            include_all_facts=include_all_facts,
        )
    return PlainTextResponse(
        content,
        media_type="text/markdown",
        headers={"Content-Disposition": _content_disposition(f"{project_id}-report.md", fallback=f"{project_id}-report.md")},
    )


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
