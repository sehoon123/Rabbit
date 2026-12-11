from __future__ import annotations

import json
import os
import re
import secrets
import time
from datetime import datetime, timezone
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, ValidationError

from cairn.dispatcher.config import DispatchConfig
from cairn.server import db
from cairn.server.routers.auth import _ensure_users_table, _hash_password, current_user
from cairn.server.routers.projects import _execution_trace_document, _execution_trace_list_item

router = APIRouter(prefix="/api", tags=["web-api"])
report_router = APIRouter(tags=["web-api"])

_scheduler_state: dict = {}

_FINDING_KEYWORDS = (
    "password",
    "credential",
    "injection",
    "vulnerability",
    "admin",
    "rce",
    "xss",
    "ssrf",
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
        with open(path) as f:
            return yaml.safe_load(f) or {}
    except Exception:
        return {}


def _write_dispatch_config(config: dict) -> None:
    path = _dispatch_yaml_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    import yaml
    with open(path, "w") as f:
        yaml.dump(config, f, default_flow_style=False, allow_unicode=True)


def _configured_workers() -> list[dict]:
    workers = _read_dispatch_config().get("workers", [])
    return workers if isinstance(workers, list) else []


def _dispatch_workers() -> list[dict]:
    """Read worker definitions and overlay actual execution status."""
    status_available = True
    try:
        with db.get_conn() as conn:
            active = {
                row["worker"]: row
                for row in conn.execute(
                    "SELECT worker, step_id, project_id, kind FROM executions "
                    "WHERE status IN ('claimed', 'running')"
                ).fetchall()
            }
            completed = {
                row["worker"]: row["cnt"]
                for row in conn.execute(
                    "SELECT worker, COUNT(*) as cnt FROM executions "
                    "WHERE status = 'succeeded' GROUP BY worker"
                ).fetchall()
            }
    except Exception:
        active = {}
        completed = {}
        status_available = False
    return [
        {
            "name": worker.get("name", "unknown"),
            "type": worker.get("type", "pi"),
            "enabled": worker.get("enabled", True),
            "status": (
                "unknown" if not status_available
                else "busy" if worker.get("name") in active
                else "idle" if worker.get("enabled", True) else "disabled"
            ),
            "task_types": worker.get("task_types", []),
            "max_running": worker.get("max_running", 1),
            "current_task": (
                f"{active[worker['name']]['kind']} {active[worker['name']]['project_id']}/{active[worker['name']]['step_id']}"
                if worker.get("name") in active else None
            ),
            "last_heartbeat_seconds_ago": None,
            "tasks_completed": completed.get(worker.get("name", ""), 0),
        }
        for worker in _configured_workers()
        if isinstance(worker, dict)
    ]


# ── Scheduler state ─────────────────────────────────────────────────


@report_router.post("/scheduler/state")
def post_scheduler_state(state: dict):
    _scheduler_state.clear()
    _scheduler_state.update(state)
    _scheduler_state["_received_at"] = time.time()
    return {"ok": True}


@router.get("/scheduler/state")
def get_scheduler_state():
    if not _scheduler_state:
        return {
            "reported_at": None,
            "stale": True,
            "decide_queue": [],
            "decide_running": [],
        }
    age = max(0.0, time.time() - _scheduler_state.get("_received_at", 0))
    result = {
        key: value for key, value in _scheduler_state.items()
        if key != "_received_at"
    }
    result["stale"] = age > 30
    result["age_seconds"] = round(age, 1)
    return result


# ── Workers ─────────────────────────────────────────────────────────

PI_SESSION_ROOT = Path("/tmp/rabbit-pi")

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
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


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
    if worker_name in {".", ".."} or Path(worker_name).name != worker_name:
        return {"events": [], "error": "no session directory"}
    session_dir = PI_SESSION_ROOT / worker_name / "sessions"
    if not session_dir.is_dir():
        return {"events": [], "error": "no session directory"}

    files = sorted(session_dir.glob("*.jsonl"), key=lambda file: file.stat().st_mtime)
    if not files:
        return {"events": [], "error": "no sessions"}

    latest = files[-1]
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
        with latest.open(encoding="utf-8") as session_file:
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
                continue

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
                    call_id = item.get("id") or f"{line_number}:{content_index}"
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
                    nested = item.get("content", [])
                    text = "".join(
                        str(part.get("text", ""))
                        for part in nested
                        if isinstance(part, dict)
                    )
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

                if (item_type == "toolResult" or role == "toolResult") and text:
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

    except OSError as exc:
        return {"events": [], "error": str(exc)}

    now = datetime.now(timezone.utc)
    file_mtime = datetime.fromtimestamp(latest.stat().st_mtime, timezone.utc)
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


@router.get("/workers/config")
def workers_config():
    """Return the raw YAML config and parsed workers for the UI."""
    config = _read_dispatch_config()
    path = _dispatch_yaml_path()
    raw = path.read_text() if path.is_file() else ""
    return {
        "config": raw,
        "source": str(path),
        "workers": _configured_workers(),
        "server": config.get("server", ""),
        "runtime": config.get("runtime", {}),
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


@router.put("/workers/config")
def update_workers_config(body: WorkersConfigUpdate):
    """Update worker definitions in dispatch.yaml.

    Accepts either a workers list (from the UI) or a raw config string.
    When given a workers list, merges it into the existing config so
    non-worker settings (server, runtime, tasks) are preserved.
    """
    path = _dispatch_yaml_path()
    if not path.parent.is_dir():
        return {"accepted": False, "error": "Configuration directory not found"}

    if body.workers:
        # UI sends worker objects — merge into existing config.
        config = _read_dispatch_config()
        config["workers"] = [worker.model_dump() for worker in body.workers]
        try:
            DispatchConfig.model_validate(config)
        except ValidationError as exc:
            raise HTTPException(422, f"Invalid dispatcher configuration: {exc}") from exc
        _write_dispatch_config(config)
    elif body.config:
        # Legacy: raw YAML string
        try:
            import yaml
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                raise ValueError("expected a mapping")
            DispatchConfig.model_validate(parsed)
        except (ValueError, ValidationError) as exc:
            raise HTTPException(422, f"Invalid dispatcher configuration: {exc}") from exc
        path.write_text(body.config, encoding="utf-8")
    else:
        raise HTTPException(422, "No workers or config provided")

    return {"accepted": True, **workers_config()}


@router.post("/workers/config/test")
def test_workers_config(body: WorkersConfigTestBody):
    """Validate a worker configuration without saving."""
    if body.config:
        try:
            import yaml
            parsed = yaml.safe_load(body.config)
            if not isinstance(parsed, dict):
                return {"accepted": False, "valid": False, "error": "Expected a mapping"}
            workers = parsed.get("workers", [])
            if not isinstance(workers, list):
                return {"accepted": False, "valid": False, "error": "workers must be a list"}
            return {"accepted": True, "valid": True}
        except Exception as e:
            return {"accepted": False, "valid": False, "error": str(e)}

    if body.worker:
        required = {"name", "type", "task_types"}
        missing = required - set(body.worker.keys())
        if missing:
            return {"accepted": False, "valid": False, "error": f"Missing fields: {missing}"}
        return {"accepted": True, "valid": True}

    return {"accepted": False, "valid": False, "error": "No config or worker provided"}


# ── Vulnerabilities ──────────────────────────────────────────────────

@router.get("/vulnerabilities")
def list_vulnerabilities():
    with db.get_conn() as conn:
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
def vuln_export():
    return list_vulnerabilities()


# ── Audit ────────────────────────────────────────────────────────────

@router.get("/audit")
def list_audit(limit: int = 100):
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
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        steps = conn.execute(
            "SELECT id, description, worker, concluded_at, created_at FROM steps WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, producer_step_id, created_at FROM facts WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
        goals = conn.execute(
            "SELECT id, description, status, created_at, completed_at FROM goals WHERE project_id=? ORDER BY created_at",
            (project_id,),
        ).fetchall()
    events: list[dict] = []
    for goal in goals:
        events.append({
            "id": f"goal-{goal['id']}",
            "event_type": "goal_created",
            "description": (goal["description"] or "")[:200],
            "timestamp": goal["created_at"],
            "actor": "system",
            "node_id": goal["id"],
        })
        if goal["status"] != "active":
            events.append({
                "id": f"goal-{goal['id']}-status",
                "event_type": f"goal_{goal['status']}",
                "description": f"Goal {goal['id']} is {goal['status']}",
                "timestamp": goal["completed_at"] or goal["created_at"],
                "actor": "system",
                "node_id": goal["id"],
            })
    for step in steps:
        events.append({
            "id": f"step-{step['id']}",
            "event_type": "step_created",
            "description": (step["description"] or "")[:200],
            "timestamp": step["created_at"],
            "actor": step["worker"] or "system",
            "node_id": step["id"],
        })
        if step["concluded_at"]:
            events.append({
                "id": f"step-{step['id']}-done",
                "event_type": "step_concluded",
                "description": f"Step {step['id']} concluded",
                "timestamp": step["concluded_at"],
                "actor": step["worker"] or "system",
                "node_id": step["id"],
            })
    for fact in facts:
        events.append({
            "id": f"fact-{fact['id']}",
            "event_type": "fact_created",
            "description": (fact["description"] or "")[:200],
            "timestamp": fact["created_at"],
            "actor": fact["producer_step_id"] or "system",
            "node_id": fact["id"],
        })
    events.sort(key=lambda event: event["timestamp"] or "")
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
        total_steps = conn.execute(
            "SELECT COUNT(*) AS c FROM steps WHERE project_id=?", (project_id,)
        ).fetchone()["c"]

    fact_records = [dict(fact) for fact in facts]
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
    if result["key_findings"]:
        for finding in result["key_findings"]:
            lines.append(f"- {finding['description'][:200]}")
    else:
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
    _ensure_users_table()
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT password_hash,password_salt FROM web_users WHERE id=?",
            (user["id"],),
        ).fetchone()
        if row is None or _hash_password(body.current_password, row["password_salt"]) != row["password_hash"]:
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


class ExportBody(BaseModel):
    format: str = "json"


@router.get("/projects/{project_id}/export")
def export_project(project_id: str, format: str = "json"):
    """Export project data."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, title, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        steps = conn.execute(
            "SELECT id, description, concluded_at FROM steps WHERE project_id=?", (project_id,)
        ).fetchall()
        facts = conn.execute(
            "SELECT id, description, created_at FROM facts WHERE project_id=?", (project_id,)
        ).fetchall()
        goals = conn.execute(
            "SELECT id, description, status FROM goals WHERE project_id=?", (project_id,)
        ).fetchall()
    return {
        "project": dict(project),
        "goals": [dict(g) for g in goals],
        "steps": [dict(s) for s in steps],
        "facts": [dict(f) for f in facts],
    }


class ReopenBody(BaseModel):
    reason: str = ""


@router.post("/projects/{project_id}/reopen")
def reopen_project(project_id: str, body: ReopenBody):
    """Reopen a completed project."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id, status FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        if project["status"] != "completed":
            raise HTTPException(409, "Project is not completed")
        conn.execute(
            "UPDATE projects SET status='active' WHERE id=?", (project_id,)
        )
    return {"accepted": True}


@router.get("/projects/{project_id}/execution-traces")
def list_execution_traces(project_id: str):
    """List execution traces for the project."""
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? ORDER BY created_at DESC LIMIT 100",
            (project_id,),
        ).fetchall()
    return [_execution_trace_list_item(row) for row in rows]


@router.get("/projects/{project_id}/executions/{execution_id}/trace")
def get_execution_trace(project_id: str, execution_id: str):
    """Get a single execution trace."""
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT id, step_id, kind, status, worker, created_at, started_at, finished_at "
            "FROM executions WHERE project_id=? AND id=?",
            (project_id, execution_id),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Execution not found")
    return _execution_trace_document(row)


class ConcludeBody(BaseModel):
    description: str = ""
    worker: str = ""


@router.post("/projects/{project_id}/steps/{step_id}/conclude")
def conclude_step_api(project_id: str, step_id: str, body: ConcludeBody, request: Request):
    """Conclude a step with a result."""
    from cairn.server.routers.steps import _identity, get_execution, step_model, _step, lease_time, utcnow
    execution_id, generation = _identity(request)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = get_execution(conn, project_id, step_id, execution_id)
        if row["generation"] != generation or row["status"] not in {"claimed", "running"}:
            raise HTTPException(409, "Execution identity is stale")
        now = utcnow()
        # Publish the fact
        fact_id = f"f_{execution_id[:8]}"
        conn.execute(
            "INSERT INTO facts(id, project_id, description, producer_step_id, kind, created_at) "
            "VALUES(?,?,?,?,?,?)",
            (fact_id, project_id, body.description or "concluded", step_id, "observation", now),
        )
        # Finish the step
        conn.execute(
            "UPDATE steps SET to_fact_id=?, concluded_at=? WHERE project_id=? AND id=?",
            (fact_id, now, project_id, step_id),
        )
        updated = conn.execute(
            "UPDATE executions SET status='succeeded', finished_at=? "
            "WHERE id=? AND status IN ('claimed','running')",
            (now, execution_id),
        )
        if updated.rowcount != 1:
            raise HTTPException(409, "Execution identity is stale")
        return step_model(conn, _step(conn, project_id, step_id))


class TitleBody(BaseModel):
    title: str


@router.put("/projects/{project_id}/title")
def update_project_title(project_id: str, body: TitleBody):
    """Update a project title."""
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT id FROM projects WHERE id=?", (project_id,)
        ).fetchone()
        if not project:
            raise HTTPException(404, "Project not found")
        conn.execute(
            "UPDATE projects SET title=? WHERE id=?", (body.title, project_id)
        )
    return {"accepted": True}
