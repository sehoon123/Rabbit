from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import math
from typing import Any
import uuid

from fastapi import HTTPException

from cairn.server.artifacts import _artifact_from_row
from cairn.server.db import get_conn
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.models import ArtifactMetadata
from cairn.server.services import utcnow


MAX_EXECUTION_TRACE_BYTES = 256 * 1024
# The recorder allows eight nested tool-value levels beneath the trace envelope.
# Node traversal is still bounded by the 256 KiB body and per-tool-field limits.
MAX_TRACE_JSON_DEPTH = 16
MAX_TRACE_JSON_NODES = MAX_EXECUTION_TRACE_BYTES + 1
MAX_TRACE_STRING_CHARS = 4096
MAX_TRACE_EVENT_LINES = 4096
MAX_TRACE_FIELD_BYTES = 1024
_ALLOWED_PHASES = {
    "decide": frozenset({"decide"}),
    "execute": frozenset({"execute", "execute_conclude", "execute_conclude_format"}),
}


@dataclass(frozen=True, slots=True)
class ExecutionTraceContent:
    metadata: ArtifactMetadata
    content: bytes
    replayed: bool


def execution_trace_artifact_id(execution_id: str) -> str:
    namespace_value = uuid.uuid5(uuid.NAMESPACE_URL, "rabbit.execution-trace.v1")
    return "art_" + uuid.uuid5(namespace_value, execution_id).hex


def _decode_canonical_trace(content: bytes) -> dict[str, Any]:
    if not content:
        raise HTTPException(422, "Execution trace must not be empty")
    if len(content) > MAX_EXECUTION_TRACE_BYTES:
        raise HTTPException(413, "Execution trace exceeds the byte limit")

    def reject_duplicate_members(pairs):
        value: dict[str, Any] = {}
        for key, member in pairs:
            if key in value:
                raise ValueError("duplicate member")
            value[key] = member
        return value

    try:
        value = json.loads(
            content,
            object_pairs_hook=reject_duplicate_members,
            parse_constant=lambda _value: (_ for _ in ()).throw(ValueError("non-finite number")),
        )
    except (RecursionError, UnicodeError, ValueError) as exc:
        raise HTTPException(422, "Execution trace must be valid JSON") from exc
    if type(value) is not dict:
        raise HTTPException(422, "Execution trace must be a JSON object")

    nodes = 0

    def validate_json(item: Any, depth: int) -> None:
        nonlocal nodes
        nodes += 1
        if nodes > MAX_TRACE_JSON_NODES or depth > MAX_TRACE_JSON_DEPTH:
            raise HTTPException(422, "Execution trace JSON is too complex")
        if item is None or type(item) in {bool, int}:
            return
        if type(item) is float:
            if not math.isfinite(item):
                raise HTTPException(422, "Execution trace contains a non-finite number")
            return
        if type(item) is str:
            if len(item) > MAX_TRACE_STRING_CHARS:
                raise HTTPException(422, "Execution trace string exceeds the limit")
            return
        if type(item) is list:
            for member in item:
                validate_json(member, depth + 1)
            return
        if type(item) is dict:
            for key, member in item.items():
                if type(key) is not str or not key or len(key) > 256:
                    raise HTTPException(422, "Execution trace member name is invalid")
                validate_json(member, depth + 1)
            return
        raise HTTPException(422, "Execution trace contains an unsupported JSON value")

    validate_json(value, 0)
    try:
        canonical = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (RecursionError, UnicodeEncodeError, ValueError) as exc:
        raise HTTPException(422, "Execution trace must use valid Unicode JSON") from exc
    if canonical != content:
        raise HTTPException(422, "Execution trace must use canonical JSON encoding")
    return value


def _validate_trace_contract(
    value: dict[str, Any], *, execution_id: str, execution_kind: str,
) -> None:
    required = {
        "version",
        "diagnostic_only",
        "execution_id",
        "execution_kind",
        "redaction",
        "complete",
        "phases",
        "summary",
    }
    if set(value) != required:
        raise HTTPException(422, "Execution trace members are invalid")
    if (
        type(value["version"]) is not int
        or value["version"] != 1
        or value["diagnostic_only"] is not True
        or value["execution_id"] != execution_id
        or value["execution_kind"] != execution_kind
        or value["redaction"] != "credentials_removed"
        or type(value["complete"]) is not bool
        or type(value["phases"]) is not list
        or not 1 <= len(value["phases"]) <= 8
        or type(value["summary"]) is not dict
    ):
        raise HTTPException(422, "Execution trace contract is invalid")
    if set(value["summary"]) != {"parse_errors", "phase_count", "tool_count", "truncated"}:
        raise HTTPException(422, "Execution trace summary is invalid")
    summary = value["summary"]
    if (
        any(type(summary[key]) is not int or summary[key] < 0 for key in ("parse_errors", "phase_count", "tool_count"))
        or type(summary["truncated"]) is not bool
        or summary["phase_count"] != len(value["phases"])
        or summary["tool_count"] > 64
    ):
        raise HTTPException(422, "Execution trace summary is invalid")

    tool_count = 0
    parse_errors = 0
    truncated = False
    phase_members = {
        "phase", "returncode", "timed_out", "cancelled", "cancel_reason",
        "stream_truncated", "event_lines", "parse_errors", "tools",
    }
    allowed_phases = _ALLOWED_PHASES.get(execution_kind)
    if allowed_phases is None:
        raise HTTPException(422, "Execution trace kind is invalid")
    tool_members = {
        "call_id", "name", "arguments", "result", "status", "is_error", "duration_ms",
    }
    for phase in value["phases"]:
        if type(phase) is not dict or set(phase) != phase_members:
            raise HTTPException(422, "Execution trace phase is invalid")
        if (
            type(phase["phase"]) is not str
            or phase["phase"] not in allowed_phases
            or (phase["returncode"] is not None and type(phase["returncode"]) is not int)
            or type(phase["timed_out"]) is not bool
            or type(phase["cancelled"]) is not bool
            or (
                phase["cancel_reason"] is not None
                and (
                    type(phase["cancel_reason"]) is not str
                    or len(phase["cancel_reason"].encode("utf-8")) > 128
                )
            )
            or type(phase["stream_truncated"]) is not bool
            or type(phase["event_lines"]) is not int
            or not 0 <= phase["event_lines"] <= MAX_TRACE_EVENT_LINES
            or type(phase["parse_errors"]) is not int
            or not 0 <= phase["parse_errors"] <= MAX_TRACE_EVENT_LINES
            or type(phase["tools"]) is not list
        ):
            raise HTTPException(422, "Execution trace phase is invalid")
        if phase["parse_errors"] > phase["event_lines"] or len(phase["tools"]) > phase["event_lines"]:
            raise HTTPException(422, "Execution trace line accounting is invalid")
        parse_errors += phase["parse_errors"]
        truncated = truncated or phase["stream_truncated"]
        for tool in phase["tools"]:
            if type(tool) is not dict or set(tool) != tool_members:
                raise HTTPException(422, "Execution trace tool entry is invalid")
            if (
                type(tool["call_id"]) is not str
                or not tool["call_id"]
                or len(tool["call_id"].encode("utf-8")) > 256
                or type(tool["name"]) is not str
                or not tool["name"]
                or len(tool["name"].encode("utf-8")) > 256
                or type(tool["status"]) is not str
                or tool["status"] not in {"completed", "interrupted"}
                or (tool["is_error"] is not None and type(tool["is_error"]) is not bool)
                or (
                    tool["duration_ms"] is not None
                    and (type(tool["duration_ms"]) is not int or tool["duration_ms"] < 0)
                )
            ):
                raise HTTPException(422, "Execution trace tool entry is invalid")
            for field_name in ("arguments", "result"):
                try:
                    encoded_field = json.dumps(
                        tool[field_name],
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                        allow_nan=False,
                    ).encode("utf-8")
                except (RecursionError, UnicodeEncodeError, ValueError) as exc:
                    raise HTTPException(422, "Execution trace tool field is invalid") from exc
                if len(encoded_field) > MAX_TRACE_FIELD_BYTES:
                    raise HTTPException(422, "Execution trace tool field exceeds the byte limit")
            tool_count += 1
    if (
        tool_count != summary["tool_count"]
        or parse_errors != summary["parse_errors"]
        or truncated != summary["truncated"]
        or value["complete"] != (not truncated and parse_errors == 0)
    ):
        raise HTTPException(422, "Execution trace summary does not match its phases")


def _validate_execution_id(execution_id: str) -> None:
    try:
        parsed = uuid.UUID(execution_id)
    except (AttributeError, ValueError) as exc:
        raise HTTPException(404, "Execution not found") from exc
    if str(parsed) != execution_id:
        raise HTTPException(404, "Execution not found")


def put_execution_trace(
    *, project_id: str, execution_id: str, actor_id: str, content: bytes,
) -> ExecutionTraceContent:
    _validate_execution_id(execution_id)
    value = _decode_canonical_trace(content)
    artifact_id = execution_trace_artifact_id(execution_id)
    digest = hashlib.sha256(content).hexdigest()

    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        execution = conn.execute(
            "SELECT kind, owner_actor, status FROM executions WHERE execution_id = ? AND project_id = ?",
            (execution_id, project_id),
        ).fetchone()
        if execution is None:
            raise HTTPException(404, "Execution not found")
        if execution["owner_actor"] != actor_id:
            raise HTTPException(403, "Execution trace uploader does not own the execution")
        _validate_trace_contract(
            value,
            execution_id=execution_id,
            execution_kind=execution["kind"],
        )
        if execution["status"] in {"claimed", "running"}:
            raise HTTPException(409, "Execution must be terminal before trace upload")
        existing = conn.execute(
            "SELECT * FROM artifacts WHERE artifact_id = ? AND project_id = ?",
            (artifact_id, project_id),
        ).fetchone()
        if existing is not None:
            metadata = _artifact_from_row(existing)
            if (
                existing["content"] != content
                or metadata.execution_id != execution_id
                or metadata.kind != "diagnostic"
                or metadata.media_type != EXECUTION_TRACE_MEDIA_TYPE
                or metadata.redaction != "credentials_removed"
                or metadata.provenance is not None
            ):
                raise HTTPException(409, "Execution trace conflicts with the stored trace")
            return ExecutionTraceContent(metadata, content, True)

        created_at = utcnow()
        conn.execute(
            "INSERT INTO artifacts "
            "(artifact_id, project_id, execution_id, kind, media_type, byte_length, sha256, "
            "content, redaction, provenance_json, created_at) "
            "VALUES (?, ?, ?, 'diagnostic', ?, ?, ?, ?, 'credentials_removed', NULL, ?)",
            (
                artifact_id,
                project_id,
                execution_id,
                EXECUTION_TRACE_MEDIA_TYPE,
                len(content),
                digest,
                content,
                created_at,
            ),
        )
        metadata = ArtifactMetadata.model_validate(
            {
                "artifact_id": artifact_id,
                "project_id": project_id,
                "execution_id": execution_id,
                "kind": "diagnostic",
                "media_type": EXECUTION_TRACE_MEDIA_TYPE,
                "byte_length": len(content),
                "sha256": digest,
                "redaction": "credentials_removed",
                "provenance": None,
                "created_at": created_at,
            },
            strict=True,
        )
        return ExecutionTraceContent(metadata, content, False)


def list_execution_traces(*, project_id: str) -> list[dict[str, Any]]:
    with get_conn() as conn:
        project = conn.execute(
            "SELECT 1 FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        if project is None:
            raise HTTPException(404, "Project not found")
        rows = conn.execute(
            "SELECT e.execution_id AS linked_execution_id, e.kind AS execution_kind, "
            "e.step_id AS linked_step_id, e.worker AS execution_worker, "
            "e.status AS execution_status, e.started_at AS execution_started_at, "
            "e.finished_at AS execution_finished_at, e.reason AS execution_reason, "
            "a.artifact_id, a.project_id AS artifact_project_id, "
            "a.execution_id AS artifact_execution_id, a.kind AS artifact_kind, "
            "a.media_type, a.byte_length, a.sha256, a.redaction, "
            "a.provenance_json, a.created_at "
            "FROM executions e JOIN artifacts a "
            "ON a.execution_id = e.execution_id AND a.project_id = e.project_id "
            "WHERE e.project_id = ? AND a.media_type = ? "
            "ORDER BY a.created_at DESC, e.execution_id DESC",
            (project_id, EXECUTION_TRACE_MEDIA_TYPE),
        ).fetchall()
        traces: list[dict[str, Any]] = []
        for row in rows:
            try:
                metadata = ArtifactMetadata.model_validate(
                    {
                        "artifact_id": row["artifact_id"],
                        "project_id": row["artifact_project_id"],
                        "execution_id": row["artifact_execution_id"],
                        "kind": row["artifact_kind"],
                        "media_type": row["media_type"],
                        "byte_length": row["byte_length"],
                        "sha256": row["sha256"],
                        "redaction": row["redaction"],
                        "provenance": None,
                        "created_at": row["created_at"],
                    },
                    strict=True,
                )
            except ValueError as exc:
                raise HTTPException(409, "Stored execution trace is invalid") from exc
            if (
                metadata.project_id != project_id
                or metadata.execution_id != row["linked_execution_id"]
                or metadata.artifact_id != execution_trace_artifact_id(row["linked_execution_id"])
                or metadata.kind != "diagnostic"
                or not 1 <= metadata.byte_length <= MAX_EXECUTION_TRACE_BYTES
                or metadata.redaction != "credentials_removed"
                or row["provenance_json"] is not None
            ):
                raise HTTPException(409, "Stored execution trace is invalid")
            traces.append(
                {
                    "execution_id": row["linked_execution_id"],
                    "execution_kind": row["execution_kind"],
                    "step_id": row["linked_step_id"],
                    "worker": row["execution_worker"],
                    "status": row["execution_status"],
                    "started_at": row["execution_started_at"],
                    "finished_at": row["execution_finished_at"],
                    "reason": row["execution_reason"],
                    "artifact_id": metadata.artifact_id,
                    "trace_created_at": metadata.created_at,
                    "byte_length": metadata.byte_length,
                    "sha256": metadata.sha256,
                }
            )
        return traces


def get_execution_trace(*, project_id: str, execution_id: str) -> ExecutionTraceContent:
    _validate_execution_id(execution_id)
    artifact_id = execution_trace_artifact_id(execution_id)
    with get_conn() as conn:
        execution = conn.execute(
            "SELECT kind FROM executions WHERE execution_id = ? AND project_id = ?",
            (execution_id, project_id),
        ).fetchone()
        if execution is None:
            raise HTTPException(404, "Execution not found")
        row = conn.execute(
            "SELECT * FROM artifacts WHERE artifact_id = ? AND project_id = ?",
            (artifact_id, project_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Execution trace not found")
        metadata = _artifact_from_row(row)
        if (
            metadata.execution_id != execution_id
            or metadata.kind != "diagnostic"
            or metadata.media_type != EXECUTION_TRACE_MEDIA_TYPE
            or not 1 <= metadata.byte_length <= MAX_EXECUTION_TRACE_BYTES
            or metadata.redaction != "credentials_removed"
            or metadata.provenance is not None
        ):
            raise HTTPException(409, "Stored execution trace is invalid")
        try:
            value = _decode_canonical_trace(row["content"])
            _validate_trace_contract(
                value,
                execution_id=execution_id,
                execution_kind=execution["kind"],
            )
        except HTTPException as exc:
            raise HTTPException(409, "Stored execution trace is invalid") from exc
        return ExecutionTraceContent(metadata, row["content"], False)
