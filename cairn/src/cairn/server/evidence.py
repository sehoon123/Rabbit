from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from datetime import datetime
from typing import Any

from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    canonical_request_hash,
    load_receipt,
    record_receipt,
    strict_json_loads,
)
from cairn.server.db import get_conn
from cairn.server.models import (
    AdvanceConditionCommand,
    AdvanceConditionEventPayload,
    AdvanceConditionResult,
    BindConditionCommand,
    BindConditionEventPayload,
    BindConditionResult,
    ConditionRef,
    EvidenceCommand,
    EvidenceCommandResult,
    EvidenceEvent,
    EvidenceEventPayload,
    RetractConditionCommand,
    RetractConditionEventPayload,
    RetractConditionResult,
)
from cairn.server.services import record_planning_change

_IJSON_MAX_INTEGER = 2**53 - 1
_EVENT_TYPES = {
    "bind": "evidence.condition.bound",
    "advance": "evidence.condition.advanced",
    "retract": "evidence.condition.retracted",
}
_RESULT_ADAPTER = TypeAdapter(EvidenceCommandResult)
_PAYLOAD_ADAPTER = TypeAdapter(EvidenceEventPayload)


def _invalid_receipt() -> HTTPException:
    return HTTPException(
        409,
        {"code": "INVALID_RECEIPT", "message": "Evidence command receipt is invalid"},
    )


def _conflict(code: str, message: str) -> HTTPException:
    return HTTPException(409, {"code": code, "message": message})


def _load_event(
    conn: sqlite3.Connection,
    project_id: str,
    event_seq: int,
    *,
    replay: bool = False,
) -> tuple[dict[str, Any], Any]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(type) AS type_type, CAST(type AS BLOB) AS type_bytes, "
        "typeof(execution_id) AS execution_id_type, CAST(execution_id AS BLOB) AS execution_id_bytes, "
        "typeof(actor_id) AS actor_id_type, CAST(actor_id AS BLOB) AS actor_id_bytes, "
        "typeof(created_at) AS created_at_type, CAST(created_at AS BLOB) AS created_at_bytes, "
        "typeof(payload_json) AS payload_json_type, "
        "CAST(payload_json AS BLOB) AS payload_json_bytes "
        "FROM events WHERE project_id = ? AND event_seq = ? "
        "AND type IN ('evidence.condition.bound', "
        "'evidence.condition.advanced', 'evidence.condition.retracted')",
        (project_id, event_seq),
    ).fetchone()
    if stored is None:
        if replay:
            raise _invalid_receipt()
        raise HTTPException(404, "Evidence event not found")
    try:
        row = {
            "project_id": _stored_text(stored, "project_id"),
            "event_seq": _stored_integer(stored, "event_seq"),
            "type": _stored_text(stored, "type"),
            "execution_id": _stored_text(stored, "execution_id", nullable=True),
            "actor_id": _stored_text(stored, "actor_id"),
            "created_at": _stored_text(stored, "created_at"),
        }
        payload_json = _stored_text(stored, "payload_json")
        if (
            row["project_id"] != project_id
            or row["event_seq"] != event_seq
            or row["type"] not in _EVENT_TYPES.values()
            or row["execution_id"] is not None
            or not row["actor_id"].startswith("user:")
        ):
            raise ValueError("invalid evidence event storage")
        created_at = datetime.strptime(row["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        if created_at.strftime("%Y-%m-%dT%H:%M:%SZ") != row["created_at"]:
            raise ValueError("invalid evidence event timestamp")
        payload_value = strict_json_loads(payload_json)
        payload = _PAYLOAD_ADAPTER.validate_python(payload_value, strict=True)
        if (
            _EVENT_TYPES[payload.command] != row["type"]
            or payload.event_seq != row["event_seq"]
        ):
            raise ValueError("evidence event type or sequence does not match its payload")
    except HTTPException:
        raise
    except (
        KeyError,
        RecursionError,
        TypeError,
        UnicodeError,
        ValueError,
        ValidationError,
    ) as exc:
        raise _invalid_receipt() from exc
    return row, payload


def read_evidence_event(conn: sqlite3.Connection, project_id: str, event_seq: int) -> EvidenceEvent:
    row, payload = _load_event(conn, project_id, event_seq)
    try:
        return EvidenceEvent(
            project_id=project_id,
            event_seq=event_seq,
            type=row["type"],
            actor_id=row["actor_id"],
            actor_kind="operator",
            created_at=row["created_at"],
            payload=payload,
        )
    except ValidationError as exc:
        raise _invalid_receipt() from exc


def _metadata(value: Any) -> dict[str, int]:
    if not isinstance(value, dict) or set(value) != {
        "knowledge_revision",
        "planning_revision",
        "event_seq",
    }:
        raise _invalid_receipt()
    if any(type(value[name]) is not int or not 0 <= value[name] <= _IJSON_MAX_INTEGER for name in value):
        raise _invalid_receipt()
    return value


def _stored_text(
    row: sqlite3.Row,
    name: str,
    *,
    nullable: bool = False,
) -> str | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type != "text" or type(value) is not bytes:
        raise _invalid_receipt()
    try:
        return value.decode("utf-8")
    except UnicodeError as exc:
        raise _invalid_receipt() from exc


def _stored_integer(
    row: sqlite3.Row,
    name: str,
    *,
    nullable: bool = False,
) -> int | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type != "integer" or type(value) is not bytes:
        raise _invalid_receipt()
    try:
        decoded = value.decode("ascii")
        parsed = int(decoded)
    except (UnicodeError, ValueError) as exc:
        raise _invalid_receipt() from exc
    if str(parsed) != decoded:
        raise _invalid_receipt()
    return parsed


def _decode_version_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "project_id": _stored_text(row, "project_id"),
        "scope_id": _stored_text(row, "scope_id"),
        "generation": _stored_integer(row, "generation"),
        "scope_label": _stored_text(row, "scope_label"),
        "event_seq": _stored_integer(row, "event_seq"),
    }


def _decode_assertion_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "project_id": _stored_text(row, "project_id"),
        "fact_id": _stored_text(row, "fact_id"),
        "event_seq": _stored_integer(row, "event_seq"),
        "scope_id": _stored_text(row, "scope_id", nullable=True),
        "generation": _stored_integer(row, "generation", nullable=True),
    }


def _prevalidate_evidence_receipt_storage(
    conn: sqlite3.Connection,
    *,
    scope_key: str,
    actor_id: str,
    submission_key: str,
) -> None:
    row = conn.execute(
        "SELECT "
        "typeof(scope_key) AS scope_key_type, CAST(scope_key AS BLOB) AS scope_key_bytes, "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(actor_id) AS actor_id_type, CAST(actor_id AS BLOB) AS actor_id_bytes, "
        "typeof(submission_key) AS submission_key_type, "
        "CAST(submission_key AS BLOB) AS submission_key_bytes, "
        "typeof(request_hash) AS request_hash_type, CAST(request_hash AS BLOB) AS request_hash_bytes, "
        "typeof(method) AS method_type, CAST(method AS BLOB) AS method_bytes, "
        "typeof(path) AS path_type, CAST(path AS BLOB) AS path_bytes, "
        "typeof(execution_id) AS execution_id_type, CAST(execution_id AS BLOB) AS execution_id_bytes, "
        "typeof(response_body_json) AS response_body_json_type, "
        "CAST(response_body_json AS BLOB) AS response_body_json_bytes, "
        "typeof(response_meta_json) AS response_meta_json_type, "
        "CAST(response_meta_json AS BLOB) AS response_meta_json_bytes, "
        "typeof(status_code) AS status_code_type, CAST(status_code AS BLOB) AS status_code_bytes, "
        "typeof(created_at) AS created_at_type, CAST(created_at AS BLOB) AS created_at_bytes "
        "FROM receipts WHERE scope_key = ? AND actor_id = ? AND submission_key = ?",
        (scope_key, actor_id, submission_key),
    ).fetchone()
    if row is None:
        return
    for name in (
        "scope_key",
        "actor_id",
        "submission_key",
        "request_hash",
        "method",
        "path",
        "response_body_json",
        "response_meta_json",
        "created_at",
    ):
        _stored_text(row, name)
    _stored_text(row, "project_id", nullable=True)
    _stored_text(row, "execution_id", nullable=True)
    _stored_integer(row, "status_code")


def _version_row(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    condition_ref: ConditionRef,
    maximum_event_seq: int,
) -> dict[str, Any]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions "
        "WHERE project_id = ? AND scope_id = ? AND generation = ?",
        (project_id, condition_ref.scope_id, condition_ref.generation),
    ).fetchone()
    if stored is None:
        raise _invalid_receipt()
    row = _decode_version_row(stored)
    if (
        row["project_id"] != project_id
        or row["scope_id"] != condition_ref.scope_id
        or type(row["generation"]) is not int
        or row["generation"] != condition_ref.generation
        or type(row["event_seq"]) is not int
        or row["event_seq"] > maximum_event_seq
    ):
        raise _invalid_receipt()
    _, origin = _load_event(conn, project_id, row["event_seq"], replay=True)
    if condition_ref.generation == 1:
        if (
            not isinstance(origin, BindConditionEventPayload)
            or origin.condition_ref != condition_ref
            or origin.new_scope_label != row["scope_label"]
        ):
            raise _invalid_receipt()
    elif (
        not isinstance(origin, AdvanceConditionEventPayload)
        or origin.condition_ref != condition_ref
        or origin.scope_label != row["scope_label"]
    ):
        raise _invalid_receipt()
    return row


def _prior_assertion(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    fact_id: str,
    expected_event_seq: int | None,
    before_event_seq: int,
) -> tuple[dict[str, Any] | None, ConditionRef | None]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions "
        "WHERE project_id = ? AND fact_id = ? AND event_seq < ? "
        "ORDER BY event_seq DESC LIMIT 1",
        (project_id, fact_id, before_event_seq),
    ).fetchone()
    if expected_event_seq is None:
        if stored is not None:
            raise _invalid_receipt()
        return None, None
    if stored is None:
        raise _invalid_receipt()
    latest = _decode_assertion_row(stored)
    if (
        latest["project_id"] != project_id
        or latest["fact_id"] != fact_id
        or type(latest["event_seq"]) is not int
        or latest["event_seq"] != expected_event_seq
    ):
        raise _invalid_receipt()
    _, origin = _load_event(conn, project_id, expected_event_seq, replay=True)
    if latest["scope_id"] is None and latest["generation"] is None:
        if not isinstance(origin, RetractConditionEventPayload) or origin.fact_id != fact_id:
            raise _invalid_receipt()
        return latest, None
    try:
        ref = ConditionRef(scope_id=latest["scope_id"], generation=latest["generation"])
    except ValidationError as exc:
        raise _invalid_receipt() from exc
    if (
        not isinstance(origin, BindConditionEventPayload)
        or origin.fact_id != fact_id
        or origin.condition_ref != ref
    ):
        raise _invalid_receipt()
    _version_row(
        conn,
        project_id=project_id,
        condition_ref=ref,
        maximum_event_seq=expected_event_seq,
    )
    return latest, ref


def _assert_replay_rows(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    command: Any,
    result: Any,
    payload: Any,
) -> None:
    stored_assertion = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions WHERE project_id = ? AND event_seq = ?",
        (project_id, result.event_seq),
    ).fetchone()
    assertion = (
        None if stored_assertion is None else _decode_assertion_row(stored_assertion)
    )
    stored_version = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions WHERE project_id = ? AND event_seq = ?",
        (project_id, result.event_seq),
    ).fetchone()
    version = None if stored_version is None else _decode_version_row(stored_version)

    if isinstance(result, BindConditionResult):
        expected_assertion = (
            project_id,
            result.fact_id,
            result.event_seq,
            result.condition_ref.scope_id,
            result.condition_ref.generation,
        )
        if assertion is None or tuple(assertion.values()) != expected_assertion:
            raise _invalid_receipt()
        if result.assertion_event_seq != result.event_seq:
            raise _invalid_receipt()
        _, previous_ref = _prior_assertion(
            conn,
            project_id=project_id,
            fact_id=result.fact_id,
            expected_event_seq=command.expected_assertion_event_seq,
            before_event_seq=result.event_seq,
        )
        if (
            payload.expected_assertion_event_seq != command.expected_assertion_event_seq
            or payload.previous_ref != previous_ref
        ):
            raise _invalid_receipt()
        if result.scope_created:
            expected_version = (
                project_id,
                result.condition_ref.scope_id,
                1,
                payload.new_scope_label,
                result.event_seq,
            )
            if (
                result.condition_ref.generation != 1
                or payload.new_scope_label is None
                or version is None
                or tuple(version.values()) != expected_version
            ):
                raise _invalid_receipt()
        else:
            if version is not None or payload.new_scope_label is not None:
                raise _invalid_receipt()
            _version_row(
                conn,
                project_id=project_id,
                condition_ref=result.condition_ref,
                maximum_event_seq=result.event_seq - 1,
            )
    elif isinstance(result, AdvanceConditionResult):
        expected_version = (
            project_id,
            result.condition_ref.scope_id,
            result.condition_ref.generation,
            payload.scope_label,
            result.event_seq,
        )
        if (
            assertion is not None
            or version is None
            or tuple(version.values()) != expected_version
        ):
            raise _invalid_receipt()
        if (
            result.previous_ref.scope_id != result.condition_ref.scope_id
            or result.condition_ref.generation != result.previous_ref.generation + 1
        ):
            raise _invalid_receipt()
        predecessor = _version_row(
            conn,
            project_id=project_id,
            condition_ref=result.previous_ref,
            maximum_event_seq=result.event_seq - 1,
        )
        if predecessor["scope_label"] != payload.scope_label:
            raise _invalid_receipt()
    elif isinstance(result, RetractConditionResult):
        expected_assertion = (project_id, result.fact_id, result.event_seq, None, None)
        if (
            version is not None
            or assertion is None
            or tuple(assertion.values()) != expected_assertion
        ):
            raise _invalid_receipt()
        if result.assertion_event_seq != result.event_seq:
            raise _invalid_receipt()
        _, previous_ref = _prior_assertion(
            conn,
            project_id=project_id,
            fact_id=result.fact_id,
            expected_event_seq=command.expected_assertion_event_seq,
            before_event_seq=result.event_seq,
        )
        if (
            previous_ref is None
            or payload.expected_assertion_event_seq != command.expected_assertion_event_seq
            or payload.previous_ref != previous_ref
        ):
            raise _invalid_receipt()
    else:  # pragma: no cover - discriminated adapter closes this branch
        raise _invalid_receipt()


def _validate_replay(
    conn: sqlite3.Connection,
    *,
    receipt: Any,
    project_id: str,
    command: Any,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> tuple[Any, dict[str, int]]:
    try:
        if (
            receipt.scope_key != f"project:{project_id}"
            or receipt.project_id != project_id
            or receipt.actor_id != actor_id
            or receipt.submission_key != submission_key
            or receipt.request_hash != request_hash
            or receipt.method != "POST"
            or receipt.path != path
            or receipt.execution_id is not None
            or receipt.status_code != 200
        ):
            raise _invalid_receipt()
        result = _RESULT_ADAPTER.validate_python(receipt.response_body, strict=True)
        metadata = _metadata(receipt.response_meta)
        if result.project_id != project_id or result.event_seq != metadata["event_seq"]:
            raise _invalid_receipt()
        event, payload = _load_event(conn, project_id, result.event_seq, replay=True)
        if (
            metadata
            != {
                "knowledge_revision": payload.knowledge_revision,
                "planning_revision": payload.planning_revision,
                "event_seq": payload.event_seq,
            }
            or event["actor_id"] != actor_id
            or event["created_at"] != receipt.created_at
            or payload.command != command.command
            or payload.reason != command.reason
            or payload.request_hash != request_hash
            or payload.submission_key_sha256
            != hashlib.sha256(submission_key.encode("utf-8")).hexdigest()
        ):
            raise _invalid_receipt()

        if isinstance(command, BindConditionCommand):
            if (
                not isinstance(result, BindConditionResult)
                or not isinstance(payload, BindConditionEventPayload)
                or result.fact_id != command.fact_id
                or payload.fact_id != command.fact_id
                or payload.expected_assertion_event_seq
                != command.expected_assertion_event_seq
                or payload.condition_ref != result.condition_ref
                or payload.new_scope_label != command.new_scope_label
            ):
                raise _invalid_receipt()
            if command.condition_ref is not None and result.condition_ref != command.condition_ref:
                raise _invalid_receipt()
            if result.scope_created != (command.new_scope_label is not None):
                raise _invalid_receipt()
        elif isinstance(command, AdvanceConditionCommand):
            if (
                not isinstance(result, AdvanceConditionResult)
                or not isinstance(payload, AdvanceConditionEventPayload)
                or result.previous_ref.scope_id != command.scope_id
                or result.previous_ref.generation != command.expected_generation
                or payload.previous_ref != result.previous_ref
                or payload.condition_ref != result.condition_ref
            ):
                raise _invalid_receipt()
        elif isinstance(command, RetractConditionCommand):
            if (
                not isinstance(result, RetractConditionResult)
                or not isinstance(payload, RetractConditionEventPayload)
                or result.fact_id != command.fact_id
                or payload.fact_id != command.fact_id
                or payload.expected_assertion_event_seq
                != command.expected_assertion_event_seq
                or payload.previous_ref != result.previous_ref
            ):
                raise _invalid_receipt()
        else:  # pragma: no cover - request discriminator closes this branch
            raise _invalid_receipt()
        _assert_replay_rows(
            conn,
            project_id=project_id,
            command=command,
            result=result,
            payload=payload,
        )
        return result, metadata
    except HTTPException:
        raise
    except (RecursionError, TypeError, ValueError, ValidationError) as exc:
        raise _invalid_receipt() from exc


def _latest_assertion(conn: sqlite3.Connection, project_id: str, fact_id: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT event_seq, scope_id, generation FROM fact_condition_assertions "
        "WHERE project_id = ? AND fact_id = ? ORDER BY event_seq DESC LIMIT 1",
        (project_id, fact_id),
    ).fetchone()


def command_evidence(
    *,
    project_id: str,
    command: EvidenceCommand,
    actor_id: str,
    submission_key: str,
) -> tuple[EvidenceCommandResult, dict[str, int], bool]:
    path = f"/projects/{project_id}/evidence/commands"
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=command.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=command.expected_project_epoch,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            _prevalidate_evidence_receipt_storage(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
            )
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
            )
        except IdempotencyConflict as exc:
            raise _conflict("IDEMPOTENCY_CONFLICT", str(exc)) from exc
        except (
            RecursionError,
            TypeError,
            UnicodeError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            raise _invalid_receipt() from exc

        if receipt is not None:
            result, metadata = _validate_replay(
                conn,
                receipt=receipt,
                project_id=project_id,
                command=command,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )
            return result, metadata, True

        project = conn.execute(
            "SELECT protocol_mode, status, project_epoch, knowledge_revision, "
            "planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        if project is None:
            raise HTTPException(404, "Project not found")
        if project["protocol_mode"] != "strict_v1":
            raise _conflict("LEGACY_PROJECT", "Legacy projects require an explicit strict_v1 upgrade")
        if project["status"] not in {"active", "stopped", "completed"}:
            raise HTTPException(403, f"Project is {project['status']}")
        if project["project_epoch"] != command.expected_project_epoch:
            raise _conflict("PROJECT_EPOCH_CONFLICT", "Project epoch is stale")
        if any(
            type(project[name]) is not int or not 0 <= project[name] < _IJSON_MAX_INTEGER
            for name in ("knowledge_revision", "planning_revision", "event_seq")
        ):
            raise _conflict("REVISION_LIMIT", "Project revision cannot be advanced")
        committed_metadata = {
            "knowledge_revision": project["knowledge_revision"] + 1,
            "planning_revision": project["planning_revision"] + 1,
            "event_seq": project["event_seq"] + 1,
        }

        scope_created = False
        label: str | None = None
        previous_ref: ConditionRef | None = None
        condition_ref: ConditionRef | None = None
        fact_id: str | None = None

        if isinstance(command, BindConditionCommand):
            fact_id = command.fact_id
            if conn.execute(
                "SELECT 1 FROM facts WHERE id = ? AND project_id = ?",
                (fact_id, project_id),
            ).fetchone() is None:
                raise HTTPException(404, "Fact not found")
            latest = _latest_assertion(conn, project_id, fact_id)
            latest_seq = None if latest is None else latest["event_seq"]
            if latest_seq != command.expected_assertion_event_seq:
                raise _conflict("ASSERTION_CONFLICT", "Fact condition assertion is stale")
            if latest is not None and latest["scope_id"] is not None:
                previous_ref = ConditionRef(
                    scope_id=latest["scope_id"], generation=latest["generation"]
                )
            if command.new_scope_label is not None:
                condition_ref = ConditionRef(scope_id=f"ecs_{uuid.uuid4().hex}", generation=1)
                label = command.new_scope_label
                scope_created = True
            else:
                assert command.condition_ref is not None
                version = conn.execute(
                    "SELECT scope_label FROM evidence_condition_versions "
                    "WHERE project_id = ? AND scope_id = ? AND generation = ?",
                    (project_id, command.condition_ref.scope_id, command.condition_ref.generation),
                ).fetchone()
                if version is None:
                    raise HTTPException(404, "Evidence condition version not found")
                condition_ref = command.condition_ref
            if (
                latest is not None
                and latest["scope_id"] == condition_ref.scope_id
                and latest["generation"] == condition_ref.generation
            ):
                raise _conflict("NO_CHANGE", "Fact is already bound to this condition version")
            payload = BindConditionEventPayload(
                command="bind",
                fact_id=fact_id,
                expected_assertion_event_seq=command.expected_assertion_event_seq,
                previous_ref=previous_ref,
                condition_ref=condition_ref,
                new_scope_label=label,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["bind"]
        elif isinstance(command, AdvanceConditionCommand):
            head = conn.execute(
                "SELECT generation, scope_label FROM evidence_condition_versions "
                "WHERE project_id = ? AND scope_id = ? ORDER BY generation DESC LIMIT 1",
                (project_id, command.scope_id),
            ).fetchone()
            if head is None:
                raise HTTPException(404, "Evidence condition scope not found")
            if head["generation"] != command.expected_generation:
                raise _conflict("GENERATION_CONFLICT", "Evidence condition generation is stale")
            if command.expected_generation >= _IJSON_MAX_INTEGER:
                raise _conflict("GENERATION_LIMIT", "Evidence condition generation cannot be advanced")
            previous_ref = ConditionRef(
                scope_id=command.scope_id, generation=command.expected_generation
            )
            condition_ref = ConditionRef(
                scope_id=command.scope_id, generation=command.expected_generation + 1
            )
            label = head["scope_label"]
            payload = AdvanceConditionEventPayload(
                command="advance",
                previous_ref=previous_ref,
                condition_ref=condition_ref,
                scope_label=label,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["advance"]
        elif isinstance(command, RetractConditionCommand):
            fact_id = command.fact_id
            if conn.execute(
                "SELECT 1 FROM facts WHERE id = ? AND project_id = ?",
                (fact_id, project_id),
            ).fetchone() is None:
                raise HTTPException(404, "Fact not found")
            latest = _latest_assertion(conn, project_id, fact_id)
            if latest is None or latest["event_seq"] != command.expected_assertion_event_seq:
                raise _conflict("ASSERTION_CONFLICT", "Fact condition assertion is stale")
            if latest["scope_id"] is None or latest["generation"] is None:
                raise _conflict("NO_CHANGE", "Fact condition is already retracted")
            previous_ref = ConditionRef(
                scope_id=latest["scope_id"], generation=latest["generation"]
            )
            payload = RetractConditionEventPayload(
                command="retract",
                fact_id=fact_id,
                expected_assertion_event_seq=command.expected_assertion_event_seq,
                previous_ref=previous_ref,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["retract"]
        else:  # pragma: no cover - request discriminator closes this branch
            raise HTTPException(422, "Unsupported evidence command")

        revisions = record_planning_change(
            conn,
            project_id,
            event_type,
            actor_id,
            payload.model_dump(mode="json"),
            increment_knowledge=True,
        )
        event_seq = revisions["event_seq"]
        if revisions != committed_metadata:
            raise RuntimeError("evidence event revisions do not match the committed payload")

        if isinstance(command, BindConditionCommand):
            assert condition_ref is not None and fact_id is not None
            if scope_created:
                conn.execute(
                    "INSERT INTO evidence_condition_versions "
                    "(project_id, scope_id, generation, scope_label, event_seq) VALUES (?, ?, ?, ?, ?)",
                    (project_id, condition_ref.scope_id, condition_ref.generation, label, event_seq),
                )
            conn.execute(
                "INSERT INTO fact_condition_assertions "
                "(project_id, fact_id, event_seq, scope_id, generation) VALUES (?, ?, ?, ?, ?)",
                (project_id, fact_id, event_seq, condition_ref.scope_id, condition_ref.generation),
            )
            result: Any = BindConditionResult(
                command="bind",
                project_id=project_id,
                event_seq=event_seq,
                fact_id=fact_id,
                condition_ref=condition_ref,
                scope_created=scope_created,
                assertion_event_seq=event_seq,
            )
        elif isinstance(command, AdvanceConditionCommand):
            assert condition_ref is not None and previous_ref is not None and label is not None
            conn.execute(
                "INSERT INTO evidence_condition_versions "
                "(project_id, scope_id, generation, scope_label, event_seq) VALUES (?, ?, ?, ?, ?)",
                (project_id, condition_ref.scope_id, condition_ref.generation, label, event_seq),
            )
            result = AdvanceConditionResult(
                command="advance",
                project_id=project_id,
                event_seq=event_seq,
                previous_ref=previous_ref,
                condition_ref=condition_ref,
            )
        else:
            assert isinstance(command, RetractConditionCommand)
            assert previous_ref is not None and fact_id is not None
            conn.execute(
                "INSERT INTO fact_condition_assertions "
                "(project_id, fact_id, event_seq, scope_id, generation) VALUES (?, ?, ?, NULL, NULL)",
                (project_id, fact_id, event_seq),
            )
            result = RetractConditionResult(
                command="retract",
                project_id=project_id,
                event_seq=event_seq,
                fact_id=fact_id,
                previous_ref=previous_ref,
                assertion_event_seq=event_seq,
            )

        event = conn.execute(
            "SELECT created_at FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, event_seq),
        ).fetchone()
        if event is None:
            raise RuntimeError("evidence event was not recorded")
        metadata = {
            "knowledge_revision": revisions["knowledge_revision"],
            "planning_revision": revisions["planning_revision"],
            "event_seq": event_seq,
        }
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=None,
            status_code=200,
            response_body=result.model_dump(mode="json"),
            response_meta=metadata,
            created_at=event["created_at"],
        )
        return result, metadata, False
