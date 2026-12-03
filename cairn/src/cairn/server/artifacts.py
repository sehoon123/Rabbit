from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import sqlite3
from typing import Any
import uuid

from fastapi import HTTPException
from pydantic import ValidationError
import rfc8785

from cairn.server.commands import (
    IdempotencyConflict,
    StoredReceipt,
    canonical_request_hash,
    load_receipt,
    record_receipt,
)
from cairn.server.db import get_conn
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.executions import require_active_execute
from cairn.server.models import ArtifactMetadata, ArtifactProvenance, RegisterArtifactRequest
from cairn.server.project_review_admission import review_write_transaction
from cairn.server.services import utcnow

_TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_MAX_EVENT_PAYLOAD_BYTES = 16 * 1024
_ARTIFACT_ID_ATTEMPTS = 4


@dataclass(frozen=True, slots=True)
class ArtifactCommandResult:
    artifact: ArtifactMetadata
    metadata: dict[str, int | str]
    replayed: bool


@dataclass(frozen=True, slots=True)
class ArtifactContent:
    metadata: ArtifactMetadata
    content: bytes


def _strict_equal(actual: Any, expected: Any) -> bool:
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return set(actual) == set(expected) and all(
            _strict_equal(actual[key], value) for key, value in expected.items()
        )
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(
            _strict_equal(left, right) for left, right in zip(actual, expected, strict=True)
        )
    return actual == expected


def _canonical_timestamp(value: Any) -> datetime:
    if type(value) is not str:
        raise ValueError("timestamp is not a string")
    parsed = datetime.strptime(value, _TIMESTAMP_FORMAT)
    if parsed.strftime(_TIMESTAMP_FORMAT) != value:
        raise ValueError("timestamp is not canonical")
    return parsed


def _artifact_from_row(row: sqlite3.Row) -> ArtifactMetadata:
    try:
        provenance_value = json.loads(row["provenance_json"]) if row["provenance_json"] is not None else None
        provenance = (
            ArtifactProvenance.model_validate(provenance_value, strict=True)
            if provenance_value is not None
            else None
        )
        artifact = ArtifactMetadata.model_validate(
            {
                "artifact_id": row["artifact_id"],
                "project_id": row["project_id"],
                "execution_id": row["execution_id"],
                "kind": row["kind"],
                "media_type": row["media_type"],
                "byte_length": row["byte_length"],
                "sha256": row["sha256"],
                "redaction": row["redaction"],
                "provenance": provenance.model_dump(mode="json") if provenance is not None else None,
                "created_at": row["created_at"],
            },
            strict=True,
        )
    except (json.JSONDecodeError, TypeError, ValueError, ValidationError) as exc:
        raise HTTPException(409, "Artifact row is invalid") from exc
    content = row["content"]
    if type(content) is not bytes:
        raise HTTPException(409, "Artifact row is invalid")
    if len(content) != artifact.byte_length or hashlib.sha256(content).hexdigest() != artifact.sha256:
        raise HTTPException(409, "Artifact row is invalid")
    return artifact


def _owned_execution(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
    actor_id: str,
) -> sqlite3.Row:
    row = conn.execute(
        "SELECT * FROM executions WHERE execution_id = ? AND project_id = ? "
        "AND kind = 'execute' AND owner_actor = ? AND project_epoch = ? AND generation = ?",
        (execution_id, project_id, actor_id, project_epoch, generation),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Execute identity is not current")
    return row


def _request_hash(
    *,
    path: str,
    body: RegisterArtifactRequest,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> str:
    try:
        return canonical_request_hash(
            method="POST",
            path=path,
            body=body.model_dump(mode="json"),
            identity={
                "execution_id": execution_id,
                "project_epoch": project_epoch,
                "generation": generation,
            },
            expected_planning_revision=None,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc


def _scope(execution_id: str) -> str:
    return f"execution:{execution_id}"


def _require_replay_authority(execution: sqlite3.Row) -> None:
    if execution["revoked_at"] is not None:
        raise HTTPException(409, "Execute identity is not current")
    if execution["status"] == "succeeded":
        try:
            _canonical_timestamp(execution["finished_at"])
        except (TypeError, ValueError) as exc:
            raise HTTPException(409, "Execute identity is not current") from exc
        return
    if execution["status"] not in {"claimed", "running"}:
        raise HTTPException(409, "Execute identity is not current")
    try:
        lease_expires_at = _canonical_timestamp(execution["lease_expires_at"])
        now = _canonical_timestamp(utcnow())
    except (TypeError, ValueError) as exc:
        raise HTTPException(409, "Execute identity is not current") from exc
    if lease_expires_at <= now:
        raise HTTPException(409, "Execute identity is not current")


def _require_safe_artifact_revisions(execution: sqlite3.Row) -> None:
    maximum = 2**53 - 1
    values = tuple(execution[name] for name in (
        "knowledge_revision", "planning_revision", "event_seq",
    ))
    if (
        any(type(value) is not int or not 0 <= value <= maximum for value in values)
        or execution["event_seq"] >= maximum
    ):
        raise HTTPException(409, "Project revisions cannot advance safely")


def _invalid_receipt() -> HTTPException:
    return HTTPException(409, "Artifact registration receipt is invalid")


def _load_receipt(
    conn: sqlite3.Connection,
    *,
    execution_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
) -> StoredReceipt | None:
    try:
        return load_receipt(
            conn,
            scope_key=_scope(execution_id),
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
        )
    except IdempotencyConflict as exc:
        raise HTTPException(
            409, {"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}
        ) from exc
    except (json.JSONDecodeError, TypeError, ValueError) as exc:
        raise _invalid_receipt() from exc


def _event_payload(
    *,
    artifact: ArtifactMetadata,
    event_seq: int,
    knowledge_revision: int,
    planning_revision: int,
    lease_expires_at: str,
    request_hash: str,
    submission_key: str,
) -> dict[str, Any]:
    return {
        "artifact_id": artifact.artifact_id,
        "byte_length": artifact.byte_length,
        "event_seq": event_seq,
        "execution_id": artifact.execution_id,
        "kind": artifact.kind,
        "knowledge_revision": knowledge_revision,
        "lease_expires_at": lease_expires_at,
        "planning_revision": planning_revision,
        "redaction": artifact.redaction,
        "request_hash": request_hash,
        "sha256": artifact.sha256,
        "submission_key_sha256": hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
    }


def _validate_replay(
    conn: sqlite3.Connection,
    *,
    receipt: StoredReceipt,
    execution: sqlite3.Row,
    submitted: RegisterArtifactRequest,
    submitted_content: bytes,
    project_id: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> ArtifactCommandResult:
    invalid = _invalid_receipt()
    execution_id = execution["execution_id"]
    if (
        receipt.scope_key != _scope(execution_id)
        or receipt.project_id != project_id
        or receipt.actor_id != actor_id
        or receipt.submission_key != submission_key
        or receipt.request_hash != request_hash
        or receipt.method != "POST"
        or receipt.path != path
        or receipt.execution_id != execution_id
        or type(receipt.status_code) is not int
        or receipt.status_code != 201
        or type(receipt.response_meta) is not dict
    ):
        raise invalid
    try:
        artifact = ArtifactMetadata.model_validate(receipt.response_body, strict=True)
        response_body = artifact.model_dump(mode="json")
        created_at = _canonical_timestamp(receipt.created_at)
    except (ValidationError, TypeError, ValueError) as exc:
        raise invalid from exc
    if not _strict_equal(receipt.response_body, response_body):
        raise invalid
    row = conn.execute(
        "SELECT * FROM artifacts WHERE artifact_id = ? AND project_id = ?",
        (artifact.artifact_id, project_id),
    ).fetchone()
    if row is None:
        raise invalid
    try:
        persisted = _artifact_from_row(row)
    except HTTPException as exc:
        raise invalid from exc
    submitted_provenance = (
        submitted.provenance.model_dump(mode="json") if submitted.provenance is not None else None
    )
    if (
        not _strict_equal(response_body, persisted.model_dump(mode="json"))
        or persisted.execution_id != execution_id
        or persisted.kind != submitted.kind
        or persisted.media_type != submitted.media_type
        or persisted.byte_length != len(submitted_content)
        or persisted.sha256 != hashlib.sha256(submitted_content).hexdigest()
        or persisted.redaction != submitted.redaction
        or not _strict_equal(
            persisted.provenance.model_dump(mode="json") if persisted.provenance is not None else None,
            submitted_provenance,
        )
        or persisted.created_at != receipt.created_at
    ):
        raise invalid
    metadata = receipt.response_meta
    expected_keys = {
        "execution_id", "project_epoch", "generation", "lease_expires_at",
        "knowledge_revision", "planning_revision", "event_seq", "artifact_id",
    }
    if (
        set(metadata) != expected_keys
        or any(type(metadata.get(key)) is not int for key in (
            "project_epoch", "generation", "knowledge_revision", "planning_revision", "event_seq",
        ))
        or not 0 <= metadata["project_epoch"] <= 2**53 - 1
        or not 1 <= metadata["generation"] <= 2**53 - 1
        or not 0 <= metadata["knowledge_revision"] <= 2**53 - 1
        or not 0 <= metadata["planning_revision"] <= 2**53 - 1
        or not 1 <= metadata["event_seq"] <= 2**53 - 1
    ):
        raise invalid
    event = conn.execute(
        "SELECT * FROM events WHERE project_id = ? AND event_seq = ?",
        (project_id, metadata["event_seq"]),
    ).fetchone()
    if event is None:
        raise invalid
    try:
        lease_expires_at = _canonical_timestamp(metadata.get("lease_expires_at"))
        payload = json.loads(event["payload_json"])
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise invalid from exc
    expected_metadata = {
        "execution_id": execution_id,
        "project_epoch": int(execution["project_epoch"]),
        "generation": int(execution["generation"]),
        "lease_expires_at": metadata["lease_expires_at"],
        "knowledge_revision": metadata["knowledge_revision"],
        "planning_revision": metadata["planning_revision"],
        "event_seq": event["event_seq"],
        "artifact_id": artifact.artifact_id,
    }
    expected_payload = _event_payload(
        artifact=artifact,
        event_seq=event["event_seq"],
        knowledge_revision=metadata["knowledge_revision"],
        planning_revision=metadata["planning_revision"],
        lease_expires_at=metadata["lease_expires_at"],
        request_hash=request_hash,
        submission_key=submission_key,
    )
    if (
        event["type"] != "artifact.registered"
        or event["execution_id"] != execution_id
        or event["actor_id"] != actor_id
        or event["created_at"] != receipt.created_at
        or lease_expires_at <= created_at
        or not _strict_equal(payload, expected_payload)
        or not _strict_equal(metadata, expected_metadata)
    ):
        raise invalid
    return ArtifactCommandResult(artifact, expected_metadata, True)


def _new_artifact_id(conn: sqlite3.Connection) -> str:
    for _attempt in range(_ARTIFACT_ID_ATTEMPTS):
        artifact_id = f"art_{uuid.uuid4().hex}"
        exists = conn.execute(
            "SELECT 1 FROM artifacts WHERE artifact_id = ?", (artifact_id,)
        ).fetchone()
        if exists is None:
            return artifact_id
    raise HTTPException(409, "Unable to allocate Artifact ID")


def register_artifact(
    *,
    project_id: str,
    body: RegisterArtifactRequest,
    actor_id: str,
    submission_key: str,
    execution_id: str,
    project_epoch: int,
    generation: int,
) -> ArtifactCommandResult:
    path = f"/projects/{project_id}/artifacts"
    if body.provenance is not None:
        raise HTTPException(422, "Artifact provenance authority is not available")
    if body.media_type == EXECUTION_TRACE_MEDIA_TYPE:
        raise HTTPException(422, "Execution trace media type is reserved for diagnostic upload")
    request_hash = _request_hash(
        path=path,
        body=body,
        execution_id=execution_id,
        project_epoch=project_epoch,
        generation=generation,
    )
    content = body.decoded_content()
    with review_write_transaction(project_id) as (conn, review):
        execution = _owned_execution(
            conn,
            project_id=project_id,
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            actor_id=actor_id,
        )
        receipt = _load_receipt(
            conn,
            execution_id=execution_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
        )
        if receipt is not None:
            _require_replay_authority(execution)
            return _validate_replay(
                conn,
                receipt=receipt,
                execution=execution,
                submitted=body,
                submitted_content=content,
                project_id=project_id,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )

        now = utcnow()
        current = require_active_execute(
            conn,
            project_id=project_id,
            step_id=execution["step_id"],
            execution_id=execution_id,
            project_epoch=project_epoch,
            generation=generation,
            owner_actor=actor_id,
            now=now,
        )
        _require_safe_artifact_revisions(current)
        review.prepare_fresh_work()
        artifact_id = _new_artifact_id(conn)
        digest = hashlib.sha256(content).hexdigest()
        conn.execute(
            "INSERT INTO artifacts "
            "(artifact_id, project_id, execution_id, kind, media_type, byte_length, sha256, "
            "content, redaction, provenance_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                artifact_id, project_id, execution_id, body.kind, body.media_type,
                len(content), digest, content, body.redaction, None, now,
            ),
        )
        updated = conn.execute(
            "UPDATE projects SET event_seq = event_seq + 1 WHERE id = ? "
            "AND protocol_mode = 'strict_v1' AND status = 'active' AND project_epoch = ?",
            (project_id, project_epoch),
        )
        if updated.rowcount != 1:
            raise HTTPException(409, "Execute identity is not current")
        revisions = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        row = conn.execute(
            "SELECT * FROM artifacts WHERE artifact_id = ?", (artifact_id,)
        ).fetchone()
        artifact = _artifact_from_row(row)
        payload = _event_payload(
            artifact=artifact,
            event_seq=int(revisions["event_seq"]),
            knowledge_revision=int(revisions["knowledge_revision"]),
            planning_revision=int(revisions["planning_revision"]),
            lease_expires_at=current["lease_expires_at"],
            request_hash=request_hash,
            submission_key=submission_key,
        )
        payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        if len(payload_json.encode("utf-8")) > _MAX_EVENT_PAYLOAD_BYTES:
            raise HTTPException(413, "Artifact event payload exceeds 16 KiB")
        conn.execute(
            "INSERT INTO events "
            "(project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES (?, ?, 'artifact.registered', ?, ?, ?, ?)",
            (project_id, revisions["event_seq"], execution_id, actor_id, now, payload_json),
        )
        metadata: dict[str, int | str] = {
            "execution_id": execution_id,
            "project_epoch": project_epoch,
            "generation": generation,
            "lease_expires_at": current["lease_expires_at"],
            "knowledge_revision": int(revisions["knowledge_revision"]),
            "planning_revision": int(revisions["planning_revision"]),
            "event_seq": int(revisions["event_seq"]),
            "artifact_id": artifact_id,
        }
        record_receipt(
            conn,
            scope_key=_scope(execution_id),
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=execution_id,
            status_code=201,
            response_body=artifact.model_dump(mode="json"),
            response_meta=metadata,
            created_at=now,
        )
        return ArtifactCommandResult(artifact, metadata, False)


def get_artifact_metadata(project_id: str, artifact_id: str) -> ArtifactMetadata:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM artifacts WHERE project_id = ? AND artifact_id = ?",
            (project_id, artifact_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Artifact not found")
        return _artifact_from_row(row)


def get_artifact_content(project_id: str, artifact_id: str) -> ArtifactContent:
    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM artifacts WHERE project_id = ? AND artifact_id = ?",
            (project_id, artifact_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Artifact not found")
        metadata = _artifact_from_row(row)
        return ArtifactContent(metadata=metadata, content=row["content"])
