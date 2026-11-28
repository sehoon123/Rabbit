from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import sqlite3
from typing import Any

import rfc8785


class IdempotencyConflict(ValueError):
    pass


def _reject_duplicate_json_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, member in pairs:
        if key in value:
            raise ValueError("duplicate JSON member")
        value[key] = member
    return value


def strict_json_loads(value: str | bytes) -> Any:
    return json.loads(value, object_pairs_hook=_reject_duplicate_json_members)


def canonical_json_bytes(value: Any) -> bytes:
    return rfc8785.dumps(value)


def canonical_request_hash(
    *,
    method: str,
    path: str,
    body: Any,
    identity: dict[str, Any] | None,
    expected_planning_revision: int | None,
    expected_project_epoch: int | None = None,
) -> str:
    envelope = {
        "method": method.upper(),
        "path": path,
        "body": body,
        "identity": identity,
        "expected_planning_revision": expected_planning_revision,
    }
    if expected_project_epoch is not None:
        envelope["expected_project_epoch"] = expected_project_epoch
    return hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()


@dataclass(frozen=True, slots=True)
class StoredReceipt:
    scope_key: str
    project_id: str | None
    actor_id: str
    submission_key: str
    request_hash: str
    method: str
    path: str
    execution_id: str | None
    status_code: int
    response_body: Any
    response_meta: dict[str, Any]
    created_at: str


def load_receipt(
    conn: sqlite3.Connection,
    *,
    scope_key: str,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    strict_stored_json: bool = False,
) -> StoredReceipt | None:
    if strict_stored_json:
        row = conn.execute(
            "SELECT scope_key, project_id, actor_id, submission_key, request_hash, method, "
            "path, execution_id, status_code, created_at, "
            "typeof(response_body_json) AS response_body_type, "
            "CAST(response_body_json AS BLOB) AS response_body_bytes, "
            "typeof(response_meta_json) AS response_meta_type, "
            "CAST(response_meta_json AS BLOB) AS response_meta_bytes "
            "FROM receipts WHERE scope_key = ? AND actor_id = ? AND submission_key = ?",
            (scope_key, actor_id, submission_key),
        ).fetchone()
    else:
        row = conn.execute(
            "SELECT * FROM receipts "
            "WHERE scope_key = ? AND actor_id = ? AND submission_key = ?",
            (scope_key, actor_id, submission_key),
        ).fetchone()
    if row is None:
        return None
    if row["request_hash"] != request_hash:
        raise IdempotencyConflict("submission key was already used for a different request")
    if strict_stored_json:
        if row["response_body_type"] != "text" or row["response_meta_type"] != "text":
            raise ValueError("receipt JSON must use SQLite TEXT storage")
        response_body_json = row["response_body_bytes"].decode("utf-8")
        response_meta_json = row["response_meta_bytes"].decode("utf-8")
        loads = strict_json_loads
    else:
        response_body_json = row["response_body_json"]
        response_meta_json = row["response_meta_json"]
        loads = json.loads
    return StoredReceipt(
        scope_key=row["scope_key"],
        project_id=row["project_id"],
        actor_id=row["actor_id"],
        submission_key=row["submission_key"],
        request_hash=row["request_hash"],
        method=row["method"],
        path=row["path"],
        execution_id=row["execution_id"],
        status_code=row["status_code"],
        response_body=loads(response_body_json),
        response_meta=loads(response_meta_json),
        created_at=row["created_at"],
    )


def record_receipt(
    conn: sqlite3.Connection,
    *,
    scope_key: str,
    project_id: str | None,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    method: str,
    path: str,
    execution_id: str | None,
    status_code: int,
    response_body: Any,
    response_meta: dict[str, Any],
    created_at: str,
) -> StoredReceipt:
    conn.execute(
        "INSERT INTO receipts "
        "(scope_key, project_id, actor_id, submission_key, request_hash, method, path, "
        "execution_id, status_code, response_body_json, response_meta_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            scope_key,
            project_id,
            actor_id,
            submission_key,
            request_hash,
            method.upper(),
            path,
            execution_id,
            status_code,
            json.dumps(response_body, ensure_ascii=False, separators=(",", ":")),
            json.dumps(response_meta, ensure_ascii=False, separators=(",", ":")),
            created_at,
        ),
    )
    receipt = load_receipt(
        conn,
        scope_key=scope_key,
        actor_id=actor_id,
        submission_key=submission_key,
        request_hash=request_hash,
    )
    assert receipt is not None
    return receipt
