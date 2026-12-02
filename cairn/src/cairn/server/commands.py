from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import sqlite3
from typing import Any

import rfc8785


class IdempotencyConflict(ValueError):
    pass


class ReceiptJsonTooLarge(ValueError):
    pass


class ReceiptStorageError(RuntimeError):
    """A receipt write did not leave the row that the command inserted."""


@dataclass(frozen=True, slots=True)
class ReceiptJsonCodec:
    maximum_bytes: int

    def dumps(self, value: Any) -> str:
        serialized = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
        self.validate_size(serialized)
        return serialized

    def loads(self, serialized: str) -> Any:
        self.validate_size(serialized)
        return strict_json_loads(serialized)

    def validate_size(self, serialized: str) -> None:
        self.validate_byte_length(len(serialized.encode("utf-8")))

    def validate_byte_length(self, byte_length: int) -> None:
        if byte_length > self.maximum_bytes:
            raise ReceiptJsonTooLarge(
                f"serialized receipt JSON exceeds {self.maximum_bytes} bytes"
            )


# The largest authority receipt is an apply response containing the complete
# 8 MiB frozen Project projection plus contributions from the 1 MiB canonical
# request. The remaining 64 KiB covers fixed response and metadata fields.
MAX_AUTHORITY_RECEIPT_JSON_BYTES = 9_502_720
AUTHORITY_RECEIPT_JSON_CODEC = ReceiptJsonCodec(
    MAX_AUTHORITY_RECEIPT_JSON_BYTES,
)
APPLY_RECEIPT_JSON_CODEC = AUTHORITY_RECEIPT_JSON_CODEC
_RECEIPT_JSON_COLUMNS = ("response_body_json", "response_meta_json")
_RECEIPT_TEXT_BOUNDS = {
    "scope_key": 512,
    "project_id": 256,
    "actor_id": 256,
    "submission_key": 512,
    "request_hash": 64,
    "method": 16,
    "path": 4096,
    "execution_id": 256,
    "created_at": 20,
}


def _bounded_receipt_column(name: str, maximum_bytes: int) -> str:
    return (
        f"typeof({name}) AS {name}_type, "
        f"length(CAST({name} AS BLOB)) AS {name}_byte_length, "
        f"CASE WHEN {name} IS NULL THEN NULL "
        f"WHEN length(CAST({name} AS BLOB)) <= {maximum_bytes} "
        f"THEN CAST({name} AS BLOB) ELSE 0 END AS {name}_bytes"
    )


def _receipt_text(
    row: sqlite3.Row,
    name: str,
    *,
    nullable: bool = False,
    json_codec: ReceiptJsonCodec | None = None,
) -> str | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type == "text" and json_codec is not None:
        byte_length = row[f"{name}_byte_length"]
        if type(byte_length) is not int:
            raise ValueError(f"receipt {name} has invalid byte length")
        json_codec.validate_byte_length(byte_length)
    if storage_type != "text" or type(value) is not bytes:
        raise ValueError(f"receipt {name} must use bounded SQLite TEXT storage")
    return value.decode("utf-8")


def _receipt_integer(row: sqlite3.Row, name: str) -> int:
    value = row[f"{name}_bytes"]
    if row[f"{name}_type"] != "integer" or type(value) is not bytes:
        raise ValueError(f"receipt {name} must use bounded SQLite INTEGER storage")
    decoded = value.decode("ascii")
    parsed = int(decoded)
    if str(parsed) != decoded:
        raise ValueError(f"receipt {name} has invalid integer storage")
    return parsed


def _reject_duplicate_json_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, member in pairs:
        if key in value:
            raise ValueError("duplicate JSON member")
        value[key] = member
    return value


def _reject_non_json_constant(value: str) -> None:
    raise ValueError(f"non-JSON constant: {value}")


def strict_json_loads(value: str | bytes) -> Any:
    return json.loads(
        value,
        object_pairs_hook=_reject_duplicate_json_members,
        parse_constant=_reject_non_json_constant,
    )


def canonical_json_bytes(value: Any) -> bytes:
    return rfc8785.dumps(value)


def receipt_authority_digest(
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
) -> str:
    """Digest every receipt field that participates in lifecycle authority."""
    return hashlib.sha256(canonical_json_bytes({
        "scope_key": scope_key,
        "project_id": project_id,
        "actor_id": actor_id,
        "submission_key": submission_key,
        "request_hash": request_hash,
        "method": method.upper(),
        "path": path,
        "execution_id": execution_id,
        "status_code": status_code,
        "response_body": response_body,
        "response_meta": response_meta,
        "created_at": created_at,
    })).hexdigest()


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


def execute_claim_request_hash(
    path: str, worker: str, *, expected_project_epoch: int | None = None,
) -> str:
    return canonical_request_hash(
        method="POST", path=path, body={"worker": worker}, identity=None,
        expected_planning_revision=None, expected_project_epoch=expected_project_epoch,
    )


def execute_claim_request_hash_matches(
    request_hash: str, *, path: str, worker: str, project_epoch: int,
) -> bool:
    # A committed claim was either unbound or fenced to the epoch it issued.
    return any(
        request_hash == execute_claim_request_hash(path, worker, expected_project_epoch=epoch)
        for epoch in (None, project_epoch)
    )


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
    json_codec: ReceiptJsonCodec | None = None,
) -> StoredReceipt | None:
    if strict_stored_json:
        projected = ", ".join(
            _bounded_receipt_column(name, maximum)
            for name, maximum in _RECEIPT_TEXT_BOUNDS.items()
        )
        if json_codec is None:
            projected += ", " + ", ".join(
                f"typeof({name}) AS {name}_type, "
                f"length(CAST({name} AS BLOB)) AS {name}_byte_length, "
                f"CAST({name} AS BLOB) AS {name}_bytes"
                for name in _RECEIPT_JSON_COLUMNS
            )
        else:
            projected += ", " + ", ".join(
                _bounded_receipt_column(name, json_codec.maximum_bytes)
                for name in _RECEIPT_JSON_COLUMNS
            )
        projected += ", " + _bounded_receipt_column("status_code", 3)
        identity_query = (
            "FROM receipts WHERE scope_key = ? AND actor_id = ? AND submission_key = ?"
        )
        text_identity = (scope_key, actor_id, submission_key)
        rows = conn.execute(
            f"SELECT {projected} {identity_query} LIMIT 2", text_identity
        ).fetchall()
        malformed_identity = False
        for blob_mask in range(1, 1 << len(text_identity)):
            typed_identity = tuple(
                value.encode("utf-8") if blob_mask & (1 << index) else value
                for index, value in enumerate(text_identity)
            )
            mixed_row = conn.execute(
                f"SELECT 1 {identity_query} LIMIT 1", typed_identity
            ).fetchone()
            malformed_identity = malformed_identity or mixed_row is not None
        if len(rows) > 1 or malformed_identity:
            raise ValueError("receipt identity has ambiguous or malformed storage")
        row = rows[0] if rows else None
    else:
        row = conn.execute(
            "SELECT * FROM receipts "
            "WHERE scope_key = ? AND actor_id = ? AND submission_key = ?",
            (scope_key, actor_id, submission_key),
        ).fetchone()
    if row is None:
        return None
    if strict_stored_json:
        stored = {
            name: _receipt_text(
                row, name, nullable=name in {"project_id", "execution_id"}
            )
            for name in _RECEIPT_TEXT_BOUNDS
        }
        status_code = _receipt_integer(row, "status_code")
        response_body_json = _receipt_text(
            row, "response_body_json", json_codec=json_codec
        )
        response_meta_json = _receipt_text(
            row, "response_meta_json", json_codec=json_codec
        )
        stored_request_hash = stored["request_hash"]
        if (
            type(stored_request_hash) is not str
            or len(stored_request_hash) != 64
            or any(character not in "0123456789abcdef" for character in stored_request_hash)
        ):
            raise ValueError("receipt request hash is not lowercase SHA-256")
        loads = json_codec.loads if json_codec is not None else strict_json_loads
    else:
        stored = {
            name: row[name]
            for name in (
                "scope_key", "project_id", "actor_id", "submission_key", "request_hash",
                "method", "path", "execution_id", "created_at",
            )
        }
        status_code = row["status_code"]
        response_body_json = row["response_body_json"]
        response_meta_json = row["response_meta_json"]
        loads = json.loads
    if stored["request_hash"] != request_hash:
        raise IdempotencyConflict("submission key was already used for a different request")
    return StoredReceipt(
        scope_key=stored["scope_key"],
        project_id=stored["project_id"],
        actor_id=stored["actor_id"],
        submission_key=stored["submission_key"],
        request_hash=stored["request_hash"],
        method=stored["method"],
        path=stored["path"],
        execution_id=stored["execution_id"],
        status_code=status_code,
        response_body=loads(response_body_json),
        response_meta=loads(response_meta_json),
        created_at=stored["created_at"],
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
    json_codec: ReceiptJsonCodec | None = None,
) -> StoredReceipt:
    dumps = (
        json_codec.dumps
        if json_codec is not None
        else lambda value: json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    )
    response_body_json = dumps(response_body)
    response_meta_json = dumps(response_meta)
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
            response_body_json,
            response_meta_json,
            created_at,
        ),
    )
    try:
        reread_codec = json_codec or ReceiptJsonCodec(max(
            len(response_body_json.encode("utf-8")),
            len(response_meta_json.encode("utf-8")),
        ))
        receipt = load_receipt(
            conn,
            scope_key=scope_key,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            strict_stored_json=True,
            json_codec=reread_codec,
        )
    except (
        IdempotencyConflict,
        ReceiptJsonTooLarge,
        RecursionError,
        sqlite3.Error,
        TypeError,
        UnicodeError,
        ValueError,
    ) as exc:
        raise ReceiptStorageError("just-written receipt has invalid bounded storage") from exc
    if receipt is None:
        raise ReceiptStorageError("just-written receipt is missing")
    return receipt
