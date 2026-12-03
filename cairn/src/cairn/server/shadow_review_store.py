"""Private scratch SQLite storage for a committed *offline* selected-v5 review.

The key is (project_id, project_created_at, execution_id, basis_event_seq).
The review row contains request_json (canonical bytes) and untrusted_reply_utf8
(the exact validated reply bytes); the independent receipt holds request_sha256.
The request object binds basis (SnapshotRef), resources (ReviewResourcePin),
context_sha256, disposition, review, checks, terminal_limitation (or null), and
untrusted_reply_sha256. Each check association has goal_id, source_fact_ids, and
check (including card_ref), in proposal order. There is no Apply event identity.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from hashlib import sha256
import sqlite3

from cairn.server.commands import canonical_json_bytes, strict_json_loads

# Bound the entire raw answer independently of the parser's tighter cognition limit.
MAX_SHADOW_REPLY_UTF8_BYTES = 1024 * 1024
_MAX_REQUEST_BYTES = 32 * 1024
ShadowReviewKey = tuple[str, str, str, int]


class ShadowReviewHistoryError(RuntimeError):
    """A committed offline review or its receipt is missing, inconsistent, or corrupt."""


@dataclass(frozen=True, slots=True)
class ShadowReviewRecord:
    key: ShadowReviewKey
    request_sha256: str
    request_json: bytes = field(repr=False)
    untrusted_reply_utf8: bytes = field(repr=False)


_RECEIPTS = "offline_shadow_review_receipts"
_RECORDS = "offline_shadow_review_records"
_KEY = "project_id, project_created_at, execution_id, basis_event_seq"
_KEY_MATCH = "project_id = ? AND project_created_at = ? AND execution_id = ? AND basis_event_seq = ?"
_KEY_COLUMNS = """
    project_id TEXT NOT NULL CHECK (length(CAST(project_id AS BLOB)) BETWEEN 1 AND 256
        AND typeof(project_id) = 'text' AND instr(project_id, char(0)) = 0),
    project_created_at TEXT NOT NULL CHECK (length(CAST(project_created_at AS BLOB)) = 20
        AND typeof(project_created_at) = 'text'),
    execution_id TEXT NOT NULL CHECK (length(CAST(execution_id AS BLOB)) = 36
        AND typeof(execution_id) = 'text'),
    basis_event_seq INTEGER NOT NULL CHECK (typeof(basis_event_seq) = 'integer'
        AND basis_event_seq BETWEEN 0 AND 9007199254740991)
"""


def _require_transaction(conn: sqlite3.Connection) -> None:
    if not conn.in_transaction:
        raise RuntimeError("offline shadow review store requires a caller-owned transaction")


@contextmanager
def _review_savepoint(conn: sqlite3.Connection) -> Iterator[None]:
    conn.execute("SAVEPOINT offline_shadow_review")
    try:
        yield
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK TO offline_shadow_review")
            conn.execute("RELEASE offline_shadow_review")
        raise
    else:
        conn.execute("RELEASE offline_shadow_review")


def initialize_shadow_review_store(conn: sqlite3.Connection) -> None:
    """Install once on a private offline copy, under the caller's BEGIN IMMEDIATE."""
    _require_transaction(conn)
    with _review_savepoint(conn):
        conn.execute(f"""CREATE TABLE {_RECEIPTS} (
            {_KEY_COLUMNS},
            request_sha256 TEXT NOT NULL CHECK (typeof(request_sha256) = 'text'
                AND length(request_sha256) = 64 AND length(CAST(request_sha256 AS BLOB)) = 64
                AND request_sha256 NOT GLOB '*[^0-9a-f]*'),
            PRIMARY KEY ({_KEY})
        ) WITHOUT ROWID""")
        conn.execute(f"""CREATE TABLE {_RECORDS} (
            {_KEY_COLUMNS},
            request_json BLOB NOT NULL CHECK (typeof(request_json) = 'blob'
                AND length(request_json) BETWEEN 2 AND {_MAX_REQUEST_BYTES}),
            untrusted_reply_utf8 BLOB NOT NULL CHECK (typeof(untrusted_reply_utf8) = 'blob'
                AND length(untrusted_reply_utf8) BETWEEN 2 AND {MAX_SHADOW_REPLY_UTF8_BYTES}),
            PRIMARY KEY ({_KEY}),
            FOREIGN KEY ({_KEY}) REFERENCES {_RECEIPTS} ({_KEY})
        ) WITHOUT ROWID""")
        for table in (_RECEIPTS, _RECORDS):
            # Block replacement even when SQLite recursive triggers are off.
            new_key_match = " AND ".join(f"{name} = NEW.{name}" for name in _KEY.split(", "))
            conn.execute(f"""CREATE TRIGGER {table}_insert_guard BEFORE INSERT ON {table}
                WHEN EXISTS (SELECT 1 FROM {table} WHERE {new_key_match})
                BEGIN SELECT RAISE(ABORT, 'shadow reviews are immutable'); END""")
            for operation in ("update", "delete"):
                conn.execute(f"""CREATE TRIGGER {table}_{operation}_guard BEFORE {operation} ON {table}
                    BEGIN SELECT RAISE(ABORT, 'shadow reviews are immutable'); END""")


def _bounded_blob(column: str, maximum: int) -> str:
    return f"CASE WHEN typeof({column}) = 'blob' AND length({column}) BETWEEN 2 AND {maximum} THEN {column} END"


def _find_shadow_review_record(conn: sqlite3.Connection, key: ShadowReviewKey) -> ShadowReviewRecord | None:
    _require_transaction(conn)
    receipt = conn.execute(
        "SELECT CASE WHEN typeof(request_sha256) = 'text' AND length(CAST(request_sha256 AS BLOB)) = 64 "
        f"THEN CAST(request_sha256 AS BLOB) END FROM {_RECEIPTS} WHERE {_KEY_MATCH}", key,
    ).fetchone()
    row = conn.execute(
        f"SELECT {_bounded_blob('request_json', _MAX_REQUEST_BYTES)}, "
        f"{_bounded_blob('untrusted_reply_utf8', MAX_SHADOW_REPLY_UTF8_BYTES)} FROM {_RECORDS} WHERE {_KEY_MATCH}", key,
    ).fetchone()
    if receipt is None and row is None:
        return None
    if receipt is None or row is None:
        raise ShadowReviewHistoryError("incomplete committed shadow review")
    request_json, reply = row
    if request_json is None or reply is None:
        raise ShadowReviewHistoryError("invalid committed shadow review storage")
    request_sha256 = sha256(request_json).hexdigest()
    if receipt[0] != request_sha256.encode("ascii"):
        raise ShadowReviewHistoryError("shadow review request commitment mismatch")
    try:
        body = strict_json_loads(request_json.decode("utf-8"))
        basis = body["basis"]
        stored_key = (basis["project_id"], basis["project_created_at"], basis["execution_id"], basis["event_seq"])
        reply.decode("utf-8")
        if (type(stored_key[-1]) is int and stored_key == key and canonical_json_bytes(body) == request_json
            and body["untrusted_reply_sha256"] == sha256(reply).hexdigest()):
            return ShadowReviewRecord(key, request_sha256, request_json, reply)
    except (ValueError, TypeError, KeyError, RecursionError):
        pass
    raise ShadowReviewHistoryError("invalid committed shadow review binding")


def read_shadow_review_record(
    conn: sqlite3.Connection, key: ShadowReviewKey, *, expected_request_sha256: str | None = None,
) -> ShadowReviewRecord:
    """Read known committed history in a caller-owned transaction; absence is never fresh work."""
    record = _find_shadow_review_record(conn, key)
    if record is None or (expected_request_sha256 is not None and record.request_sha256 != expected_request_sha256):
        raise ShadowReviewHistoryError("missing or mismatched committed shadow review")
    return record


def _write_shadow_review_record(
    conn: sqlite3.Connection, key: ShadowReviewKey, request_json: bytes, untrusted_reply_utf8: bytes,
) -> ShadowReviewRecord:
    """Persist one already validated review and its commitment; never commit for the caller."""
    _require_transaction(conn)
    proposed = ShadowReviewRecord(key, sha256(request_json).hexdigest(), request_json, untrusted_reply_utf8)
    with _review_savepoint(conn):
        receipt = conn.execute(
            f"INSERT INTO {_RECEIPTS} ({_KEY}, request_sha256) VALUES (?, ?, ?, ?, ?)",
            (*key, proposed.request_sha256),
        )
        row = conn.execute(
            f"INSERT INTO {_RECORDS} ({_KEY}, request_json, untrusted_reply_utf8) VALUES (?, ?, ?, ?, ?, ?)",
            (*key, request_json, untrusted_reply_utf8),
        )
        if receipt.rowcount != 1 or row.rowcount != 1 or _find_shadow_review_record(conn, key) != proposed:
            raise ShadowReviewHistoryError("shadow review write did not retain the committed record")
    return proposed
