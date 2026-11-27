from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
import rfc8785

from cairn.server import db
from cairn.server.commands import (
    IdempotencyConflict,
    canonical_json_bytes,
    canonical_request_hash,
    load_receipt,
    record_receipt,
)


def _hash(body: dict, *, path: str = "/projects/proj_001/hints") -> str:
    return canonical_request_hash(
        method="POST",
        path=path,
        body=body,
        identity=None,
        expected_planning_revision=None,
    )


@pytest.fixture
def receipt_db(tmp_path, monkeypatch):
    path = tmp_path / "receipts.db"
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(path)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, created_at, protocol_mode) "
            "VALUES ('proj_001', 'receipt fixture', 'active', '2026-01-01T00:00:00Z', 'strict_v1')"
        )
    return path


def test_rfc8785_fixture_matches_shared_utf8_and_digest() -> None:
    fixture = json.loads(
        (Path(__file__).parents[1] / "fixtures" / "canonical_hash_cases.json").read_text()
    )
    case = fixture["cases"][0]

    encoded = canonical_json_bytes(case["input"])

    assert encoded.decode() == case["expected_utf8"]
    assert hashlib.sha256(encoded).hexdigest() == case["expected_sha256"]
    assert canonical_request_hash(**case["input"]) == case["expected_sha256"]


def test_status_hash_includes_expected_project_epoch_without_changing_existing_envelope() -> None:
    inputs = {
        "method": "PUT",
        "path": "/projects/proj_001/status",
        "body": {"status": "stopped"},
        "identity": None,
        "expected_planning_revision": None,
    }

    epoch_zero = canonical_request_hash(**inputs, expected_project_epoch=0)
    epoch_one = canonical_request_hash(**inputs, expected_project_epoch=1)

    assert epoch_zero != epoch_one
    assert canonical_request_hash(**inputs) == hashlib.sha256(
        canonical_json_bytes(inputs)
    ).hexdigest()


def test_rfc8785_rejects_non_interoperable_integer() -> None:
    with pytest.raises(rfc8785.IntegerDomainError):
        canonical_json_bytes({"value": 2**53})


def test_same_scope_actor_key_and_hash_loads_original_receipt(receipt_db) -> None:
    request_hash = _hash({"content": "관측", "creator": "human"})
    with db.get_conn() as conn:
        stored = record_receipt(
            conn,
            scope_key="project:proj_001",
            project_id="proj_001",
            actor_id="user:u001",
            submission_key="submit-001",
            request_hash=request_hash,
            method="post",
            path="/projects/proj_001/hints",
            execution_id=None,
            status_code=201,
            response_body={"id": "h001", "content": "관측"},
            response_meta={"knowledge_revision": 1, "planning_revision": 0, "event_seq": 1},
            created_at="2026-01-01T00:00:01Z",
        )
        replay = load_receipt(
            conn,
            scope_key="project:proj_001",
            actor_id="user:u001",
            submission_key="submit-001",
            request_hash=request_hash,
        )

    assert replay == stored
    assert replay is not None
    assert replay.method == "POST"
    assert replay.response_body == {"id": "h001", "content": "관측"}
    assert replay.response_meta == {
        "knowledge_revision": 1,
        "planning_revision": 0,
        "event_seq": 1,
    }


def test_same_scope_actor_and_key_with_different_request_conflicts(receipt_db) -> None:
    original_hash = _hash({"content": "first", "creator": "human"})
    with db.get_conn() as conn:
        record_receipt(
            conn,
            scope_key="project:proj_001",
            project_id="proj_001",
            actor_id="user:u001",
            submission_key="submit-001",
            request_hash=original_hash,
            method="POST",
            path="/projects/proj_001/hints",
            execution_id=None,
            status_code=201,
            response_body={"id": "h001"},
            response_meta={},
            created_at="2026-01-01T00:00:01Z",
        )
        with pytest.raises(IdempotencyConflict, match="different request"):
            load_receipt(
                conn,
                scope_key="project:proj_001",
                actor_id="user:u001",
                submission_key="submit-001",
                request_hash=_hash({"content": "second", "creator": "human"}),
            )


def test_receipt_key_isolated_by_actor_and_scope(receipt_db) -> None:
    request_hash = _hash({"content": "first", "creator": "human"})
    with db.get_conn() as conn:
        record_receipt(
            conn,
            scope_key="project:proj_001",
            project_id="proj_001",
            actor_id="user:u001",
            submission_key="shared-key",
            request_hash=request_hash,
            method="POST",
            path="/projects/proj_001/hints",
            execution_id=None,
            status_code=201,
            response_body={"id": "h001"},
            response_meta={},
            created_at="2026-01-01T00:00:01Z",
        )
        assert load_receipt(
            conn,
            scope_key="project:proj_001",
            actor_id="user:u002",
            submission_key="shared-key",
            request_hash=request_hash,
        ) is None
        assert load_receipt(
            conn,
            scope_key="project:other",
            actor_id="user:u001",
            submission_key="shared-key",
            request_hash=request_hash,
        ) is None


def test_receipt_rolls_back_with_its_command_transaction(receipt_db) -> None:
    request_hash = _hash({"content": "rollback", "creator": "human"})
    with pytest.raises(RuntimeError, match="injected failure"):
        with db.get_conn() as conn:
            record_receipt(
                conn,
                scope_key="project:proj_001",
                project_id="proj_001",
                actor_id="user:u001",
                submission_key="rollback-key",
                request_hash=request_hash,
                method="POST",
                path="/projects/proj_001/hints",
                execution_id=None,
                status_code=201,
                response_body={"id": "h001"},
                response_meta={},
                created_at="2026-01-01T00:00:01Z",
            )
            raise RuntimeError("injected failure")

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE submission_key = 'rollback-key'"
        ).fetchone()[0] == 0
