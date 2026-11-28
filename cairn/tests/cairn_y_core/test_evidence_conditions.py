from __future__ import annotations

import asyncio
import inspect
import json
import sqlite3
import threading
from datetime import datetime, timedelta, timezone

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.server import db
from cairn.server import evidence as evidence_service
from cairn.server.app import app as production_app
from cairn.server.middleware.auth import require_auth
from cairn.server.routers import evidence as evidence_router
from cairn.server.routers.auth import SESSION_COOKIE_NAME


@pytest.fixture
def evidence_api(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "evidence.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    now = "2026-01-01T00:00:00Z"
    expires = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO users (id, username, username_lower, password_hash, created_at) "
            "VALUES ('u1', 'operator', 'operator', 'unused', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO sessions (token, user_id, created_at, expires_at) "
            "VALUES ('operator-session', 'u1', ?, ?)",
            (now, expires),
        )
        conn.executemany(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode, "
            "project_epoch, decide_generation, knowledge_revision, planning_revision, "
            "acknowledged_knowledge_revision, event_seq, acknowledged_decision_event_seq) "
            "VALUES (?, ?, 'active', 1, ?, 'strict_v1', 0, 0, 0, 0, 0, 0, 0)",
            [("p1", "one", now), ("p2", "two", now)],
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) VALUES (?, ?, ?, 'observation', ?)",
            [
                ("f1", "p1", "first", now),
                ("f2", "p1", "second", now),
                ("f1", "p2", "other project", now),
            ],
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g1', 'p1', 'goal', 'active', 0, ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, created_at) "
            "VALUES ('s1', 'p1', 'step', 'g1', 'model', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES ('s1', 'p1', 'f1')"
        )
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES ('exec-history', 'p1', 'execute', 's1', 'worker', 'service:dispatcher', "
            "0, 0, 'succeeded', 0)"
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, kind, media_type, byte_length, sha256, "
            "content, redaction, created_at) VALUES ('a1', 'p1', 'diagnostic', 'text/plain', 4, "
            "'9f64a747e1b97f131fabb6b447296c9b6f0201e79fb3c5356e6c77e89b6a806a', X'01020304', "
            "'none', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO fact_artifacts (project_id, fact_id, artifact_id) VALUES ('p1', 'f1', 'a1')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f2', 'f1')"
        )

    test_app = FastAPI()
    test_app.include_router(evidence_router.router, dependencies=[Depends(require_auth)])
    operator = TestClient(test_app, base_url="https://testserver")
    operator.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    internal = TestClient(
        test_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    )
    anonymous = TestClient(test_app, base_url="https://testserver")
    try:
        yield operator, internal, anonymous
    finally:
        operator.close()
        internal.close()
        anonymous.close()


def _bind(
    client: TestClient,
    *,
    project: str = "p1",
    fact: str = "f1",
    key: str = "bind",
    expected_assertion_event_seq=None,
    label: str | None = "configuration one",
    ref: dict | None = None,
    epoch: int = 0,
    reason: str = "operator recorded the observation condition",
):
    body = {
        "command": "bind",
        "expected_project_epoch": epoch,
        "reason": reason,
        "fact_id": fact,
        "expected_assertion_event_seq": expected_assertion_event_seq,
        "new_scope_label": label,
        "condition_ref": ref,
    }
    return client.post(
        f"/projects/{project}/evidence/commands",
        headers={"Idempotency-Key": key},
        json=body,
    )


def _advance(client: TestClient, scope_id: str, generation: int, *, key="advance", project="p1"):
    return client.post(
        f"/projects/{project}/evidence/commands",
        headers={"Idempotency-Key": key},
        json={
            "command": "advance",
            "expected_project_epoch": 0,
            "reason": "the configuration changed",
            "scope_id": scope_id,
            "expected_generation": generation,
        },
    )


def _retract(client: TestClient, event_seq: int, *, key="retract"):
    return client.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": key},
        json={
            "command": "retract",
            "expected_project_epoch": 0,
            "reason": "the prior association was incorrect",
            "fact_id": "f1",
            "expected_assertion_event_seq": event_seq,
        },
    )


def _counts_and_revisions(project="p1"):
    with db.get_conn() as conn:
        revisions = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project,),
            ).fetchone()
        )
        counts = tuple(
            conn.execute(f"SELECT COUNT(*) FROM {table} WHERE project_id = ?", (project,)).fetchone()[0]
            for table in (
                "events",
                "receipts",
                "evidence_condition_versions",
                "fact_condition_assertions",
            )
        )
    return revisions, counts


def _resolve_openapi_ref(document: dict, reference: str) -> dict:
    assert reference.startswith("#/")
    value = document
    for member in reference[2:].split("/"):
        value = value[member]
    return value


def test_session_operator_only_and_no_body_actor_authority(evidence_api) -> None:
    operator, internal, anonymous = evidence_api
    document = production_app.openapi()
    request_schema = document["paths"][
        "/projects/{project_id}/evidence/commands"
    ]["post"]["requestBody"]["content"]["application/json"]["schema"]
    assert request_schema["discriminator"]["propertyName"] == "command"
    assert len(request_schema["oneOf"]) == 3
    pending = [request_schema]
    resolved: set[str] = set()
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            reference = value.get("$ref")
            if reference is not None and reference not in resolved:
                resolved.add(reference)
                pending.append(_resolve_openapi_ref(document, reference))
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    for reference in request_schema["discriminator"]["mapping"].values():
        assert _resolve_openapi_ref(document, reference)
    assert any(reference.endswith("/ConditionRef") for reference in resolved)
    assert not inspect.iscoroutinefunction(evidence_router.submit_evidence_command)
    assert _bind(anonymous).status_code == 401
    assert _bind(internal).status_code == 403
    forged = _bind(operator, key="forged")
    assert forged.status_code == 200
    body = {
        "command": "advance",
        "expected_project_epoch": 0,
        "reason": "changed",
        "scope_id": forged.json()["condition_ref"]["scope_id"],
        "expected_generation": 1,
        "actor_id": "service:dispatcher",
    }
    assert operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "body-actor"},
        json=body,
    ).status_code == 422
    with db.get_conn() as conn:
        actor = conn.execute(
            "SELECT actor_id FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0]
    assert actor == "user:u1"


def test_bind_advance_bind_older_and_retract_append_only_with_kpe_once(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator)
    assert bound.status_code == 200, bound.text
    ref1 = bound.json()["condition_ref"]
    assert ref1["scope_id"].startswith("ecs_") and len(ref1["scope_id"]) == 36
    assert ref1["generation"] == 1
    assert _counts_and_revisions() == ((1, 1, 1), (1, 1, 1, 1))

    advanced = _advance(operator, ref1["scope_id"], 1)
    assert advanced.status_code == 200, advanced.text
    assert advanced.json()["condition_ref"] == {
        "scope_id": ref1["scope_id"],
        "generation": 2,
    }
    assert _counts_and_revisions() == ((2, 2, 2), (2, 2, 2, 1))

    older = _bind(
        operator,
        fact="f2",
        key="older",
        label=None,
        ref=ref1,
    )
    assert older.status_code == 200, older.text
    assert older.json()["condition_ref"] == ref1
    assert older.json()["scope_created"] is False

    retracted = _retract(operator, bound.json()["assertion_event_seq"])
    assert retracted.status_code == 200, retracted.text
    assert retracted.json()["previous_ref"] == ref1
    assert _counts_and_revisions() == ((4, 4, 4), (4, 4, 2, 3))
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT event_seq, scope_id, generation FROM fact_condition_assertions "
            "WHERE project_id = 'p1' AND fact_id = 'f1' ORDER BY event_seq"
        ).fetchall()
    assert [tuple(row) for row in rows] == [(1, ref1["scope_id"], 1), (4, None, None)]


def test_identical_labels_mint_distinct_scopes_instead_of_reviving_one(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, fact="f1", key="same-label-one")
    second = _bind(operator, fact="f2", key="same-label-two")
    assert first.status_code == second.status_code == 200
    assert first.json()["condition_ref"]["generation"] == 1
    assert second.json()["condition_ref"]["generation"] == 1
    assert first.json()["condition_ref"]["scope_id"] != second.json()["condition_ref"]["scope_id"]


def test_typed_event_read_is_narrow_and_project_scoped(evidence_api) -> None:
    operator, internal, _ = evidence_api
    bound = _bind(operator)
    event = operator.get("/projects/p1/evidence/events/1")
    assert event.status_code == 200
    assert event.json()["actor_kind"] == "operator"
    assert event.json()["actor_id"] == "user:u1"
    assert event.json()["payload"]["reason"] == "operator recorded the observation condition"
    assert {
        name: event.json()["payload"][name]
        for name in ("knowledge_revision", "planning_revision", "event_seq")
    } == {"knowledge_revision": 1, "planning_revision": 1, "event_seq": 1}
    assert '"submission_key":' not in event.text
    assert "bind" not in event.json()["payload"]["submission_key_sha256"]
    assert internal.get("/projects/p1/evidence/events/1").status_code == 200
    assert operator.get("/projects/p2/evidence/events/1").status_code == 404
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = 2 WHERE id = 'p1'"
        )
        conn.execute(
            "INSERT INTO events VALUES ('p1', 2, 'fact.published', NULL, "
            "CAST(X'80' AS TEXT), '2026-01-01T00:00:00Z', '{}')"
        )
    assert operator.get("/projects/p1/evidence/events/2").status_code == 404
    assert bound.json()["event_seq"] == 1


@pytest.mark.parametrize("replay", [False, True])
def test_event_query_failures_are_not_relabelled_as_receipt_corruption(replay) -> None:
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        with pytest.raises(sqlite3.OperationalError, match="no such table: events"):
            evidence_service._load_event(conn, "p1", 1, replay=replay)


@pytest.mark.parametrize("status", ["active", "stopped", "completed"])
def test_operator_correction_allowed_without_status_or_epoch_transition(evidence_api, status) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET status = ? WHERE id = 'p1'", (status,))
    response = _bind(operator, key=f"status-{status}")
    assert response.status_code == 200, response.text
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = 'p1'"
        ).fetchone()
    assert tuple(row) == (status, 0)


def test_stale_cross_project_and_noop_commands_do_not_write(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator)
    ref = bound.json()["condition_ref"]
    before = _counts_and_revisions()

    assert _bind(
        operator,
        key="noop",
        expected_assertion_event_seq=1,
        label=None,
        ref=ref,
    ).status_code == 409
    assert _advance(operator, ref["scope_id"], 2, key="stale-generation").status_code == 409
    assert _retract(operator, 999, key="stale-assertion").status_code == 409
    assert _bind(operator, key="stale-epoch", epoch=1).status_code == 409
    assert _bind(
        operator,
        project="p2",
        key="cross-project",
        label=None,
        ref=ref,
    ).status_code == 404
    assert _counts_and_revisions() == before
    assert _counts_and_revisions("p2") == ((0, 0, 0), (0, 0, 0, 0))


@pytest.mark.parametrize(
    "body",
    [
        {"command": "bind", "expected_project_epoch": True, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 2**53, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": " ", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "  "},
        {"command": "bind", "expected_project_epoch": 0, "reason": "한" * 171, "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "한" * 86},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x", "condition_ref": {"scope_id": "ecs_" + "a" * 32, "generation": 1}},
        {"command": "advance", "expected_project_epoch": 0, "reason": "x", "scope_id": "not-a-scope", "expected_generation": 1},
        {"command": "retract", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": False},
    ],
)
def test_strict_types_bounds_ijson_and_one_of_rejected(evidence_api, body) -> None:
    operator, _, _ = evidence_api
    response = operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "invalid"},
        json=body,
    )
    assert response.status_code == 422
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


_VALID_RAW_BIND = {
    "command": "bind",
    "expected_project_epoch": 0,
    "reason": "operator recorded the observation condition",
    "fact_id": "f1",
    "expected_assertion_event_seq": None,
    "new_scope_label": "configuration one",
}
_VALID_RAW_BIND_BYTES = json.dumps(_VALID_RAW_BIND, separators=(",", ":")).encode("utf-8")


@pytest.mark.parametrize(
    ("case", "raw_body", "content_type"),
    [
        (
            "duplicate",
            b'{"command":"bind","command":"bind","expected_project_epoch":0,'
            b'"reason":"x","fact_id":"f1","expected_assertion_event_seq":null,'
            b'"new_scope_label":"x"}',
            "application/json",
        ),
        ("malformed", b'{"command":"bind"', "application/json"),
        ("invalid-utf8", b'{"command":"\xff"}', "application/json"),
        (
            "utf16-bom",
            json.dumps(_VALID_RAW_BIND).encode("utf-16"),
            "application/json",
        ),
        (
            "utf32-bom",
            json.dumps(_VALID_RAW_BIND).encode("utf-32"),
            "application/json",
        ),
        ("deep", ("[" * 2000 + "0" + "]" * 2000).encode(), "application/json"),
        (
            "nan",
            b'{"command":"bind","expected_project_epoch":NaN,"reason":"x",'
            b'"fact_id":"f1","expected_assertion_event_seq":null,"new_scope_label":"x"}',
            "application/json",
        ),
        (
            "infinity",
            b'{"command":"advance","expected_project_epoch":0,"reason":"x",'
            b'"scope_id":"ecs_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
            b'"expected_generation":Infinity}',
            "application/json",
        ),
        (
            "surrogate",
            b'{"command":"bind","expected_project_epoch":0,"reason":"\\ud800",'
            b'"fact_id":"f1","expected_assertion_event_seq":null,"new_scope_label":"x"}',
            "application/json",
        ),
        ("wrong-media-type", _VALID_RAW_BIND_BYTES, "text/plain"),
    ],
)
def test_invalid_raw_bodies_are_generic_4xx_without_write(
    evidence_api, case, raw_body, content_type
) -> None:
    operator, _, _ = evidence_api
    client = TestClient(
        operator.app,
        base_url="https://testserver",
        raise_server_exceptions=False,
    )
    client.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    try:
        response = client.post(
            "/projects/p1/evidence/commands",
            headers={
                "Idempotency-Key": f"invalid-raw-{case}",
                "Content-Type": content_type,
            },
            content=raw_body,
        )
    finally:
        client.close()
    assert response.status_code == 422
    assert response.json() == {"detail": "Invalid evidence command"}
    assert response.content == b'{"detail":"Invalid evidence command"}'
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_client_disconnect_during_raw_body_read_returns_prior_generic_400(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    route = next(
        item
        for item in operator.app.routes
        if getattr(item, "path", None) == "/projects/{project_id}/evidence/commands"
    )

    async def disconnected_response():
        async def receive():
            return {"type": "http.disconnect"}

        request = Request(
            {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "https",
                "path": "/projects/p1/evidence/commands",
                "raw_path": b"/projects/p1/evidence/commands",
                "query_string": b"",
                "headers": [(b"content-type", b"application/json")],
                "client": ("testclient", 50000),
                "server": ("testserver", 443),
                "root_path": "",
                "app": operator.app,
            },
            receive,
        )
        return await route.get_route_handler()(request)

    response = asyncio.run(disconnected_response())
    assert response.status_code == 400
    assert response.body == b'{"detail":"There was an error parsing the body"}'
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_json_media_types_and_missing_content_type_match_typed_fastapi_semantics(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    missing_type = operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "missing-content-type"},
        content=_VALID_RAW_BIND_BYTES,
    )
    assert missing_type.status_code == 422
    assert missing_type.json() == {"detail": "Invalid evidence command"}
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))

    vendor_json = operator.post(
        "/projects/p1/evidence/commands",
        headers={
            "Idempotency-Key": "vendor-json",
            "Content-Type": "application/vnd.rabbit+json; charset=utf-8",
        },
        content=_VALID_RAW_BIND_BYTES,
    )
    assert vendor_json.status_code == 200, vendor_json.text
    replay = _bind(operator, key="vendor-json")
    assert replay.status_code == 200
    assert replay.json() == vendor_json.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_evidence_transaction_runs_in_sync_endpoint_threadpool(
    evidence_api, monkeypatch
) -> None:
    operator, _, _ = evidence_api
    original = evidence_router.command_evidence
    command_threads: list[str] = []

    def recording_command(**kwargs):
        command_threads.append(threading.current_thread().name)
        return original(**kwargs)

    monkeypatch.setattr(evidence_router, "command_evidence", recording_command)
    assert _bind(operator, key="threadpool").status_code == 200
    assert command_threads == ["AnyIO worker thread"]


def test_project_revision_bound_rejects_before_any_evidence_write(evidence_api) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = ? WHERE id = 'p1'",
            (2**53 - 1,),
        )
    response = _bind(operator, key="revision-bound")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "REVISION_LIMIT"
    assert _counts_and_revisions() == ((2**53 - 1, 0, 0), (0, 0, 0, 0))


@pytest.mark.parametrize("revision_name", ["knowledge_revision", "planning_revision"])
def test_replay_rejects_in_range_revision_metadata_corruption(
    evidence_api, revision_name
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key=f"corrupt-{revision_name}").status_code == 200
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE submission_key = ?",
            (f"corrupt-{revision_name}",),
        ).fetchone()[0]
        metadata = json.loads(receipt)
        metadata[revision_name] = 2
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE submission_key = ?",
            (json.dumps(metadata, separators=(",", ":")), f"corrupt-{revision_name}"),
        )
    replay = _bind(operator, key=f"corrupt-{revision_name}")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == ((1, 1, 1), (1, 1, 1, 1))


def test_exact_replay_after_later_change_and_changed_key_body_conflict(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="stable")
    ref = first.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="later").status_code == 200
    before = _counts_and_revisions()

    replay = _bind(operator, key="stable")
    assert replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert replay.headers["X-Rabbit-Planning-Revision"] == "1"
    assert replay.headers["X-Rabbit-Event-Seq"] == "1"
    assert _counts_and_revisions() == before

    changed = _bind(operator, key="stable", reason="changed body")
    assert changed.status_code == 409
    assert changed.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    assert _counts_and_revisions() == before


def test_historical_bind_retract_and_advance_replay_survive_later_changes(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="history-first")
    ref1 = first.json()["condition_ref"]
    second = _bind(
        operator,
        key="history-second",
        expected_assertion_event_seq=first.json()["event_seq"],
    )
    ref2 = second.json()["condition_ref"]
    third = _retract(operator, second.json()["event_seq"], key="history-retract")
    advanced = _advance(operator, ref1["scope_id"], 1, key="history-advance")
    assert third.status_code == advanced.status_code == 200
    assert _advance(operator, ref1["scope_id"], 2, key="history-later-advance").status_code == 200
    assert _bind(
        operator,
        key="history-later-bind",
        expected_assertion_event_seq=third.json()["event_seq"],
        label=None,
        ref=ref2,
    ).status_code == 200

    replay_bind = _bind(
        operator,
        key="history-second",
        expected_assertion_event_seq=first.json()["event_seq"],
    )
    replay_retract = _retract(operator, second.json()["event_seq"], key="history-retract")
    replay_advance = _advance(operator, ref1["scope_id"], 1, key="history-advance")
    assert replay_bind.json() == second.json()
    assert replay_retract.json() == third.json()
    assert replay_advance.json() == advanced.json()
    assert all(
        response.headers["X-Rabbit-Receipt-Replayed"] == "true"
        for response in (replay_bind, replay_retract, replay_advance)
    )


def test_retract_replay_rejects_missing_historical_assertion_predecessor(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="missing-assertion-first")
    retracted = _retract(
        operator, first.json()["event_seq"], key="missing-assertion-retract"
    )
    assert retracted.status_code == 200
    assert _bind(
        operator,
        key="missing-assertion-later",
        expected_assertion_event_seq=retracted.json()["event_seq"],
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
        conn.execute(
            "DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = ?",
            (first.json()["event_seq"],),
        )
    replay = _retract(
        operator, first.json()["event_seq"], key="missing-assertion-retract"
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_advance_replay_rejects_corrupt_historical_predecessor(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="corrupt-version-first")
    ref = first.json()["condition_ref"]
    advanced = _advance(operator, ref["scope_id"], 1, key="corrupt-version-advance")
    assert advanced.status_code == 200
    assert _advance(operator, ref["scope_id"], 2, key="corrupt-version-later").status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET scope_label = 'corrupt' "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _advance(operator, ref["scope_id"], 1, key="corrupt-version-advance")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_retract_replay_rejects_prior_bind_with_forward_version_reference(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="forward-replay-first")
    ref = first.json()["condition_ref"]
    retracted = _retract(operator, first.json()["event_seq"], key="forward-replay-retract")
    assert retracted.status_code == 200
    assert _bind(
        operator,
        fact="f2",
        key="forward-replay-later",
        label=None,
        ref=ref,
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET event_seq = 3 "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _retract(
        operator, first.json()["event_seq"], key="forward-replay-retract"
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize(
    "corruption", ["version-label", "assertion-scope", "assertion-generation"]
)
def test_historical_native_storage_corruption_is_controlled(
    evidence_api, corruption
) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key=f"native-history-first-{corruption}")
    ref = first.json()["condition_ref"]
    if corruption == "version-label":
        advanced = _advance(
            operator, ref["scope_id"], 1, key="native-history-advance"
        )
        assert advanced.status_code == 200
        with db.get_conn() as conn:
            conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
            conn.execute(
                "UPDATE evidence_condition_versions SET scope_label = CAST(X'80' AS TEXT) "
                "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
                (ref["scope_id"],),
            )
        replay = _advance(
            operator, ref["scope_id"], 1, key="native-history-advance"
        )
    else:
        retracted = _retract(
            operator,
            first.json()["event_seq"],
            key="native-history-retract",
        )
        assert retracted.status_code == 200
        assert db._db_path is not None
        with sqlite3.connect(db._db_path) as conn:
            conn.execute("PRAGMA ignore_check_constraints=ON")
            conn.execute("DROP TRIGGER fact_condition_assertions_immutable")
            if corruption == "assertion-scope":
                conn.execute(
                    "UPDATE fact_condition_assertions SET scope_id = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND fact_id = 'f1' AND event_seq = 1"
                )
            else:
                conn.execute(
                    "UPDATE fact_condition_assertions SET generation = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND fact_id = 'f1' AND event_seq = 1"
                )
        replay = _retract(
            operator,
            first.json()["event_seq"],
            key="native-history-retract",
        )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_existing_bind_replay_rejects_missing_referenced_version(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="missing-version-first")
    ref = first.json()["condition_ref"]
    existing = _bind(
        operator,
        fact="f2",
        key="missing-version-existing",
        label=None,
        ref=ref,
    )
    assert existing.status_code == 200
    assert _advance(operator, ref["scope_id"], 1, key="missing-version-later").status_code == 200
    assert db._db_path is not None
    with sqlite3.connect(db._db_path) as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_delete_guard")
        conn.execute(
            "DELETE FROM evidence_condition_versions "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _bind(
        operator,
        fact="f2",
        key="missing-version-existing",
        label=None,
        ref=ref,
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize("corruption", ["receipt", "event", "row"])
def test_corrupt_replay_fails_closed(evidence_api, corruption) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="corrupt").status_code == 200
    with db.get_conn() as conn:
        if corruption == "receipt":
            conn.execute(
                "UPDATE receipts SET response_meta_json = '{\"event_seq\":1,\"event_seq\":1}' "
                "WHERE submission_key = 'corrupt'"
            )
        elif corruption == "event":
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            conn.execute(
                "UPDATE events SET payload_json = '{\"command\":\"bind\"}' "
                "WHERE project_id = 'p1' AND event_seq = 1"
            )
        else:
            conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
            conn.execute(
                "DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = 1"
            )
    response = _bind(operator, key="corrupt")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize(
    "corruption",
    ["missing", "unrelated", "wrong-kind", "native-actor", "native-payload", "deep-payload"],
)
def test_corrupt_stored_event_is_controlled_on_replay(evidence_api, corruption) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key=f"stored-event-{corruption}").status_code == 200
    if corruption == "missing":
        assert db._db_path is not None
        with sqlite3.connect(db._db_path) as conn:
            conn.execute("DROP TRIGGER evidence_events_delete_guard")
            conn.execute("DELETE FROM events WHERE project_id = 'p1' AND event_seq = 1")
    else:
        with db.get_conn() as conn:
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            if corruption == "unrelated":
                conn.execute(
                    "UPDATE events SET type = 'fact.published' "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "wrong-kind":
                conn.execute(
                    "UPDATE events SET type = 'evidence.condition.advanced' "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "native-actor":
                conn.execute(
                    "UPDATE events SET actor_id = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "native-payload":
                conn.execute(
                    "UPDATE events SET payload_json = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            else:
                conn.execute(
                    "UPDATE events SET payload_json = ? "
                    "WHERE project_id = 'p1' AND event_seq = 1",
                    ("[" * 2000 + "0" + "]" * 2000,),
                )
    corrupted_state = _counts_and_revisions()
    replay = _bind(operator, key=f"stored-event-{corruption}")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == corrupted_state
    if corruption in {"missing", "unrelated"}:
        assert operator.get("/projects/p1/evidence/events/1").status_code == 404


@pytest.mark.parametrize(
    "corruption", ["deep-json", "native-method", "native-status-code"]
)
def test_corrupt_stored_receipt_is_controlled_on_replay(
    evidence_api, corruption
) -> None:
    operator, _, _ = evidence_api
    key = f"stored-receipt-{corruption}"
    assert _bind(operator, key=key).status_code == 200
    with db.get_conn() as conn:
        if corruption == "deep-json":
            conn.execute(
                "UPDATE receipts SET response_body_json = ? WHERE submission_key = ?",
                ("[" * 2000 + "0" + "]" * 2000, key),
            )
        elif corruption == "native-method":
            conn.execute(
                "UPDATE receipts SET method = CAST(X'80' AS TEXT) WHERE submission_key = ?",
                (key,),
            )
        else:
            conn.execute("PRAGMA ignore_check_constraints=ON")
            conn.execute(
                "UPDATE receipts SET status_code = CAST(X'80' AS TEXT) "
                "WHERE submission_key = ?",
                (key,),
            )
    corrupted_state = _counts_and_revisions()
    replay = _bind(operator, key=key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == corrupted_state


def test_event_row_and_receipt_failures_roll_back_everything(evidence_api, monkeypatch) -> None:
    operator, _, _ = evidence_api
    original_event = evidence_service.record_planning_change

    def fail_after_event(*args, **kwargs):
        original_event(*args, **kwargs)
        raise RuntimeError("injected event failure")

    monkeypatch.setattr(evidence_service, "record_planning_change", fail_after_event)
    with pytest.raises(RuntimeError, match="event failure"):
        _bind(operator, key="event-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))
    monkeypatch.setattr(evidence_service, "record_planning_change", original_event)

    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER reject_assertion BEFORE INSERT ON fact_condition_assertions "
            "BEGIN SELECT RAISE(ABORT, 'injected row failure'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="row failure"):
        _bind(operator, key="row-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER reject_assertion")

    original_receipt = evidence_service.record_receipt

    def fail_after_receipt(*args, **kwargs):
        original_receipt(*args, **kwargs)
        raise RuntimeError("injected receipt failure")

    monkeypatch.setattr(evidence_service, "record_receipt", fail_after_receipt)
    with pytest.raises(RuntimeError, match="receipt failure"):
        _bind(operator, key="receipt-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_fact_artifact_sources_goal_step_and_execution_state_are_untouched(evidence_api) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        tables = (
            "facts", "artifacts", "fact_artifacts", "fact_sources", "goals", "steps",
            "step_sources", "executions",
        )
        before = {
            table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2")]
            for table in tables
        }
    assert _bind(operator).status_code == 200
    with db.get_conn() as conn:
        after = {
            table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2")]
            for table in tables
        }
    assert after == before


def test_production_app_snapshot_and_create_receipt_wire_remain_compatible(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "snapshot.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "snapshot-internal")
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(tmp_path / "contexts"))
    now = "2026-01-01T00:00:00Z"
    expires = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO users VALUES ('u1', 'operator', 'operator', 'unused', ?, 0)", (now,)
        )
        conn.execute(
            "INSERT INTO sessions VALUES ('operator-session', 'u1', ?, ?)", (now, expires)
        )
    internal = TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "snapshot-internal"},
    )
    operator = TestClient(production_app, base_url="https://testserver")
    operator.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    try:
        create_body = {"title": "snapshot", "origin": "start", "goal": "finish"}
        created = internal.post(
            "/projects", headers={"Idempotency-Key": "create-stable"}, json=create_body
        )
        assert created.status_code == 201, created.text
        project_id = created.json()["project"]["id"]
        assert "evidence" not in created.json()
        claim = internal.post(
            f"/projects/{project_id}/decisions/claim",
            headers={"Idempotency-Key": "snapshot-claim"},
            json={"worker": "planner", "trigger": "initial"},
        )
        assert claim.status_code == 200, claim.text
        identity_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot_before = internal.get(
            f"/projects/{project_id}/decisions/{identity_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=identity_headers,
        )
        assert snapshot_before.status_code == 200

        changed = _bind(
            operator,
            project=project_id,
            fact="origin",
            key="snapshot-evidence",
        )
        assert changed.status_code == 200, changed.text
        snapshot_after = internal.get(
            f"/projects/{project_id}/decisions/{identity_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=identity_headers,
        )
        assert snapshot_after.content == snapshot_before.content
        assert "evidence" not in internal.get(f"/projects/{project_id}").json()
        summary = next(item for item in internal.get("/projects").json() if item["id"] == project_id)
        assert summary["knowledge_revision"] == 1
        assert summary["decision_event_pending"] is True

        create_replay = internal.post(
            "/projects", headers={"Idempotency-Key": "create-stable"}, json=create_body
        )
        assert create_replay.status_code == 201
        assert create_replay.json() == created.json()
        assert create_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    finally:
        internal.close()
        operator.close()
