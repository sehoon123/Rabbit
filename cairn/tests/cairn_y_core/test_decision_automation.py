from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.server import automation, db
from cairn.server.app import app
from cairn.server.automation import expire_decision_executions
from cairn.server.routers import automation as automation_router
from cairn.server.services import utcnow
from conftest import configure_authenticated_test_client


@pytest.fixture
def client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as test_client:
        yield test_client


def _create_project(client: TestClient, *, title: str = "决策 café") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": f"create-{hashlib.sha256(title.encode()).hexdigest()[:16]}"},
        json={
            "title": title,
            "origin": "起点 café",
            "goal": "完成 Δ",
            "hints": [{"content": "先检查 ñ", "creator": "operator"}],
        },
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _claim(client: TestClient, project_id: str, key: str = "decision-claim", **body):
    return client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "planner", "trigger": "graph_changed"} | body,
    )


def _identity_headers(response, *, key: str | None = None) -> dict[str, str]:
    headers = {
        "X-Rabbit-Execution-Id": response.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": response.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": response.headers["X-Rabbit-Generation"],
    }
    if key is not None:
        headers["Idempotency-Key"] = key
    return headers


def _snapshot(client: TestClient, project_id: str, claim):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    return client.get(
        f"/projects/{project_id}/decisions/{execution_id}/snapshot",
        headers=_identity_headers(claim),
    )


def test_claim_persists_exact_non_ascii_snapshot_hash_identity_and_claim_event(client) -> None:
    project_id = _create_project(client)
    claim = _claim(client, project_id)

    assert claim.status_code == 200, claim.text
    required = {
        "X-Rabbit-Execution-Id",
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Generation",
        "X-Rabbit-Lease-Expires-At",
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
        "X-Rabbit-Snapshot-SHA256",
        "X-Rabbit-Receipt-Replayed",
    }
    assert {name.lower() for name in required} <= set(claim.headers)
    assert claim.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert claim.json()["id"] == project_id
    assert claim.json()["decide"]["worker"] == "planner"

    snapshot = _snapshot(client, project_id, claim)
    assert snapshot.status_code == 200, snapshot.text
    assert snapshot.headers["content-type"] == "application/json"
    assert b"\xe5\x86\xb3\xe7\xad\x96" in snapshot.content
    assert b"cafe" not in snapshot.content
    assert hashlib.sha256(snapshot.content).hexdigest() == claim.headers[
        "X-Rabbit-Snapshot-SHA256"
    ]
    parsed = json.loads(snapshot.content)
    assert parsed["project"]["decide"] is None
    assert parsed["project"]["title"] == "决策 café"

    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        event = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND type = 'decision.claimed'",
            (project_id,),
        ).fetchone()
        project = conn.execute(
            "SELECT * FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
    assert execution["kind"] == "decide"
    assert execution["owner_actor"] == "service:dispatcher"
    assert execution["status"] == "claimed"
    assert execution["input_snapshot_json"].encode() == snapshot.content
    assert execution["input_snapshot_sha256"] == hashlib.sha256(snapshot.content).hexdigest()
    assert tuple(
        execution[name]
        for name in (
            "project_epoch",
            "generation",
            "input_knowledge_revision",
            "input_planning_revision",
            "input_event_seq",
        )
    ) == (0, 1, 0, 0, 1)
    assert execution["lease_expires_at"] == claim.headers["X-Rabbit-Lease-Expires-At"]
    assert event["event_seq"] == execution["input_event_seq"] == project["event_seq"] == 1
    assert json.loads(event["payload_json"])["input_event_seq"] == 1


def test_snapshot_is_immutable_and_claim_replay_survives_graph_and_terminal_changes(client) -> None:
    project_id = _create_project(client, title="immutable")
    claim = _claim(client, project_id, "stable-claim")
    original_snapshot = _snapshot(client, project_id, claim).content
    original_body = claim.json()
    original_headers = {
        name: claim.headers[name]
        for name in (
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
            "X-Rabbit-Lease-Expires-At",
            "X-Rabbit-Knowledge-Revision",
            "X-Rabbit-Planning-Revision",
            "X-Rabbit-Event-Seq",
            "X-Rabbit-Snapshot-SHA256",
        )
    }
    heartbeat = client.post(
        f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/heartbeat",
        headers=_identity_headers(claim, key="stable-heartbeat"),
        json={"worker": "planner"},
    )
    assert heartbeat.status_code == 200

    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f-later', ?, 'later fact', 'observation', ?)",
            (project_id, utcnow()),
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = knowledge_revision + 1, "
            "status = 'stopped', project_epoch = project_epoch + 1 WHERE id = ?",
            (project_id,),
        )
        conn.execute(
            "UPDATE executions SET status = 'cancelled', finished_at = ?, revoked_at = ? "
            "WHERE execution_id = ?",
            (utcnow(), utcnow(), claim.headers["X-Rabbit-Execution-Id"]),
        )

    snapshot = _snapshot(client, project_id, claim)
    replay = _claim(client, project_id, "stable-claim")
    assert snapshot.status_code == 200
    assert snapshot.content == original_snapshot
    assert b"later fact" not in snapshot.content
    assert replay.status_code == 200, replay.text
    assert replay.json() == original_body
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert {name: replay.headers[name] for name in original_headers} == original_headers


def test_claim_key_conflict_active_conflict_and_concurrent_claim_have_one_winner(client) -> None:
    project_id = _create_project(client, title="conflicts")
    first = _claim(client, project_id, "one-key")
    changed = _claim(client, project_id, "one-key", trigger="different")
    active = _claim(client, project_id, "other-key")
    assert first.status_code == 200
    assert changed.status_code == active.status_code == 409
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0] == 1

    second_project = _create_project(client, title="concurrent")
    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(
            pool.map(
                lambda key: _claim(client, second_project, key),
                ("concurrent-a", "concurrent-b"),
            )
        )
    assert sorted(response.status_code for response in responses) == [200, 409]
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? "
            "AND kind = 'decide' AND status IN ('claimed', 'running')",
            (second_project,),
        ).fetchone()[0] == 1


def test_snapshot_rejects_wrong_identity_project_and_actor(client) -> None:
    project_id = _create_project(client, title="snapshot-fence")
    other_project = _create_project(client, title="snapshot-other")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/snapshot"
    headers = _identity_headers(claim)

    wrong_epoch = client.get(path, headers=headers | {"X-Rabbit-Project-Epoch": "1"})
    wrong_generation = client.get(path, headers=headers | {"X-Rabbit-Generation": "2"})
    wrong_header = client.get(
        path,
        headers=headers | {"X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000001"},
    )
    wrong_project = client.get(
        f"/projects/{other_project}/decisions/{execution_id}/snapshot", headers=headers
    )
    assert {response.status_code for response in (
        wrong_epoch, wrong_generation, wrong_header, wrong_project
    )} == {409}

    def other_actor(request: Request) -> None:
        request.state.auth_kind = "internal"
        request.state.actor_id = "service:other-host"

    actor_app = FastAPI()
    actor_app.include_router(automation_router.router, dependencies=[Depends(other_actor)])
    wrong_actor = TestClient(actor_app).get(path, headers=headers)
    assert wrong_actor.status_code == 409


def test_automation_requires_internal_host_authority(client) -> None:
    project_id = _create_project(client, title="host-only")

    def session_actor(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    actor_app = FastAPI()
    actor_app.include_router(automation_router.router, dependencies=[Depends(session_actor)])
    response = TestClient(actor_app).post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "session-claim"},
        json={"worker": "planner", "trigger": "initial"},
    )
    assert response.status_code == 403


def test_heartbeat_replay_does_not_extend_twice(client) -> None:
    project_id = _create_project(client, title="heartbeat")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    headers = _identity_headers(claim, key="heartbeat-key")

    first = client.post(path, headers=headers, json={"worker": "planner"})
    with db.get_conn() as conn:
        first_row = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    replay = client.post(path, headers=headers, json={"worker": "planner"})
    with db.get_conn() as conn:
        replay_row = conn.execute(
            "SELECT status, started_at, lease_expires_at FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    assert first.status_code == replay.status_code == 200
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert tuple(first_row) == tuple(replay_row)
    assert first_row["status"] == "running"
    assert first.headers["X-Rabbit-Lease-Expires-At"] == first_row["lease_expires_at"]


def test_release_replay_terminalizes_and_records_event_once(client) -> None:
    project_id = _create_project(client, title="release")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-key")

    first = client.post(path, headers=headers, json={"worker": "planner"})
    replay = client.post(path, headers=headers, json={"worker": "planner"})
    assert first.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.released'",
            (execution_id,),
        ).fetchone()[0]
    assert tuple(execution) == ("cancelled", "dispatcher_release")
    assert project["decide_worker"] is None
    assert event_count == 1
    assert first.headers["X-Rabbit-Event-Seq"] == claim.headers["X-Rabbit-Event-Seq"]


def test_expiry_fences_execution_without_clearing_successor_display(client) -> None:
    project_id = _create_project(client, title="expiry")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
        conn.execute(
            "UPDATE projects SET decide_generation = 2, decide_worker = 'successor', "
            "decide_trigger = 'later', decide_started_at = ?, decide_last_heartbeat_at = ? "
            "WHERE id = ?",
            (utcnow(), utcnow(), project_id),
        )
        assert expire_decision_executions(conn, project_id) == 1
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT decide_generation, decide_worker FROM projects WHERE id = ?", (project_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.expired'",
            (execution_id,),
        ).fetchone()[0]
    assert tuple(execution) == ("expired", "lease_expired")
    assert tuple(project) == (2, "successor")
    assert events == 1


@pytest.mark.parametrize("failure_point", ["event", "receipt"])
def test_claim_injected_failure_rolls_back_all_claim_state(client, monkeypatch, failure_point) -> None:
    project_id = _create_project(client, title=f"rollback-{failure_point}")
    if failure_point == "event":
        def fail_event(*args, **kwargs):
            raise RuntimeError("injected event failure")
        monkeypatch.setattr(automation, "_record_decision_event", fail_event)
    else:
        def fail_receipt(*args, **kwargs):
            raise RuntimeError("injected receipt failure")
        monkeypatch.setattr(automation, "record_receipt", fail_receipt)

    with pytest.raises(RuntimeError, match=f"injected {failure_point} failure"):
        _claim(client, project_id, f"rollback-{failure_point}")

    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT decide_generation, decide_worker, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = 'decide'",
            (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'decision.claimed'",
            (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? AND path LIKE '%/decisions/claim'",
            (project_id,),
        ).fetchone()[0] == 0
    assert tuple(project) == (0, None, 0)


def test_compatibility_routes_remain_available_but_cannot_overlap_automation(client) -> None:
    compatibility_project = _create_project(client, title="compatibility")
    legacy = client.post(
        f"/projects/{compatibility_project}/decide/claim",
        json={"worker": "legacy", "trigger": "initial"},
    )
    alias_release = client.post(
        f"/projects/{compatibility_project}/reason/release", json={"worker": "legacy"}
    )
    assert legacy.status_code == alias_release.status_code == 200

    project_id = _create_project(client, title="no-overlap")
    claim = _claim(client, project_id)
    for route in ("decide/claim", "reason/claim"):
        response = client.post(
            f"/projects/{project_id}/{route}",
            json={"worker": "planner", "trigger": "same-worker"},
        )
        assert response.status_code == 409
    assert claim.status_code == 200


def test_r1_migration_checksum_is_unchanged() -> None:
    assert db.R1_SCHEMA_VERSION == 1
    assert db.R1_MIGRATION_CHECKSUM == (
        "da05d92a4f2c35b101f71ee0696029f884ccc6fe5b99372580f7a45fbd672f6a"
    )


def test_openapi_declares_automation_identity_and_idempotency_headers(client) -> None:
    schema = app.openapi()["paths"]
    claim_parameters = schema["/projects/{project_id}/decisions/claim"]["post"]["parameters"]
    assert {item["name"] for item in claim_parameters} >= {"Idempotency-Key"}

    project_id = _create_project(client, title="header-bounds")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    for suffix, method in (("snapshot", "get"), ("heartbeat", "post"), ("release", "post")):
        operation = schema[
            f"/projects/{{project_id}}/decisions/{{execution_id}}/{suffix}"
        ][method]
        parameters = {
            item["name"]: item for item in operation["parameters"] if item["in"] == "header"
        }
        assert {
            "X-Rabbit-Execution-Id",
            "X-Rabbit-Project-Epoch",
            "X-Rabbit-Generation",
        } <= set(parameters)
        assert parameters["X-Rabbit-Project-Epoch"]["schema"]["maximum"] == 2**63 - 1
        assert parameters["X-Rabbit-Generation"]["schema"]["maximum"] == 2**63 - 1
        if method == "post":
            assert "Idempotency-Key" in parameters
        assert "X-Rabbit-Lease-Expires-At" not in parameters

        path = f"/projects/{project_id}/decisions/{execution_id}/{suffix}"
        for header_name in ("X-Rabbit-Project-Epoch", "X-Rabbit-Generation"):
            headers = _identity_headers(claim, key=f"bound-{suffix}-{header_name}") | {
                header_name: str(2**63)
            }
            response = client.request(
                method.upper(),
                path,
                headers=headers,
                json={"worker": "planner"} if method == "post" else None,
            )
            assert response.status_code == 422


def test_project_detail_snapshot_order_is_total_under_reversed_scans(client) -> None:
    project_id = _create_project(client, title="canonical-order")
    with db.get_conn() as conn:
        created_at = conn.execute(
            "SELECT created_at FROM projects WHERE id = ?", (project_id,)
        ).fetchone()[0]
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, ?, ?, 'observation', ?)",
            [("f010", project_id, "ten", created_at), ("f002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO steps (id, project_id, description, priority, creator, created_at) "
            "VALUES (?, ?, ?, 7, 'planner', ?)",
            [("s010", project_id, "ten", created_at), ("s002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
            [("s002", project_id, "f010"), ("s002", project_id, "origin")],
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g010', ?, 'tied', 'active', 0, ?)",
            (project_id, created_at),
        )
        conn.executemany(
            "INSERT INTO goal_sources (goal_id, project_id, fact_id) VALUES (?, ?, ?)",
            [("g010", project_id, "f010"), ("g010", project_id, "origin")],
        )
        conn.executemany(
            "INSERT INTO findings (id, project_id, title, description, created_at) "
            "VALUES (?, ?, ?, 'same', ?)",
            [("v010", project_id, "ten", created_at), ("v002", project_id, "two", created_at)],
        )
        conn.executemany(
            "INSERT INTO hints (id, project_id, content, creator, created_at) VALUES (?, ?, ?, 'op', ?)",
            [("h010", project_id, "ten", created_at), ("h002", project_id, "two", created_at)],
        )
        project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        forward, forward_hash, detail = automation.build_decision_snapshot(conn, project)
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reversed_bytes, reversed_hash, reversed_detail = automation.build_decision_snapshot(conn, project)

    assert forward == reversed_bytes
    assert forward_hash == reversed_hash == hashlib.sha256(forward).hexdigest()
    assert detail == reversed_detail
    assert [fact.id for fact in detail.facts] == ["origin", "f002", "f010"]
    assert [step.id for step in detail.steps] == ["s002", "s010"]
    assert [goal.id for goal in detail.goals] == ["g001", "g010"]
    assert [finding.id for finding in detail.findings] == ["v002", "v010"]
    assert [hint.id for hint in detail.hints] == ["h001", "h002", "h010"]
    assert detail.steps[0].from_ == ["f010", "origin"]
    assert detail.goals[1].from_ == ["f010", "origin"]

    ordinary = client.get(f"/projects/{project_id}")
    claim = _claim(client, project_id, "ordered-claim")
    snapshot = _snapshot(client, project_id, claim)
    assert ordinary.status_code == claim.status_code == snapshot.status_code == 200
    assert snapshot.content == automation.canonical_json_bytes(ordinary.json())


def test_claim_event_commits_request_key_lease_and_inputs_and_historical_lease(client, monkeypatch) -> None:
    times = iter(
        [
            ("2026-01-01T00:00:00Z", "2026-01-01T00:00:15Z"),
            ("2026-01-01T00:00:05Z", "2026-01-01T00:00:20Z"),
        ]
    )
    monkeypatch.setattr(automation, "_now_and_expiry", lambda _timeout: next(times))
    project_id = _create_project(client, title="claim-commitment")
    key = "secret-submission-key"
    claim = _claim(client, project_id, key)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    heartbeat = client.post(
        f"/projects/{project_id}/decisions/{execution_id}/heartbeat",
        headers=_identity_headers(claim, key="later-heartbeat"),
        json={"worker": "planner"},
    )
    replay = _claim(client, project_id, key)
    assert heartbeat.status_code == replay.status_code == 200
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] == "2026-01-01T00:00:20Z"
    assert replay.headers["X-Rabbit-Lease-Expires-At"] == "2026-01-01T00:00:15Z"

    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE execution_id = ? AND type = 'decision.claimed'",
            (execution_id,),
        ).fetchone()
        receipt = conn.execute(
            "SELECT request_hash FROM receipts WHERE submission_key = ?", (key,)
        ).fetchone()
    payload = json.loads(event["payload_json"])
    assert payload == {
        "request_hash": receipt["request_hash"],
        "submission_key_sha256": hashlib.sha256(key.encode()).hexdigest(),
        "lease_expires_at": "2026-01-01T00:00:15Z",
        "worker": "planner",
        "trigger": "graph_changed",
        "input_knowledge_revision": 0,
        "input_planning_revision": 0,
        "input_event_seq": 1,
        "snapshot_sha256": claim.headers["X-Rabbit-Snapshot-SHA256"],
    }
    assert key not in event["payload_json"]


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("method", "PUT"),
        ("path", "/wrong"),
        ("response_meta_json", json.dumps({
            "execution_id": "00000000-0000-4000-8000-000000000001",
            "project_epoch": 0,
            "generation": 1,
            "lease_expires_at": "2026-01-01T00:00:15Z",
            "knowledge_revision": 0,
            "planning_revision": 0,
            "event_seq": 1,
            "snapshot_sha256": "0" * 64,
        })),
        ("response_meta_json", "not-json"),
    ],
)
def test_heartbeat_replay_rejects_corrupt_envelope_or_swapped_metadata(client, column, value) -> None:
    project_id = _create_project(client, title=f"corrupt-{column}-{hashlib.sha256(str(value).encode()).hexdigest()[:8]}")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/heartbeat"
    headers = _identity_headers(claim, key="corrupt-heartbeat")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE receipts SET {column} = ? WHERE project_id = ? AND submission_key = 'corrupt-heartbeat'",
            (value, project_id),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


@pytest.mark.parametrize("corruption", ["id", "epoch", "status", "display", "lease"])
def test_claim_replay_rejects_corrupt_body_or_original_lease(client, corruption) -> None:
    project_id = _create_project(client, title=f"claim-corrupt-{corruption}")
    claim = _claim(client, project_id, "claim-corrupt")
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = 'claim-corrupt'",
            (project_id,),
        ).fetchone()
        body = json.loads(receipt["response_body_json"])
        metadata = json.loads(receipt["response_meta_json"])
        if corruption == "id":
            body["id"] = "proj_other"
        elif corruption == "epoch":
            body["project_epoch"] = 99
        elif corruption == "status":
            body["status"] = "completed"
        elif corruption == "display":
            body["decide"]["worker"] = "other"
        else:
            metadata["lease_expires_at"] = "not-a-timestamp"
        conn.execute(
            "UPDATE receipts SET response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'claim-corrupt'",
            (json.dumps(body), json.dumps(metadata), project_id),
        )
    assert _claim(client, project_id, "claim-corrupt").status_code == 409


def test_claim_replay_rejects_receipt_rebinding_to_successor_execution(client) -> None:
    project_id = _create_project(client, title="claim-rebinding")
    first = _claim(client, project_id, "first-claim")
    first_execution = first.headers["X-Rabbit-Execution-Id"]
    assert client.post(
        f"/projects/{project_id}/decisions/{first_execution}/release",
        headers=_identity_headers(first, key="first-release"),
        json={"worker": "planner"},
    ).status_code == 200
    second = _claim(client, project_id, "second-claim")
    second_execution = second.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        second_receipt = conn.execute(
            "SELECT response_body_json, response_meta_json FROM receipts "
            "WHERE project_id = ? AND submission_key = 'second-claim'",
            (project_id,),
        ).fetchone()
        conn.execute(
            "UPDATE receipts SET execution_id = ?, response_body_json = ?, response_meta_json = ? "
            "WHERE project_id = ? AND submission_key = 'first-claim'",
            (
                second_execution,
                second_receipt["response_body_json"],
                second_receipt["response_meta_json"],
                project_id,
            ),
        )
    assert _claim(client, project_id, "first-claim").status_code == 409


def test_release_replay_rejects_well_formed_wrong_original_lease(client) -> None:
    project_id = _create_project(client, title="release-corrupt-lease")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-lease")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE project_id = ? "
            "AND submission_key = 'release-lease'",
            (project_id,),
        ).fetchone()
        metadata = json.loads(receipt["response_meta_json"])
        metadata["lease_expires_at"] = "2099-01-01T00:00:00Z"
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
            "AND submission_key = 'release-lease'",
            (json.dumps(metadata), project_id),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


def test_release_replay_rejects_different_cancel_reason(client) -> None:
    project_id = _create_project(client, title="release-corrupt-reason")
    claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/decisions/{execution_id}/release"
    headers = _identity_headers(claim, key="release-reason")
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET reason = 'project_stopped' WHERE execution_id = ?",
            (execution_id,),
        )
    assert client.post(path, headers=headers, json={"worker": "planner"}).status_code == 409


@pytest.mark.parametrize("completion_route", ["goal", "compatibility"])
def test_completion_terminalizes_decision_and_allows_immediate_reclaim_after_reopen(
    client, completion_route
) -> None:
    project_id = _create_project(client, title=f"complete-{completion_route}")
    old_claim = _claim(client, project_id, "old-claim")
    old_execution = old_claim.headers["X-Rabbit-Execution-Id"]
    old_snapshot = _snapshot(client, project_id, old_claim).content
    if completion_route == "goal":
        goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
        completed = client.post(
            f"/projects/{project_id}/goals/{goal_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "planner"},
        )
    else:
        completed = client.post(
            f"/projects/{project_id}/complete",
            json={"from": ["origin"], "description": "done", "worker": "planner"},
        )
    assert completed.status_code == 200, completed.text
    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "more", "creator": "operator"},
    )
    assert reopened.status_code == 200, reopened.text
    successor = _claim(client, project_id, "successor-claim")
    assert successor.status_code == 200, successor.text
    assert successor.headers["X-Rabbit-Execution-Id"] != old_execution

    old_heartbeat = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/heartbeat",
        headers=_identity_headers(old_claim, key="old-heartbeat"),
        json={"worker": "planner"},
    )
    old_release = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/release",
        headers=_identity_headers(old_claim, key="old-release"),
        json={"worker": "planner"},
    )
    assert old_heartbeat.status_code == old_release.status_code == 409
    assert _claim(client, project_id, "old-claim").status_code == 200
    assert _snapshot(client, project_id, old_claim).content == old_snapshot
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (old_execution,)
        ).fetchone()
        events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE execution_id = ? AND type = 'decision.cancelled' "
            "AND payload_json = ?",
            (old_execution, '{"reason":"project_completed"}'),
        ).fetchone()[0]
    assert tuple(execution) == ("cancelled", "project_completed")
    assert events == 1


def test_real_stop_stale_release_and_successor_claim_preserve_successor(client) -> None:
    project_id = _create_project(client, title="stop-successor")
    old_claim = _claim(client, project_id, "stop-old")
    old_execution = old_claim.headers["X-Rabbit-Execution-Id"]
    stopped = client.put(
        f"/projects/{project_id}/status",
        headers={"Idempotency-Key": "actual-stop", "X-Rabbit-Expected-Project-Epoch": "0"},
        json={"status": "stopped"},
    )
    assert stopped.status_code == 200
    cleanup = client.post(
        f"/projects/{project_id}/executions/{old_execution}/events",
        headers=_identity_headers(old_claim, key="observed-cleanup"),
        json={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "host-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "observed stopped",
            },
        },
    )
    assert cleanup.status_code == 200, cleanup.text
    resumed = client.put(
        f"/projects/{project_id}/status",
        headers={"Idempotency-Key": "actual-resume", "X-Rabbit-Expected-Project-Epoch": "1"},
        json={"status": "active"},
    )
    assert resumed.status_code == 200, resumed.text
    successor = _claim(client, project_id, "stop-successor")
    assert successor.status_code == 200, successor.text
    stale_release = client.post(
        f"/projects/{project_id}/decisions/{old_execution}/release",
        headers=_identity_headers(old_claim, key="stale-old-release"),
        json={"worker": "planner"},
    )
    assert stale_release.status_code == 409
    current = client.get(f"/projects/{project_id}").json()["project"]["decide"]
    assert current["worker"] == "planner"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (successor.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "claimed"
