from __future__ import annotations

import json

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.dispatcher.decision_context import build_decision_context
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.server import db
from cairn.server.app import app
from cairn.server.services import next_step_id, utcnow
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


def _seed_and_claim(
    client: TestClient, *, key: str = "conclude-claim", step_description: str = "inspect",
):
    project = client.post(
        "/projects",
        headers={"Idempotency-Key": f"{key}-project"},
        json={"title": "conclude", "origin": "start", "goal": "finish"},
    )
    assert project.status_code == 201, project.text
    project_id = project.json()["project"]["id"]
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES (?, ?, ?, 'decider', ?)",
            (step_id, project_id, step_description, utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    return project_id, step_id, claim


def _headers(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def _body(description: str = "confirmed result", *, finding: bool = False) -> dict:
    body = {"worker": "executor", "description": description}
    if finding:
        body["finding"] = {
            "title": "candidate issue",
            "description": "bounded evidence",
            "severity": "high",
            "kind": "security_vulnerability",
            "data": {"proof": "packet-1"},
        }
    return body


def test_conclude_commits_provenance_revisions_event_projection_and_receipt(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    path = f"/projects/{project_id}/steps/{step_id}/conclude"

    response = client.post(
        path,
        headers=_headers(claim, "conclude-success"),
        json=_body(finding=True),
    )

    assert response.status_code == 200, response.text
    assert response.headers["X-Rabbit-Execution-Id"] == claim.headers["X-Rabbit-Execution-Id"]
    assert response.headers["X-Rabbit-Project-Epoch"] == "0"
    assert response.headers["X-Rabbit-Generation"] == "1"
    assert response.headers["X-Rabbit-Lease-Expires-At"] == claim.headers["X-Rabbit-Lease-Expires-At"]
    assert response.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert response.headers["X-Rabbit-Planning-Revision"] == "1"
    assert response.headers["X-Rabbit-Event-Seq"] == "2"
    assert response.headers["X-Rabbit-Receipt-Replayed"] == "false"
    result = response.json()
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    with db.get_conn() as conn:
        fact = conn.execute(
            "SELECT * FROM facts WHERE project_id = ? AND id = ?",
            (project_id, result["fact"]["id"]),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, to_fact_id, active_execution_id, concluded_at, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, finished_at, cleanup_confirmed, revoked_at FROM executions "
            "WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        project = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        event = conn.execute(
            "SELECT * FROM events WHERE project_id = ? AND event_seq = 2", (project_id,)
        ).fetchone()
        finding = conn.execute(
            "SELECT verification_status, fact_id FROM findings WHERE project_id = ?",
            (project_id,),
        ).fetchone()
        projection = conn.execute(
            "SELECT status, finding_id, fact_id FROM vulnerabilities WHERE project_id = ?",
            (project_id,),
        ).fetchone()
        receipt = conn.execute(
            "SELECT * FROM receipts WHERE project_id = ? AND path = ?", (project_id, path)
        ).fetchone()

    assert (fact["producer_step_id"], fact["producer_execution_id"], fact["kind"]) == (
        step_id,
        execution_id,
        "observation",
    )
    assert fact["created_at"]
    assert tuple(step)[:3] == (1, fact["id"], None)
    assert step["concluded_at"] and step["reconciliation_required"] == 0
    assert tuple(execution)[:3] == ("succeeded", execution["finished_at"], 0)
    assert execution["finished_at"] and execution["revoked_at"] is None
    assert tuple(project) == (1, 1, 2)
    assert event["type"] == "step.finished" and event["execution_id"] == execution_id
    assert json.loads(event["payload_json"]) == {
        "step_id": step_id,
        "fact_id": fact["id"],
        "finding_id": result["finding"]["id"],
    }
    assert tuple(finding) == ("candidate", fact["id"])
    assert tuple(projection) == ("confirmed", result["finding"]["id"], fact["id"])
    assert receipt["execution_id"] == execution_id and receipt["status_code"] == 200


def test_same_key_replays_original_and_changed_body_or_new_key_conflicts(client) -> None:
    step_description = (
        "fixture-v2.csv를 열어 읽고 status가 READY인 행을 센다. "
        "한 개 이상이면 기대를 확인하고, 전체를 읽어 0개면 이 버전에 한해 반박한다. "
        "끝까지 읽지 못하면 미결정이다. 개수나 읽기를 막는 문제가 확인되면 중단한다."
    )
    result_description = (
        "fixture-v2.csv의 헤더에서 status 열을 확인했다. "
        "execution_timeout으로 데이터 행을 끝까지 읽지 못했다. "
        "기대한 READY 행의 개수는 미검증이고, 이 버전에 READY 행이 있는지는 미결정이다."
    )
    project_id, step_id, claim = _seed_and_claim(
        client, key="replay-claim", step_description=step_description,
    )
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "stable-commit-key")
    body = _body(result_description)

    first = client.post(path, headers=headers, json=body)
    replay = client.post(path, headers=headers, json=body)
    changed = client.post(path, headers=headers, json=_body("changed"))
    new_key = client.post(
        path,
        headers=headers | {"Idempotency-Key": "replacement-key"},
        json=body,
    )

    assert first.status_code == replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    for name in (
        "X-Rabbit-Execution-Id",
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Generation",
        "X-Rabbit-Lease-Expires-At",
        "X-Rabbit-Knowledge-Revision",
        "X-Rabbit-Planning-Revision",
        "X-Rabbit-Event-Seq",
    ):
        assert replay.headers[name] == first.headers[name]
    assert changed.status_code == new_key.status_code == 409
    assert claim.headers["X-Rabbit-Execution-Id"] not in changed.text
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 1

    decision = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "decide-after-replayed-conclude"},
        json={"worker": "decider", "trigger": "graph_changed"},
    )
    assert decision.status_code == 200, decision.text
    identity = DecisionIdentity.from_headers(decision.headers)
    snapshot = client.get(
        f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot",
        headers=identity.request_headers(),
    )
    assert snapshot.status_code == 200, snapshot.text
    context = build_decision_context(
        snapshot.content, identity, project_id=project_id,
        project_created_at=decision.json()["created_at"],
    )
    fact_id = first.json()["fact"]["id"]
    fact = next(fact for fact in context.graph.facts if fact.id == fact_id)
    step = next(step for step in context.graph.steps if step.id == step_id)
    assert fact.description == result_description
    assert fact.producer_step_id == step_id
    assert step.description == step_description
    assert step.to == fact_id
    assert all(step_id not in group.step_ids for group in context.focus.open_steps_by_goal)


def test_client_malformed_success_recovers_once_with_same_commit_key(client, monkeypatch) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="loss-claim")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://unused", internal_token="unused")
    calls: list[dict[str, str]] = []

    def request(_method, path, *, json, headers):
        calls.append(dict(headers))
        committed = client.post(path, headers=headers, json=json)
        data = committed.json()
        if len(calls) == 1:
            return ApiResult(
                committed.status_code,
                None,
                "{broken",
                committed.headers,
                uncertain=True,
            )
        return ApiResult(committed.status_code, data, committed.text, committed.headers)

    monkeypatch.setattr(protocol, "_request_json", request)
    result = protocol.conclude_step(
        project_id,
        step_id,
        "executor",
        "response was lost",
        identity,
        "durable-commit-key",
    )

    assert result.ok
    assert len(calls) == 2
    assert [call["Idempotency-Key"] for call in calls] == [
        "durable-commit-key",
        "durable-commit-key",
    ]
    assert result.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 1


def test_stale_execution_cannot_write_over_seeded_successor_or_counters(client) -> None:
    project_id, step_id, first = _seed_and_claim(client, key="stale-conclude-claim")
    first_id = first.headers["X-Rabbit-Execution-Id"]
    successor_id = "00000000-0000-4000-8000-000000000099"
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'expired', finished_at = ?, revoked_at = ? "
            "WHERE execution_id = ?",
            (now, now, first_id),
        )
        conn.execute(
            "INSERT INTO executions "
            "(execution_id, project_id, kind, step_id, worker, owner_actor, project_epoch, "
            "generation, status, lease_expires_at, cleanup_confirmed) "
            "VALUES (?, ?, 'execute', ?, 'executor', 'service:dispatcher', 0, 2, "
            "'claimed', '2099-01-01T00:00:00Z', 0)",
            (successor_id, project_id, step_id),
        )
        conn.execute(
            "UPDATE steps SET generation = 2, active_execution_id = ?, worker = 'executor' "
            "WHERE project_id = ? AND id = ?",
            (successor_id, project_id, step_id),
        )
        before = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())

    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_headers(first, "stale-conclude"),
        json=_body(),
    )

    assert response.status_code == 409
    assert successor_id not in response.text
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, active_execution_id, to_fact_id FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        successor = conn.execute(
            "SELECT status, revoked_at FROM executions WHERE execution_id = ?", (successor_id,)
        ).fetchone()
        after = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
        produced = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0]
    assert tuple(step) == (2, successor_id, None)
    assert tuple(successor) == ("claimed", None)
    assert after == before
    assert produced == 0


@pytest.mark.parametrize("resource", ["steps", "intents"])
def test_conclude_aliases_share_strict_transition(client, resource: str) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key=f"alias-{resource}-claim")
    response = client.post(
        f"/projects/{project_id}/{resource}/{step_id}/conclude",
        headers=_headers(claim, f"alias-{resource}-conclude"),
        json=_body(),
    )

    assert response.status_code == 200, response.text
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        event = conn.execute(
            "SELECT type FROM events WHERE project_id = ? ORDER BY event_seq DESC LIMIT 1",
            (project_id,),
        ).fetchone()
    assert execution["status"] == "succeeded"
    assert event["type"] == "step.finished"


def test_conclude_receipt_then_failure_rolls_back_every_write(client, monkeypatch) -> None:
    from cairn.server.routers import steps

    project_id, step_id, claim = _seed_and_claim(client, key="rollback-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    original = steps.record_receipt

    def fail_after_insert(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected conclude receipt failure")

    monkeypatch.setattr(steps, "record_receipt", fail_after_insert)
    with pytest.raises(RuntimeError, match="injected conclude receipt failure"):
        client.post(
            f"/projects/{project_id}/steps/{step_id}/conclude",
            headers=_headers(claim, "rollback-conclude"),
            json=_body(finding=True),
        )

    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT to_fact_id, active_execution_id, concluded_at FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, finished_at FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        project = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM findings WHERE project_id = ?", (project_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM vulnerabilities WHERE project_id = ?", (project_id,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events WHERE type = 'step.finished'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM receipts WHERE path LIKE '%/conclude'").fetchone()[0] == 0
    assert tuple(step) == (None, execution_id, None)
    assert tuple(execution) == ("claimed", None)
    assert tuple(project) == (0, 0, 1)


def test_conclude_rejects_non_host_actor_before_receipt_disclosure(client) -> None:
    from cairn.server.routers import steps

    project_id, step_id, claim = _seed_and_claim(client, key="non-host-claim")

    def session_actor(request: Request) -> None:
        request.state.actor_id = "user:test"
        request.state.auth_kind = "session"

    test_app = FastAPI()
    test_app.include_router(steps.router, dependencies=[Depends(session_actor)])
    response = TestClient(test_app).post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_headers(claim, "non-host-conclude"),
        json=_body(),
    )

    assert response.status_code == 403
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 0


def test_conclude_requires_all_headers_and_rejects_malformed_identity(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="required-headers-claim")
    path = f"/projects/{project_id}/steps/{step_id}/conclude"

    assert client.post(path, json=_body()).status_code == 422
    malformed = client.post(
        path,
        headers=_headers(claim, "malformed-conclude") | {"X-Rabbit-Generation": "bad"},
        json=_body(),
    )
    unknown_identity = client.post(
        path,
        headers=_headers(claim, "body-identity"),
        json=_body() | {"execution_id": claim.headers["X-Rabbit-Execution-Id"]},
    )

    assert malformed.status_code == unknown_identity.status_code == 422
