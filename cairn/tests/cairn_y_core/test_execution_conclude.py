from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import sqlite3
import time

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.dispatcher.decision_context import build_decision_context, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import DecisionContextPackage, SELECTED_DECISION_CONTEXT_POLICY
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.server import db, executions
from cairn.server.app import app
from cairn.server.commands import canonical_request_hash
from cairn.server.services import next_step_id, utcnow
from conftest import (
    configure_authenticated_test_client,
    confirm_test_execution_cleanup,
    rewind_v12_test_fact_schema,
)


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
    step_id, claim = _create_and_claim_step(client, project_id, key, step_description)
    return project_id, step_id, claim


def _create_and_claim_step(client: TestClient, project_id: str, key: str, step_description: str):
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
    return step_id, claim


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


@pytest.mark.parametrize("command", ["conclude", "release"])
@pytest.mark.parametrize("after_heartbeat", [False, True])
def test_terminal_command_rejects_clock_before_authority_tip_without_side_effects(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    after_heartbeat: bool,
) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key=f"{command}-clock-claim-{after_heartbeat}",
    )
    tip = datetime.strptime(
        claim.json()["last_heartbeat_at"], "%Y-%m-%dT%H:%M:%SZ",
    ).replace(tzinfo=timezone.utc)

    def clock_at(value: datetime):
        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return value if tz is None else value.astimezone(tz)

        return FixedClock

    if after_heartbeat:
        with monkeypatch.context() as patch:
            patch.setattr(executions, "datetime", clock_at(tip + timedelta(seconds=1)))
            heartbeat = client.post(
                f"/projects/{project_id}/steps/{step_id}/heartbeat",
                headers=_headers(claim, f"{command}-clock-heartbeat"),
                json={"worker": "executor"},
            )
        assert heartbeat.status_code == 200, heartbeat.text
        tip = datetime.strptime(
            heartbeat.json()["last_heartbeat_at"], "%Y-%m-%dT%H:%M:%SZ",
        ).replace(tzinfo=timezone.utc)

    path = f"/projects/{project_id}/steps/{step_id}/{command}"
    headers = _headers(claim, f"{command}-clock-terminal")
    body = _body() if command == "conclude" else {"worker": "executor"}

    def state() -> tuple:
        with db.get_conn() as conn:
            return (
                tuple(conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq "
                    "FROM projects WHERE id = ?", (project_id,),
                ).fetchone()),
                tuple(conn.execute(
                    "SELECT * FROM executions WHERE execution_id = ?",
                    (claim.headers["X-Rabbit-Execution-Id"],),
                ).fetchone()),
                tuple(conn.execute(
                    "SELECT * FROM steps WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()),
                conn.execute(
                    "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,),
                ).fetchone()[0],
                conn.execute(
                    "SELECT COUNT(*) FROM findings WHERE project_id = ?", (project_id,),
                ).fetchone()[0],
                conn.execute(
                    "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
                ).fetchone()[0],
                conn.execute(
                    "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
                ).fetchone()[0],
            )

    before = state()
    with monkeypatch.context() as patch:
        patch.setattr(executions, "datetime", clock_at(tip - timedelta(seconds=1)))
        rejected = client.post(path, headers=headers, json=body)
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"] == "Execute identity is not current"
    assert state() == before

    with monkeypatch.context() as patch:
        patch.setattr(executions, "datetime", clock_at(tip))
        accepted = client.post(path, headers=headers, json=body)
    replay = client.post(path, headers=headers, json=body)
    assert accepted.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == accepted.json()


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
    payload = json.loads(event["payload_json"])
    assert payload == {
        "step_id": step_id,
        "fact_id": fact["id"],
        "finding_id": result["finding"]["id"],
        "authority_sha256": payload["authority_sha256"],
        "knowledge_revision": 1,
        "planning_revision": 1,
    }
    assert len(payload["authority_sha256"]) == 64
    assert tuple(finding) == ("candidate", fact["id"])
    assert tuple(projection) == ("confirmed", result["finding"]["id"], fact["id"])
    assert receipt["execution_id"] == execution_id and receipt["status_code"] == 200


def test_conclude_links_repeated_findings_before_read_without_changing_receipts(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    receipts = []
    fact_ids = []
    finding_ids = []
    for number in (1, 2):
        if number == 2:
            step_id, claim = _create_and_claim_step(client, project_id, "second-claim", "Read second saved record")
        body = _body(f"Saved record {number}", finding=True)
        body["finding"]["title"] = f"Observation {number}"
        body["finding"]["data"] = {
            "endpoint": "https://archive.example.test/summary", "vulnerability_class": "exposure",
            "permission_condition": "reader", "evidence": [f"record-{number}"],
        }
        path = f"/projects/{project_id}/steps/{step_id}/conclude"
        headers = _headers(claim, f"conclude-{number}")
        response = client.post(path, headers=headers, json=body)
        assert response.status_code == 200, response.text
        receipts.append((path, headers, body, response.content))
        fact_ids.append(response.json()["fact"]["id"])
        finding_ids.append(response.json()["finding"]["id"])
        confirm_test_execution_cleanup(client, project_id, claim)

    # Both membership links are already durable, not assigned by the report GET.
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT f.id, f.fact_id, m.cohort_id FROM findings f JOIN vulnerability_identity_material m "
            "ON m.project_id = f.project_id AND m.finding_id = f.id WHERE f.project_id = ? ORDER BY f.rowid",
            (project_id,),
        ).fetchall()
    assert [(row["id"], row["fact_id"]) for row in rows] == list(zip(finding_ids, fact_ids, strict=True))
    assert len(set(fact_ids)) == len(set(finding_ids)) == 2
    assert rows[0]["cohort_id"] and rows[0]["cohort_id"] == rows[1]["cohort_id"]
    representative, = client.get("/api/vulnerabilities", params={"project_id": project_id}).json()
    assert (representative["finding_id"], representative["fact_id"]) == (finding_ids[0], fact_ids[0])
    assert set(representative["related_fact_ids"]) == set(fact_ids)
    assert {"record-1", "record-2"} <= set(representative["evidence"])
    for path, headers, body, original in receipts:
        replay = client.post(path, headers=headers, json=body)
        assert replay.status_code == 200, replay.text
        assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert replay.content == original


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


def _selected_package(client: TestClient, project_id: str) -> tuple[DecisionIdentity, DecisionContextPackage]:
    claimed = client.post(
        f"/projects/{project_id}/decisions/claim", headers={"Idempotency-Key": "test-decide"},
        json={"worker": "decider", "trigger": "graph_changed"},
    )
    assert claimed.status_code == 200, claimed.text
    identity = DecisionIdentity.from_headers(claimed.headers)
    snapshot = client.get(
        f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot",
        headers=identity.request_headers(),
    )
    assert snapshot.status_code == 200, snapshot.text
    package = derive_decision_context_pin(
        snapshot.content, identity, project_id=project_id,
        project_created_at=claimed.json()["created_at"], policy=SELECTED_DECISION_CONTEXT_POLICY,
    ).model_package()
    return identity, package


@pytest.mark.parametrize(("test_result", "kind"), [
    ("supported", "observation"),
    ("not_observed", "negative_result"),
    ("inconclusive", "observation"),
    ("execution_error", "execution_error"),
])
def test_conclude_commits_classified_test_and_exposes_it_in_decide_package(
    client, test_result: str, kind: str,
) -> None:
    project_id, step_id, claim = _seed_and_claim(client, step_description="Check fixture readiness")
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "test-conclude")
    test = {
        "key": "fixture-ready", "question": "Does the fixture contain READY rows?",
        "method": "Read the fixture rows", "condition_fact_ids": ["origin"],
    }
    body = _body("Fixture readiness check") | {"test_result": test_result, "test": test}
    first = client.post(path, headers=headers, json=body)
    assert first.status_code == 200, first.text
    fact = first.json()["fact"]
    expected_test_fields = {"test_result": test_result, **{f"test_{key}": value for key, value in test.items()}}
    assert {key: fact[key] for key in expected_test_fields} == expected_test_fields
    assert fact["kind"] == kind
    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT kind, test_result, test_key, test_question, test_method, test_condition_fact_ids "
            "FROM facts WHERE project_id = ? AND id = ?", (project_id, fact["id"]),
        ).fetchone()
    assert tuple(stored) == (kind, test_result, test["key"], test["question"], test["method"], '["origin"]')

    replay = client.post(path, headers=headers, json=body)
    assert replay.status_code == 200, replay.text
    assert replay.content == first.content
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    changed = body | {"test": test | {"condition_fact_ids": []}}
    assert client.post(path, headers=headers, json=changed).status_code == 409

    _, package = _selected_package(client, project_id)
    context = json.loads(package.context)
    row = next(row for row in context["facts"] if row["id"] == fact["id"])
    assert {key: row[key] for key in expected_test_fields} == expected_test_fields
    assert row["kind"] == kind
    [summary] = json.loads(package.index)["test_results"]
    assert {key: summary[key] for key in ("test_key", "test_result", "test_question", "test_condition_fact_ids")} == {
        key: expected_test_fields[key] for key in ("test_key", "test_result", "test_question", "test_condition_fact_ids")
    }
    assert summary["fact_id"] == fact["id"]
    assert [row["fact_id"] for row in context["unresolved_failures"]] == (
        [fact["id"]] if test_result == "execution_error" else []
    )


@pytest.mark.parametrize(("column", "replacement"), [
    ("test_result", "inconclusive"), ("test_key", "other-fixture"), ("test_question", "Other question?"),
    ("test_method", "Other method"), ("test_condition_fact_ids", "[]"),
])
def test_fresh_conclude_rejects_rewritten_fact_test_metadata(client, column, replacement):
    project_id, step_id, claim = _seed_and_claim(client)
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "test-metadata")
    body = _body() | {"test_result": "supported", "test": {
        "key": "fixture-ready", "question": "Is the fixture ready?", "condition_fact_ids": ["origin"],
    }}
    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER rewrite_fact_test AFTER INSERT ON facts WHEN NEW.test_result='supported' "
            f"BEGIN UPDATE facts SET {column}='{replacement}' WHERE rowid=NEW.rowid; END"
        )

    rejected = client.post(path, headers=headers, json=body)

    assert rejected.status_code == 409, rejected.text
    with db.get_conn() as conn:
        assert conn.execute("SELECT 1 FROM receipts WHERE submission_key='test-metadata'").fetchone() is None
        assert conn.execute("SELECT 1 FROM facts WHERE producer_execution_id=?", (headers["X-Rabbit-Execution-Id"],)).fetchone() is None
        conn.execute("DROP TRIGGER rewrite_fact_test")
    # The failed terminalization consumed neither the Step, its revisions, nor the key.
    fresh = client.post(path, headers=headers, json=body)
    assert fresh.status_code == 200, fresh.text
    assert fresh.json()["fact"]["id"] == "f001"
    assert fresh.headers["X-Rabbit-Receipt-Replayed"] == "false"
    replay = client.post(path, headers=headers, json=body)
    assert replay.status_code == 200 and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == fresh.content


def test_decide_can_plan_and_conclude_same_test_with_changed_conditions(client) -> None:
    project_id, step_id, claim = _seed_and_claim(client, step_description="Check fixture readiness")
    project_path = f"/projects/{project_id}"
    steps_path = f"{project_path}/steps"
    test = {"key": "fixture-ready", "question": "Does the fixture contain READY rows?", "condition_fact_ids": ["origin"]}
    first_result = client.post(
        f"{steps_path}/{step_id}/conclude", headers=_headers(claim, "check-v1"),
        json=_body("No READY rows in v1") | {"test_result": "not_observed", "test": test},
    )
    assert first_result.status_code == 200, first_result.text
    confirm_test_execution_cleanup(client, project_id, claim)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('fixture-v2', ?, 'The fixture was updated to v2', 'observation', ?)",
            (project_id, utcnow()),
        )

    identity, package = _selected_package(client, project_id)
    [prior] = json.loads(package.index)["test_results"]
    assert (prior["test_key"], prior["test_result"], prior["test_condition_fact_ids"]) == (
        "fixture-ready", "not_observed", ["origin"],
    )
    assert "fixture-v2" in {row["id"] for row in json.loads(package.context)["facts"]}
    applied = client.post(
        f"{project_path}/decisions/{identity.execution_id}/apply",
        headers=identity.request_headers() | {"Idempotency-Key": "plan-retest"},
        json={"basis": identity.basis(), "steps": [{
            "client_key": "retest", "from": ["fixture-v2"], "description": "Check fixture readiness for v2",
        }]},
    )
    assert applied.status_code == 200, applied.text
    retest_id = applied.json()["created_steps"]["retest"]
    retest_claim = client.post(
        f"{steps_path}/{retest_id}/claim", headers={"Idempotency-Key": "retest-claim"},
        json={"worker": "executor"},
    )
    assert retest_claim.status_code == 200, retest_claim.text
    retest_result = client.post(
        f"{steps_path}/{retest_id}/conclude", headers=_headers(retest_claim, "check-v2"),
        json=_body("READY rows were observed in v2") | {
            "test_result": "supported", "test": test | {"condition_fact_ids": ["fixture-v2"]},
        },
    )
    assert retest_result.status_code == 200, retest_result.text
    fact = retest_result.json()["fact"]
    assert (fact["test_key"], fact["test_result"], fact["test_condition_fact_ids"]) == (
        "fixture-ready", "supported", ["fixture-v2"],
    )


def test_conclude_rejects_out_of_project_test_condition_without_committing(client) -> None:
    other_project, _, _ = _seed_and_claim(client, key="other-project")
    project_id, step_id, claim = _seed_and_claim(client)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES ('f999', ?, 'other project only')",
            (other_project,),
        )
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "test-condition-ref")
    test = {"key": "fixture-ready", "question": "Does the fixture contain READY rows?", "condition_fact_ids": ["f999"]}
    body = _body() | {"test_result": "supported", "test": test}
    assert client.post(path, headers=headers, json=body).status_code == 404
    committed = client.post(path, headers=headers, json=body | {"test": test | {"condition_fact_ids": ["origin"]}})
    assert committed.status_code == 200, committed.text
    assert committed.json()["fact"]["id"] == "f001"
    assert committed.headers["X-Rabbit-Receipt-Replayed"] == "false"


def test_v12_migration_rolls_back_and_replays_legacy_conclude_bytes(client, monkeypatch) -> None:
    project_id, step_id, claim = _seed_and_claim(client)
    conclude_path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "v11-conclude")
    first = client.post(conclude_path, headers=headers, json=_body())
    assert first.status_code == 200, first.text
    step = first.json()["step"]
    legacy_fact = {
        "id": "f001", "description": "confirmed result", "producer_step_id": step_id,
        "producer_execution_id": headers["X-Rabbit-Execution-Id"], "kind": "observation",
        "created_at": step["concluded_at"], "source_fact_ids": ["origin"], "artifact_ids": [],
    }
    assert first.content == json.dumps(
        {"fact": legacy_fact, "step": step, "finding": None}, separators=(",", ":"),
    ).encode()
    old_hash = canonical_request_hash(
        method="POST", path=conclude_path, body=_body() | {"finding": None},
        identity={"execution_id": headers["X-Rabbit-Execution-Id"], "project_epoch": 0, "generation": 1},
        expected_planning_revision=None,
    )
    path = db._db_path
    assert path is not None
    facts_query = "SELECT * FROM facts ORDER BY id"
    receipt_query = "SELECT * FROM receipts WHERE path = ?"
    schema_query = "SELECT sql FROM sqlite_master WHERE name = 'facts'"
    with db.get_conn() as conn:
        rewind_v12_test_fact_schema(conn)
        legacy_rows = [tuple(row) for row in conn.execute(facts_query)]
        legacy_schema = conn.execute(schema_query).fetchone()[0]
        receipt = conn.execute(receipt_query, (conclude_path,)).fetchone()
        assert receipt["request_hash"] == old_hash

    monkeypatch.setattr(db, "_db_path", None)
    with pytest.raises(db.SchemaMigrationError, match="migration 12 is pending"):
        db.configure(path)
    original = db._execute_v12_migration

    def fail_after_ddl(conn: sqlite3.Connection) -> None:
        original(conn)
        assert conn.execute("SELECT test_key FROM facts WHERE id = 'f001'").fetchone()[0] is None
        raise RuntimeError("injected failure after V12 DDL")

    with monkeypatch.context() as patch:
        patch.setattr(db, "_execute_v12_migration", fail_after_ddl)
        with pytest.raises(RuntimeError, match="after V12 DDL"):
            db.migrate(path)
    assert db._db_path is None
    with sqlite3.connect(path) as conn:
        assert conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone() == (11,)
        assert conn.execute(schema_query).fetchone() == (legacy_schema,)
        assert conn.execute(facts_query).fetchall() == legacy_rows

    assert db.migrate(path) is True
    assert db.migrate(path) is False
    with db.get_conn() as conn:
        assert [tuple(row) for row in conn.execute(facts_query)] == [row + (None,) * 5 for row in legacy_rows]
        assert conn.execute(receipt_query, (conclude_path,)).fetchone() == receipt
    replay = client.post(conclude_path, headers=headers, json=_body())
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content


def test_pre_cutover_conclude_replays_legacy_finding_fact_id(client) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key="legacy-finding-fact-claim",
    )
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    key = "legacy-finding-fact-conclude"
    modern_body = _body(finding=True)
    first = client.post(path, headers=_headers(claim, key), json=modern_body)
    assert first.status_code == 200, first.text
    legacy_body = json.loads(json.dumps(modern_body))
    legacy_body["finding"]["fact_id"] = "origin"
    legacy_hash = canonical_request_hash(
        method="POST",
        path=path,
        body=legacy_body,
        identity={
            "execution_id": claim.headers["X-Rabbit-Execution-Id"],
            "project_epoch": int(claim.headers["X-Rabbit-Project-Epoch"]),
            "generation": int(claim.headers["X-Rabbit-Generation"]),
        },
        expected_planning_revision=None,
    )

    with db.get_conn() as conn:
        terminal = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND execution_id = ? AND type = 'step.finished'",
            (project_id, claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()
        payload = json.loads(terminal["payload_json"])
        legacy_payload = {
            field: payload[field]
            for field in ("step_id", "fact_id", "finding_id")
        }
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(legacy_payload, separators=(",", ":"), sort_keys=True),
                project_id,
                terminal["event_seq"],
            ),
        )
        conn.execute(
            "UPDATE receipts SET request_hash = ? WHERE project_id = ? "
            "AND execution_id = ? AND path = ? AND submission_key = ?",
            (
                legacy_hash,
                project_id,
                claim.headers["X-Rabbit-Execution-Id"],
                path,
                key,
            ),
        )
        conn.execute(
            "UPDATE projects SET authority_commitment_cutover_event_seq = event_seq, "
            "authority_commitment_cutover_status = status, "
            "authority_commitment_cutover_project_epoch = project_epoch WHERE id = ?",
            (project_id,),
        )

    replay = client.post(path, headers=_headers(claim, key), json=legacy_body)
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()
    assert replay.json()["finding"]["fact_id"] == replay.json()["fact"]["id"]
    assert replay.json()["finding"]["fact_id"] != "origin"


def test_conclude_after_heartbeat_replays_with_chain_tip_lease(client) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key="conclude-heartbeat-claim",
    )
    time.sleep(1.05)
    heartbeat = client.post(
        f"/projects/{project_id}/intents/{step_id}/heartbeat",
        headers=_headers(claim, "conclude-heartbeat"),
        json={"worker": "executor"},
    )
    assert heartbeat.status_code == 200, heartbeat.text
    assert (
        heartbeat.headers["X-Rabbit-Lease-Expires-At"]
        != claim.headers["X-Rabbit-Lease-Expires-At"]
    )

    path = f"/projects/{project_id}/intents/{step_id}/conclude"
    headers = _headers(claim, "conclude-after-heartbeat")
    body = _body(finding=True)
    first = client.post(path, headers=headers, json=body)
    replay = client.post(path, headers=headers, json=body)

    assert first.status_code == replay.status_code == 200
    assert first.headers["X-Rabbit-Lease-Expires-At"] == (
        heartbeat.headers["X-Rabbit-Lease-Expires-At"]
    )
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()


def test_conclude_rejects_unanchored_claim_and_mismatched_live_heartbeat(client) -> None:
    for damage in ("claim_authority", "last_heartbeat"):
        project_id, step_id, claim = _seed_and_claim(
            client, key=f"conclude-live-authority-{damage}",
        )
        execution_id = claim.headers["X-Rabbit-Execution-Id"]
        with db.get_conn() as conn:
            if damage == "claim_authority":
                event = conn.execute(
                    "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                    "AND execution_id = ? AND type = 'execution.claimed'",
                    (project_id, execution_id),
                ).fetchone()
                payload = json.loads(event["payload_json"])
                payload.pop("authority_sha256")
                conn.execute(
                    "UPDATE events SET payload_json = ? "
                    "WHERE project_id = ? AND event_seq = ?",
                    (
                        json.dumps(payload, separators=(",", ":"), sort_keys=True),
                        project_id,
                        event["event_seq"],
                    ),
                )
            else:
                conn.execute(
                    "UPDATE steps SET last_heartbeat_at = '2000-01-01T00:00:00Z' "
                    "WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                )

        concluded = client.post(
            f"/projects/{project_id}/steps/{step_id}/conclude",
            headers=_headers(claim, f"conclude-live-authority-write-{damage}"),
            json=_body(finding=True),
        )
        assert concluded.status_code == 409
        with db.get_conn() as conn:
            execution = conn.execute(
                "SELECT status FROM executions WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
            fact_count = conn.execute(
                "SELECT COUNT(*) FROM facts WHERE project_id = ? "
                "AND producer_execution_id = ?",
                (project_id, execution_id),
            ).fetchone()[0]
        assert execution["status"] == "claimed"
        assert fact_count == 0


def test_conclude_replay_allows_report_enrichment_projection(client) -> None:
    from cairn.server.report_agent_service import _apply_enrichments

    project_id, step_id, claim = _seed_and_claim(
        client, key="conclude-enrichment-claim",
    )
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, "conclude-enrichment")
    body = _body(finding=True)
    first = client.post(path, headers=headers, json=body)
    assert first.status_code == 200, first.text
    finding_id = first.json()["finding"]["id"]

    _apply_enrichments(project_id, [{
        "finding_id": finding_id,
        "title": "report title",
        "description": "report description",
        "evidence_status": "complete",
    }])
    replay = client.post(path, headers=headers, json=body)

    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.json() == first.json()
    with db.get_conn() as conn:
        data = json.loads(conn.execute(
            "SELECT data_json FROM findings WHERE project_id = ? AND id = ?",
            (project_id, finding_id),
        ).fetchone()[0])
    assert data["report_enrichment"]["title"] == "report title"


@pytest.mark.parametrize(
    "damage",
    ["receipt_revision", "finding_boolean", "finding_list", "terminal_authority"],
)
def test_conclude_replay_rejects_committed_evidence_damage(
    client,
    damage: str,
) -> None:
    project_id, step_id, claim = _seed_and_claim(
        client, key=f"conclude-damage-{damage}-claim",
    )
    path = f"/projects/{project_id}/steps/{step_id}/conclude"
    headers = _headers(claim, f"conclude-damage-{damage}")
    body = _body(finding=True)
    body["finding"]["data"] = {"value": 1}
    first = client.post(path, headers=headers, json=body)
    assert first.status_code == 200, first.text

    with db.get_conn() as conn:
        if damage == "receipt_revision":
            stored = conn.execute(
                "SELECT response_meta_json FROM receipts WHERE execution_id = ? "
                "AND path = ?",
                (claim.headers["X-Rabbit-Execution-Id"], path),
            ).fetchone()
            metadata = json.loads(stored["response_meta_json"])
            metadata["knowledge_revision"] -= 1
            conn.execute(
                "UPDATE receipts SET response_meta_json = ? "
                "WHERE execution_id = ? AND path = ?",
                (
                    json.dumps(metadata, separators=(",", ":"), sort_keys=True),
                    claim.headers["X-Rabbit-Execution-Id"],
                    path,
                ),
            )
        elif damage in {"finding_boolean", "finding_list"}:
            conn.execute(
                "UPDATE findings SET data_json = ? WHERE project_id = ? AND id = ?",
                (
                    json.dumps({"value": True})
                    if damage == "finding_boolean" else "[]",
                    project_id,
                    first.json()["finding"]["id"],
                ),
            )
        else:
            event = conn.execute(
                "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                "AND type = 'step.finished'",
                (project_id,),
            ).fetchone()
            payload = json.loads(event["payload_json"])
            payload.pop("authority_sha256")
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? "
                "AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":"), sort_keys=True),
                    project_id,
                    event["event_seq"],
                ),
            )

    replay = client.post(path, headers=headers, json=body)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Execute identity is not current"


@pytest.mark.parametrize("test_metadata", [{}, {
    "test_result": "inconclusive", "test": {
        "key": "fixture-ready", "question": "Does the fixture contain READY rows?", "condition_fact_ids": ["origin"],
    },
}])
def test_client_malformed_success_recovers_once_with_same_commit_key(client, monkeypatch, test_metadata) -> None:
    project_id, step_id, claim = _seed_and_claim(client, key="loss-claim")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://unused", internal_token="unused")
    calls: list[dict[str, str]] = []

    def request(_method, path, *, json, headers):
        calls.append(dict(headers))
        assert json == _body("response was lost") | test_metadata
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
        **test_metadata,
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
            json=_body(finding=True) | {"test_result": "supported", "test": {
                "key": "fixture-ready", "question": "Does the fixture contain READY rows?",
                "condition_fact_ids": ["origin"],
            }},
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
        assert conn.execute("SELECT COUNT(*) FROM vulnerability_identity_material WHERE project_id = ?", (project_id,)).fetchone()[0] == 0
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
