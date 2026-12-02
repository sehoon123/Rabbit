from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import time

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import pytest

from cairn.dispatcher.decision_context import build_decision_context
from cairn.dispatcher.protocol.client import ApiResult, CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.server import db, executions
from cairn.server.app import app
from cairn.server.commands import canonical_request_hash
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
