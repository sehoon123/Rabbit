from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json

from fastapi.testclient import TestClient
import pytest

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.server import db
from cairn.server.app import app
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


def _project(client: TestClient, suffix: str = "main") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": f"project-{suffix}"},
        json={"title": suffix, "origin": "origin evidence", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _claim(client: TestClient, project_id: str, suffix: str = "main"):
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    assert step.status_code == 201, step.text
    step_id = step.json()["id"]
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": f"claim-{suffix}"},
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


def _publish(
    client: TestClient,
    project_id: str,
    step_id: str,
    claim,
    key: str,
    *,
    description: str = "live observation",
    kind: str = "observation",
    sources: list[str] | None = None,
    artifacts: list[str] | None = None,
):
    return client.post(
        f"/projects/{project_id}/steps/{step_id}/facts",
        headers=_headers(claim, key),
        json={
            "description": description,
            "kind": kind,
            "source_fact_ids": sources or [],
            "artifact_ids": artifacts or [],
        },
    )


def test_publish_fact_provenance_relations_projection_and_revisions(client: TestClient) -> None:
    project_id = _project(client)
    step_id, claim = _claim(client, project_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('seed-b', ?, 'b', 'observation', ?), ('seed-a', ?, 'a', 'observation', ?)",
            (project_id, now, project_id, now),
        )
        for artifact_id, owner in (("artifact-b", execution_id), ("artifact-a", None)):
            conn.execute(
                "INSERT INTO artifacts (artifact_id, project_id, execution_id, kind, media_type, "
                "byte_length, sha256, content, redaction, created_at) "
                "VALUES (?, ?, ?, 'tool_output', 'text/plain', 1, ?, X'78', 'none', ?)",
                (artifact_id, project_id, owner, "0" * 64, now),
            )

    response = _publish(
        client,
        project_id,
        step_id,
        claim,
        "publish-relations",
        kind="inference",
        sources=["seed-b", "seed-a"],
        artifacts=["artifact-b", "artifact-a"],
    )

    assert response.status_code == 200, response.text
    fact = response.json()
    assert fact == {
        "id": "f001",
        "description": "live observation",
        "producer_step_id": step_id,
        "producer_execution_id": execution_id,
        "kind": "inference",
        "created_at": fact["created_at"],
        "source_fact_ids": ["seed-a", "seed-b"],
        "artifact_ids": ["artifact-a", "artifact-b"],
    }
    assert response.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert response.headers["X-Rabbit-Planning-Revision"] == "1"
    assert response.headers["X-Rabbit-Event-Seq"] == "3"
    detail = client.get(f"/projects/{project_id}").json()
    assert next(item for item in detail["facts"] if item["id"] == fact["id"]) == fact
    step = next(item for item in detail["steps"] if item["id"] == step_id)
    assert step["to"] is None and step["concluded_at"] is None
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        event = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND type = 'fact.published'",
            (project_id,),
        ).fetchone()
    assert execution["status"] == "claimed"
    payload = json.loads(event["payload_json"])
    assert payload["source_fact_ids"]["total_count"] == 2
    assert payload["artifact_ids"]["sample"] == ["artifact-a", "artifact-b"]
    assert "content" not in event["payload_json"]


def test_publish_empty_relations_replay_concurrency_changed_body_and_finish(client: TestClient) -> None:
    project_id = _project(client, "replay")
    step_id, claim = _claim(client, project_id, "replay")
    path = f"/projects/{project_id}/steps/{step_id}/facts"
    headers = _headers(claim, "same-publish")
    body = {
        "description": "one fact",
        "kind": "negative_result",
        "source_fact_ids": [],
        "artifact_ids": [],
    }

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _: client.post(path, headers=headers, json=body), range(2)))
    assert [response.status_code for response in responses] == [200, 200]
    assert responses[0].json() == responses[1].json()
    assert {response.headers["X-Rabbit-Receipt-Replayed"] for response in responses} == {"false", "true"}
    fact_id = responses[0].json()["id"]
    changed = client.post(path, headers=headers, json=body | {"description": "changed"})
    assert changed.status_code == 409

    finish = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, "finish-existing"),
        json={"outcome_fact_id": fact_id},
    )
    replay = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, "finish-existing"),
        json={"outcome_fact_id": fact_id},
    )
    publish_replay = client.post(path, headers=headers, json=body)
    assert finish.status_code == replay.status_code == publish_replay.status_code == 200
    assert finish.json() == replay.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert publish_replay.json()["id"] == fact_id
    assert publish_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert finish.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert finish.headers["X-Rabbit-Planning-Revision"] == "2"
    assert finish.headers["X-Rabbit-Event-Seq"] == "4"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM fact_sources WHERE project_id = ? AND fact_id = ?",
            (project_id, fact_id),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM fact_artifacts WHERE project_id = ? AND fact_id = ?",
            (project_id, fact_id),
        ).fetchone()[0] == 0
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert tuple(execution) == ("succeeded", 0)


@pytest.mark.parametrize("variant", ["origin", "other_step", "other_execution", "missing"])
def test_finish_rejects_unowned_fact_variants(client: TestClient, variant: str) -> None:
    project_id = _project(client, variant)
    step_id, claim = _claim(client, project_id, variant)
    if variant == "origin":
        fact_id = "origin"
    elif variant == "missing":
        fact_id = "missing"
    else:
        other_step, other_claim = _claim(client, project_id, f"{variant}-other")
        published = _publish(
            client, project_id, other_step, other_claim, f"publish-{variant}",
        )
        assert published.status_code == 200
        fact_id = published.json()["id"]
        if variant == "other_execution":
            with db.get_conn() as conn:
                conn.execute(
                    "UPDATE facts SET producer_step_id = ? WHERE project_id = ? AND id = ?",
                    (step_id, project_id, fact_id),
                )
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, f"finish-{variant}"),
        json={"outcome_fact_id": fact_id},
    )
    assert response.status_code in ({404} if variant == "missing" else {409})


def test_publish_rejects_bad_sources_artifacts_identity_and_other_execution(client: TestClient) -> None:
    project_id = _project(client, "reject")
    other_project = _project(client, "cross")
    step_id, claim = _claim(client, project_id, "reject")
    other_step, other_claim = _claim(client, project_id, "artifact-owner")
    now = utcnow()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('foreign-fact', ?, 'foreign', 'observation', ?)",
            (other_project, now),
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, execution_id, kind, media_type, "
            "byte_length, sha256, content, redaction, created_at) "
            "VALUES ('other-artifact', ?, ?, 'tool_output', 'text/plain', 0, ?, X'', 'none', ?), "
            "('cross-artifact', ?, NULL, 'tool_output', 'text/plain', 0, ?, X'', 'none', ?)",
            (
                project_id,
                other_claim.headers["X-Rabbit-Execution-Id"],
                "0" * 64,
                now,
                other_project,
                "1" * 64,
                now,
            ),
        )
    cases = [
        ({"sources": ["missing"]}, 404),
        ({"sources": ["foreign-fact"]}, 404),
        ({"sources": ["origin"], "artifacts": ["missing"]}, 404),
        ({"artifacts": ["cross-artifact"]}, 404),
        ({"artifacts": ["other-artifact"]}, 409),
    ]
    for index, (kwargs, expected) in enumerate(cases):
        response = _publish(
            client, project_id, step_id, claim, f"reject-{index}", **kwargs,
        )
        assert response.status_code == expected, response.text
    wrong = _publish(client, project_id, step_id, other_claim, "wrong-tuple")
    assert wrong.status_code == 409
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )
    stale = _publish(client, project_id, step_id, claim, "stale-lease")
    assert stale.status_code == 409


def test_publish_transaction_rollback_and_corrupt_receipt_fail_closed(
    client: TestClient, monkeypatch,
) -> None:
    from cairn.server import executions

    project_id = _project(client, "rollback")
    step_id, claim = _claim(client, project_id, "rollback")
    original = executions.record_receipt

    def fail_after_insert(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected receipt failure")

    monkeypatch.setattr(executions, "record_receipt", fail_after_insert)
    with pytest.raises(RuntimeError, match="injected receipt failure"):
        _publish(client, project_id, step_id, claim, "rollback-publish", sources=["origin"])
    monkeypatch.setattr(executions, "record_receipt", original)
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM events WHERE type = 'fact.published'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM receipts WHERE path LIKE '%/facts'").fetchone()[0] == 0
        assert tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()) == (0, 1, 2)

    accepted = _publish(client, project_id, step_id, claim, "corrupt-publish", sources=["origin"])
    assert accepted.status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE receipts SET response_meta_json = json_set(response_meta_json, '$.event_seq', 999) "
            "WHERE project_id = ? AND submission_key = 'corrupt-publish'",
            (project_id,),
        )
    replay = _publish(client, project_id, step_id, claim, "corrupt-publish", sources=["origin"])
    assert replay.status_code == 409


def test_finish_transaction_rollback_and_corrupt_receipt_fail_closed(
    client: TestClient, monkeypatch,
) -> None:
    from cairn.server import executions

    project_id = _project(client, "finish-rollback")
    step_id, claim = _claim(client, project_id, "finish-rollback")
    published = _publish(client, project_id, step_id, claim, "finish-rollback-publish")
    assert published.status_code == 200
    fact_id = published.json()["id"]
    original = executions.record_receipt

    def fail_after_insert(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected finish receipt failure")

    monkeypatch.setattr(executions, "record_receipt", fail_after_insert)
    with pytest.raises(RuntimeError, match="injected finish receipt failure"):
        client.post(
            f"/projects/{project_id}/steps/{step_id}/finish",
            headers=_headers(claim, "finish-rollback-key"),
            json={"outcome_fact_id": fact_id},
        )
    monkeypatch.setattr(executions, "record_receipt", original)
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT to_fact_id, active_execution_id, concluded_at FROM steps "
            "WHERE project_id = ? AND id = ?", (project_id, step_id),
        ).fetchone()
        execution = conn.execute(
            "SELECT status, finished_at FROM executions WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
        assert tuple(step) == (None, claim.headers["X-Rabbit-Execution-Id"], None)
        assert tuple(execution) == ("claimed", None)
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.finished'",
            (project_id,),
        ).fetchone()[0] == 0

    accepted = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, "finish-corrupt-key"),
        json={"outcome_fact_id": fact_id},
    )
    assert accepted.status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE receipts SET response_body_json = json_set(response_body_json, '$.to', 'origin') "
            "WHERE project_id = ? AND submission_key = 'finish-corrupt-key'",
            (project_id,),
        )
    replay = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, "finish-corrupt-key"),
        json={"outcome_fact_id": fact_id},
    )
    assert replay.status_code == 409


def test_publish_request_bounds_and_strict_shape(client: TestClient) -> None:
    project_id = _project(client, "bounds")
    step_id, claim = _claim(client, project_id, "bounds")
    path = f"/projects/{project_id}/steps/{step_id}/facts"
    headers = _headers(claim, "bounds-key")
    base = {
        "description": "ok",
        "kind": "observation",
        "source_fact_ids": [],
        "artifact_ids": [],
    }
    assert client.post(path, headers=headers, json=base | {"extra": True}).status_code == 422
    assert client.post(
        path, headers=headers | {"Idempotency-Key": "bounds-utf8"},
        json=base | {"description": "é" * (8 * 1024 + 1)},
    ).status_code == 422
    assert client.post(
        path, headers=headers | {"Idempotency-Key": "bounds-duplicate"},
        json=base | {"source_fact_ids": ["origin", "origin"]},
    ).status_code == 422
    assert client.post(
        path, headers=headers | {"Idempotency-Key": "bounds-count"},
        json=base | {"source_fact_ids": [f"f-{index}" for index in range(65)]},
    ).status_code == 422


def test_conclude_compatibility_copies_step_sources_once(client: TestClient) -> None:
    project_id = _project(client, "conclude")
    step_id, claim = _claim(client, project_id, "conclude")
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_headers(claim, "compat-conclude"),
        json={"worker": "executor", "description": "terminal fact"},
    )
    assert response.status_code == 200, response.text
    fact = response.json()["fact"]
    assert fact["source_fact_ids"] == ["origin"]
    assert fact["producer_step_id"] == step_id
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM fact_sources WHERE project_id = ? AND fact_id = ?",
            (project_id, fact["id"]),
        ).fetchone()[0] == 1


def test_live_fact_during_decision_leaves_knowledge_pending_after_atomic_apply(
    client: TestClient,
) -> None:
    project_id = _project(client, "decision")
    step_id, execute_claim = _claim(client, project_id, "decision")
    decision = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "decision-claim"},
        json={"worker": "decider", "trigger": "test"},
    )
    assert decision.status_code == 200, decision.text
    published = _publish(
        client, project_id, step_id, execute_claim, "decision-live-fact",
    )
    assert published.status_code == 200, published.text
    decision_headers = {
        "Idempotency-Key": "decision-apply",
        "X-Rabbit-Execution-Id": decision.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": decision.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": decision.headers["X-Rabbit-Generation"],
    }
    applied = client.post(
        f"/projects/{project_id}/decisions/{decision.headers['X-Rabbit-Execution-Id']}/apply",
        headers=decision_headers,
        json={
            "basis": {
                "snapshot_sha256": decision.headers["X-Rabbit-Snapshot-SHA256"],
                "knowledge_revision": int(decision.headers["X-Rabbit-Knowledge-Revision"]),
                "planning_revision": int(decision.headers["X-Rabbit-Planning-Revision"]),
                "event_seq": int(decision.headers["X-Rabbit-Event-Seq"]),
            },
            "steps": [],
            "step_updates": [],
            "sub_goals": [],
            "completion": None,
            "no_op": {"kind": "work_remains"},
        },
    )
    assert applied.status_code == 200, applied.text
    commit = applied.json()
    assert commit["knowledge_revision"] == 1
    assert commit["acknowledged_knowledge_revision"] == 0
    summaries = client.get("/projects").json()
    summary = next(item for item in summaries if item["id"] == project_id)
    assert summary["knowledge_revision"] == 1
    assert summary["acknowledged_knowledge_revision"] == 0
    assert summary["decision_event_pending"] is True


def test_client_publish_retries_5xx_but_not_definitive_4xx(
    client: TestClient, monkeypatch,
) -> None:
    project_id = _project(client, "protocol-status")
    step_id, claim = _claim(client, project_id, "protocol-status")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://unused", internal_token="unused")
    calls = 0

    def retry_request(_method, path, *, json, headers):
        nonlocal calls
        calls += 1
        if calls == 1:
            return ApiResult(503, {"detail": "retry"})
        response = client.post(path, headers=headers, json=json)
        return ApiResult(response.status_code, response.json(), response.text, response.headers)

    monkeypatch.setattr(protocol, "_request_json", retry_request)
    result = protocol.publish_fact(
        project_id, step_id, "after 5xx", "observation", [], [], identity, "5xx-key",
    )
    assert result.ok and calls == 2

    calls = 0

    def reject_request(_method, _path, *, json, headers):
        nonlocal calls
        calls += 1
        return ApiResult(409, {"detail": "rejected"})

    monkeypatch.setattr(protocol, "_request_json", reject_request)
    rejected = protocol.publish_fact(
        project_id, step_id, "rejected", "observation", [], [], identity, "4xx-key",
    )
    assert rejected.status_code == 409 and calls == 1


def test_client_publish_and_finish_retry_same_key_and_validate(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "protocol")
    step_id, claim = _claim(client, project_id, "protocol")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://unused", internal_token="unused")
    calls: list[tuple[str, str]] = []

    def request(_method, path, *, json, headers):
        response = client.post(path, headers=headers, json=json)
        calls.append((path, headers["Idempotency-Key"]))
        if len(calls) in {1, 3}:
            return ApiResult(response.status_code, None, "{broken", response.headers, uncertain=True)
        return ApiResult(response.status_code, response.json(), response.text, response.headers)

    monkeypatch.setattr(protocol, "_request_json", request)
    published = protocol.publish_fact(
        project_id, step_id, "protocol fact", "observation", [], [], identity, "publish-key",
    )
    assert published.ok and published.data.id == "f001"
    finished = protocol.finish_step(project_id, step_id, "f001", identity, "finish-key")
    assert finished.ok and finished.data.to == "f001"
    assert calls == [
        (f"/projects/{project_id}/steps/{step_id}/facts", "publish-key"),
        (f"/projects/{project_id}/steps/{step_id}/facts", "publish-key"),
        (f"/projects/{project_id}/steps/{step_id}/finish", "finish-key"),
        (f"/projects/{project_id}/steps/{step_id}/finish", "finish-key"),
    ]
