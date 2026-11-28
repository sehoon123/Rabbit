from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json

from fastapi.testclient import TestClient
import pytest

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.server import artifacts as artifact_service
from cairn.server import db
from cairn.server.app import app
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
        headers={"Idempotency-Key": f"artifact-project-{suffix}"},
        json={"title": suffix, "origin": "origin", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _claim(client: TestClient, project_id: str, suffix: str = "main"):
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "collect evidence", "creator": "decider"},
    )
    assert step.status_code == 201, step.text
    claim = client.post(
        f"/projects/{project_id}/steps/{step.json()['id']}/claim",
        headers={"Idempotency-Key": f"artifact-claim-{suffix}"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    return step.json()["id"], claim


def _headers(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def _body(content: bytes = b"evidence", **overrides):
    body = {
        "kind": "tool_output",
        "media_type": "text/plain",
        "content_base64": base64.b64encode(content).decode("ascii"),
        "redaction": "none",
        "provenance": {
            "source_type": "tool",
            "source_id": "local-tool",
            "tool_invocation_id": "invocation-1",
            "captured_at": "2026-01-01T00:00:00Z",
            "redaction_policy_version": "v1",
        },
    }
    body.update(overrides)
    return body


def _register(client: TestClient, project_id: str, claim, key: str, content=b"evidence", **overrides):
    return client.post(
        f"/projects/{project_id}/artifacts",
        headers=_headers(claim, key),
        json=_body(content, **overrides),
    )


def test_register_exact_binary_metadata_event_and_read_headers(client: TestClient) -> None:
    project_id = _project(client)
    _step_id, claim = _claim(client, project_id)
    content = b"\x00\xffnon-ascii:\xe2\x98\x83\x00"
    response = _register(
        client, project_id, claim, "binary", content,
        media_type="Application/Octet-Stream",
    )

    assert response.status_code == 201, response.text
    artifact = response.json()
    assert artifact["artifact_id"].startswith("art_")
    assert artifact["project_id"] == project_id
    assert artifact["execution_id"] == claim.headers["X-Rabbit-Execution-Id"]
    assert artifact["media_type"] == "application/octet-stream"
    assert artifact["byte_length"] == len(content)
    assert artifact["sha256"] == hashlib.sha256(content).hexdigest()
    assert "content" not in artifact and "content_base64" not in artifact
    assert response.headers["X-Rabbit-Knowledge-Revision"] == "0"
    assert response.headers["X-Rabbit-Planning-Revision"] == "1"
    assert response.headers["X-Rabbit-Event-Seq"] == "3"
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["decision_event_pending"] is False

    metadata = client.get(f"/projects/{project_id}/artifacts/{artifact['artifact_id']}")
    assert metadata.status_code == 200 and metadata.json() == artifact
    stored = client.get(f"/projects/{project_id}/artifacts/{artifact['artifact_id']}/content")
    assert stored.status_code == 200 and stored.content == content
    assert stored.headers["content-type"] == "application/octet-stream"
    assert stored.headers["content-length"] == str(len(content))
    assert stored.headers["etag"] == f'"{artifact["sha256"]}"'
    assert stored.headers["x-content-sha256"] == artifact["sha256"]
    assert stored.headers["x-content-type-options"] == "nosniff"
    assert stored.headers["content-disposition"].startswith("attachment;")

    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = ? AND type = 'artifact.registered'",
            (project_id,),
        ).fetchone()
    payload = json.loads(event["payload_json"])
    assert payload["artifact_id"] == artifact["artifact_id"]
    assert payload["sha256"] == artifact["sha256"]
    assert payload["byte_length"] == len(content)
    assert not any(value in event["payload_json"] for value in ("content_base64", "local-tool", "invocation-1"))


@pytest.mark.parametrize("content", [b"", "snowman ☃".encode(), bytes(range(256))])
def test_register_zero_non_ascii_and_binary(client: TestClient, content: bytes) -> None:
    project_id = _project(client, hashlib.sha256(content).hexdigest()[:8])
    _step_id, claim = _claim(client, project_id, hashlib.sha256(content).hexdigest()[:8])
    response = _register(client, project_id, claim, "content", content)
    assert response.status_code == 201, response.text
    assert response.json()["byte_length"] == len(content)
    assert response.json()["sha256"] == hashlib.sha256(content).hexdigest()


def test_base64_size_media_and_extra_validation(client: TestClient) -> None:
    project_id = _project(client, "validation")
    _step_id, claim = _claim(client, project_id, "validation")
    assert _register(client, project_id, claim, "max", b"x" * (8 * 1024 * 1024)).status_code == 201
    over = _register(client, project_id, claim, "over", b"x" * (8 * 1024 * 1024 + 1))
    assert over.status_code == 422
    for key, encoded in (("invalid", "***"), ("padding", "YQ"), ("padbits", "YR==")):
        response = _register(client, project_id, claim, key, content_base64=encoded)
        assert response.status_code == 422, (key, response.text)
    assert _register(client, project_id, claim, "bad-media", media_type="text/plain\r\nX: y").status_code == 422
    assert _register(client, project_id, claim, "extra", unexpected=True).status_code == 422


def test_provenance_types_timestamp_bounds_and_extra(client: TestClient) -> None:
    project_id = _project(client, "provenance")
    _step_id, claim = _claim(client, project_id, "provenance")
    for index, source_type in enumerate(("tool", "burp", "manual", "legacy_screenshot")):
        response = _register(
            client, project_id, claim, f"source-{index}",
            provenance={"source_type": source_type},
        )
        assert response.status_code == 201, response.text
    invalid = (
        {"source_type": "unknown"},
        {"source_type": "tool", "captured_at": "2026-01-01T00:00:00+00:00"},
        {"source_type": "tool", "source_id": "x" * 257},
        {"source_type": "tool", "extra": "no"},
    )
    for index, provenance in enumerate(invalid):
        assert _register(
            client, project_id, claim, f"invalid-provenance-{index}", provenance=provenance,
        ).status_code == 422


def test_active_identity_fences_actor_and_cross_project(client: TestClient) -> None:
    first = _project(client, "first")
    second = _project(client, "second")
    _step_id, claim = _claim(client, first, "first")
    assert _register(client, second, claim, "cross-project").status_code == 409
    stale_headers = _headers(claim, "stale") | {"X-Rabbit-Generation": "2"}
    assert client.post(f"/projects/{first}/artifacts", headers=stale_headers, json=_body()).status_code == 409
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET owner_actor = 'service:other' WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )
    assert _register(client, first, claim, "wrong-actor").status_code == 409


def test_same_key_replay_concurrency_changed_body_and_terminal(client: TestClient) -> None:
    project_id = _project(client, "replay")
    step_id, claim = _claim(client, project_id, "replay")
    path = f"/projects/{project_id}/artifacts"
    headers = _headers(claim, "same-key")

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _index: client.post(path, headers=headers, json=_body()), range(2)))
    assert [response.status_code for response in responses] == [201, 201]
    assert responses[0].json()["artifact_id"] == responses[1].json()["artifact_id"]
    assert sorted(response.headers["X-Rabbit-Receipt-Replayed"] for response in responses) == ["false", "true"]
    assert client.post(path, headers=headers, json=_body(b"changed")).status_code == 409

    artifact_id = responses[0].json()["artifact_id"]
    publish = client.post(
        f"/projects/{project_id}/steps/{step_id}/facts",
        headers=_headers(claim, "fact"),
        json={
            "description": "registered evidence",
            "kind": "observation",
            "source_fact_ids": [],
            "artifact_ids": [artifact_id],
        },
    )
    assert publish.status_code == 200, publish.text
    finish = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=_headers(claim, "finish"),
        json={"outcome_fact_id": publish.json()["id"]},
    )
    assert finish.status_code == 200, finish.text
    replay = client.post(path, headers=headers, json=_body())
    assert replay.status_code == 201 and replay.json() == responses[0].json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_heartbeat_lease_is_mutable_but_historical_replay_is_bound(
    client: TestClient, monkeypatch,
) -> None:
    from cairn.server import executions

    project_id = _project(client, "heartbeat")
    _step_id, claim = _claim(client, project_id, "heartbeat")
    first = _register(client, project_id, claim, "before-heartbeat")
    old_lease = first.headers["X-Rabbit-Lease-Expires-At"]
    monkeypatch.setattr(
        executions, "_now_and_expiry", lambda _timeout: ("2026-01-01T00:00:00Z", "2099-01-01T00:00:00Z"),
    )
    heartbeat = client.post(
        f"/projects/{project_id}/steps/{_step_id}/heartbeat",
        headers=_headers(claim, "heartbeat"),
        json={"worker": "executor"},
    )
    assert heartbeat.status_code == 200, heartbeat.text
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] != old_lease
    replay = _register(client, project_id, heartbeat, "before-heartbeat")
    assert replay.status_code == 201
    assert replay.headers["X-Rabbit-Lease-Expires-At"] == old_lease
    fresh = _register(client, project_id, claim, "after-heartbeat")
    assert fresh.status_code == 201
    assert fresh.headers["X-Rabbit-Lease-Expires-At"] == heartbeat.headers["X-Rabbit-Lease-Expires-At"]


def test_same_key_is_scoped_per_execution(client: TestClient) -> None:
    project_id = _project(client, "scope")
    step_a, claim_a = _claim(client, project_id, "a")
    first = _register(client, project_id, claim_a, "shared")
    publish = client.post(
        f"/projects/{project_id}/steps/{step_a}/facts",
        headers=_headers(claim_a, "publish-a"),
        json={"description": "done", "kind": "observation", "source_fact_ids": [], "artifact_ids": [first.json()["artifact_id"]]},
    )
    assert client.post(
        f"/projects/{project_id}/steps/{step_a}/finish",
        headers=_headers(claim_a, "finish-a"), json={"outcome_fact_id": publish.json()["id"]},
    ).status_code == 200
    _step_b, claim_b = _claim(client, project_id, "b")
    second = _register(client, project_id, claim_b, "shared", b"second")
    assert second.status_code == 201
    assert second.json()["artifact_id"] != first.json()["artifact_id"]


def test_artifact_id_collision_is_retried(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "collision")
    _step_id, claim = _claim(client, project_id, "collision")
    first = _register(client, project_id, claim, "first")
    existing_hex = first.json()["artifact_id"].removeprefix("art_")
    generated = iter((artifact_service.uuid.UUID(hex=existing_hex), artifact_service.uuid.UUID(int=1)))
    monkeypatch.setattr(artifact_service.uuid, "uuid4", lambda: next(generated))
    second = _register(client, project_id, claim, "second")
    assert second.status_code == 201, second.text
    assert second.json()["artifact_id"] == f"art_{1:032x}"


def test_registration_rolls_back_when_receipt_write_fails(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "rollback")
    _step_id, claim = _claim(client, project_id, "rollback")

    def fail_receipt(*_args, **_kwargs):
        raise RuntimeError("receipt failure")

    monkeypatch.setattr(artifact_service, "record_receipt", fail_receipt)
    with pytest.raises(RuntimeError, match="receipt failure"):
        _register(client, project_id, claim, "rollback")
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) AS count FROM artifacts").fetchone()["count"] == 0
        assert conn.execute("SELECT COUNT(*) AS count FROM events WHERE type = 'artifact.registered'").fetchone()["count"] == 0


@pytest.mark.parametrize("corruption", ["receipt", "event", "artifact"])
def test_corrupt_replay_rows_fail_closed(client: TestClient, corruption: str) -> None:
    project_id = _project(client, f"corrupt-{corruption}")
    _step_id, claim = _claim(client, project_id, f"corrupt-{corruption}")
    first = _register(client, project_id, claim, "corrupt")
    artifact_id = first.json()["artifact_id"]
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        if corruption == "receipt":
            conn.execute(
                "UPDATE receipts SET response_meta_json = '{}' WHERE scope_key = ? AND submission_key = 'corrupt'",
                (f"execution:{execution_id}",),
            )
        elif corruption == "event":
            conn.execute(
                "UPDATE events SET payload_json = '{}' WHERE project_id = ? AND type = 'artifact.registered'",
                (project_id,),
            )
        else:
            conn.execute("UPDATE artifacts SET sha256 = ? WHERE artifact_id = ?", ("f" * 64, artifact_id))
    assert _register(client, project_id, claim, "corrupt").status_code == 409


def test_read_wrong_project_and_missing_are_404_and_reads_do_not_mutate(client: TestClient) -> None:
    project_id = _project(client, "read")
    other = _project(client, "read-other")
    _step_id, claim = _claim(client, project_id, "read")
    artifact = _register(client, project_id, claim, "read").json()
    with db.get_conn() as conn:
        before = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert client.get(f"/projects/{other}/artifacts/{artifact['artifact_id']}").status_code == 404
    assert client.get(f"/projects/{other}/artifacts/{artifact['artifact_id']}/content").status_code == 404
    assert client.get(f"/projects/{project_id}/artifacts/art_{'0' * 32}").status_code == 404
    assert client.get(f"/projects/{project_id}/artifacts/{artifact['artifact_id']}").status_code == 200
    assert client.get(f"/projects/{project_id}/artifacts/{artifact['artifact_id']}/content").status_code == 200
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after == before


def test_client_register_retry_validation_and_content_read(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "protocol")
    _step_id, claim = _claim(client, project_id, "protocol")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://test")
    calls = 0

    def request(method, path, json, headers):
        nonlocal calls
        calls += 1
        if calls == 1:
            return ApiResult(503, {"detail": "retry"})
        response = client.request(method, path, json=json, headers=headers)
        return ApiResult(response.status_code, response.json(), response.text, response.headers)

    monkeypatch.setattr(protocol, "_request_json", request)
    result = protocol.register_artifact(
        project_id, "tool_output", "text/plain", b"client bytes", "none",
        {"source_type": "tool", "tool_invocation_id": "client-call"}, identity, "client-key",
    )
    assert result.ok and calls == 2
    assert result.data.sha256 == hashlib.sha256(b"client bytes").hexdigest()

    class Session:
        def get(self, url, **_kwargs):
            path = url.removeprefix("http://test")
            return client.get(path)

    monkeypatch.setattr(protocol, "_session", lambda: Session())
    assert protocol.get_artifact_metadata(project_id, result.data.artifact_id) == result.data
    assert protocol.get_artifact_content(project_id, result.data.artifact_id) == b"client bytes"


def test_client_replays_after_unreadable_success(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "client-response-loss")
    _step_id, claim = _claim(client, project_id, "client-response-loss")
    protocol = CairnClient("http://test")
    calls = 0

    def response_loss(method, path, json, headers):
        nonlocal calls
        calls += 1
        response = client.request(method, path, json=json, headers=headers)
        if calls == 1:
            return ApiResult(response.status_code, None, response.text, response.headers, uncertain=True)
        return ApiResult(response.status_code, response.json(), response.text, response.headers)

    monkeypatch.setattr(protocol, "_request_json", response_loss)
    result = protocol.register_artifact(
        project_id, "diagnostic", "application/octet-stream", b"once", "credentials_removed",
        None, ExecuteIdentity.from_headers(claim.headers), "response-loss",
    )
    assert result.ok and calls == 2
    assert result.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) AS count FROM artifacts").fetchone()["count"] == 1


def test_client_does_not_retry_definitive_4xx(client: TestClient, monkeypatch) -> None:
    project_id = _project(client, "client-4xx")
    _step_id, claim = _claim(client, project_id, "client-4xx")
    protocol = CairnClient("http://test")
    calls = 0

    def reject(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return ApiResult(409, {"detail": "rejected"})

    monkeypatch.setattr(protocol, "_request_json", reject)
    result = protocol.register_artifact(
        project_id, "tool_output", "text/plain", b"x", "none", None,
        ExecuteIdentity.from_headers(claim.headers), "rejected",
    )
    assert result.status_code == 409 and calls == 1
