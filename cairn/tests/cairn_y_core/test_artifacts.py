from __future__ import annotations

import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import threading
import time

from fastapi import HTTPException
from fastapi.testclient import TestClient
import pytest
import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict
from starlette.requests import Request

from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    ExecuteIdentity,
    ProtocolError,
    validate_publish_fact_response,
)
from cairn.server import artifacts as artifact_service
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import ArtifactMetadata, PublishFactRequest
from cairn.server.routers import artifacts as artifact_router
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
        "provenance": None,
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
    assert "content_base64" not in event["payload_json"]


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


def test_provenance_shape_is_retained_but_registration_has_no_authority(
    client: TestClient,
) -> None:
    project_id = _project(client, "provenance")
    _step_id, claim = _claim(client, project_id, "provenance")
    assert _register(client, project_id, claim, "none", provenance=None).status_code == 201
    for index, source_type in enumerate(("tool", "burp", "manual", "legacy_screenshot")):
        response = _register(
            client, project_id, claim, f"source-{index}",
            provenance={"source_type": source_type},
        )
        assert response.status_code == 422
        assert len(response.text) < 256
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
        None, identity, "client-key",
    )
    assert result.ok and calls == 2
    assert result.data.sha256 == hashlib.sha256(b"client bytes").hexdigest()

    class Session:
        def get(self, url, **_kwargs):
            path = url.removeprefix("http://test")
            response = client.get(path)
            if path.endswith("/content"):
                response.iter_content = lambda chunk_size: (
                    response.content[index:index + chunk_size]
                    for index in range(0, len(response.content), chunk_size)
                )
                response.close = lambda: None
            return response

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


def test_client_retry_rejection_preserves_uncertain_first_write(
    client: TestClient, monkeypatch,
) -> None:
    project_id = _project(client, "client-uncertain-then-rejected")
    _step_id, claim = _claim(client, project_id, "client-uncertain-then-rejected")
    protocol = CairnClient("http://test")
    responses = iter((ApiResult(503), ApiResult(409, {"detail": "lease expired"})))
    calls = 0

    def uncertain_then_rejected(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return next(responses)

    monkeypatch.setattr(protocol, "_request_json", uncertain_then_rejected)
    result = protocol.register_artifact(
        project_id, "tool_output", "text/plain", b"possibly committed", "none", None,
        ExecuteIdentity.from_headers(claim.headers), "uncertain-then-rejected",
    )
    assert result.status_code == 409 and result.uncertain and not result.ok
    assert calls == 2


def _stop(client: TestClient, project_id: str, key: str = "artifact-stop"):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": "0",
        },
        json={"status": "stopped"},
    )


def test_replay_rejects_release_elapsed_expiry_and_project_stop(client: TestClient) -> None:
    for suffix, revoke in (
        ("release", "release"),
        ("elapsed", "elapsed"),
        ("stop", "stop"),
    ):
        project_id = _project(client, f"replay-{suffix}")
        step_id, claim = _claim(client, project_id, f"replay-{suffix}")
        first = _register(client, project_id, claim, "registered")
        assert first.status_code == 201, first.text
        if revoke == "release":
            released = client.post(
                f"/projects/{project_id}/steps/{step_id}/release",
                headers=_headers(claim, "release"),
                json={"worker": "executor"},
            )
            assert released.status_code == 200, released.text
        elif revoke == "elapsed":
            with db.get_conn() as conn:
                conn.execute(
                    "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
                    "WHERE execution_id = ?",
                    (claim.headers["X-Rabbit-Execution-Id"],),
                )
        else:
            stopped = _stop(client, project_id, f"stop-{suffix}")
            assert stopped.status_code == 200, stopped.text
        assert _register(client, project_id, claim, "registered").status_code == 409


@pytest.mark.parametrize(
    ("status", "revoked_at"),
    [
        ("cancelled", None),
        ("expired", None),
        ("rejected", None),
        ("failed", None),
        ("uncertain", None),
        ("succeeded", "2026-01-01T00:00:00Z"),
    ],
)
def test_replay_rejects_non_success_terminal_and_any_revocation(
    client: TestClient, status: str, revoked_at: str | None,
) -> None:
    suffix = f"terminal-{status}-{bool(revoked_at)}"
    project_id = _project(client, suffix)
    _step_id, claim = _claim(client, project_id, suffix)
    assert _register(client, project_id, claim, "registered").status_code == 201
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = ?, revoked_at = ? WHERE execution_id = ?",
            (status, revoked_at, claim.headers["X-Rabbit-Execution-Id"]),
        )
    assert _register(client, project_id, claim, "registered").status_code == 409


def test_media_type_quoted_semicolon_escape_and_malformed_values(client: TestClient) -> None:
    project_id = _project(client, "media-parser")
    _step_id, claim = _claim(client, project_id, "media-parser")
    media_type = 'Text/Plain; Label="a;b"; Escaped="a\\\"b\\\\c"'
    accepted = _register(client, project_id, claim, "quoted", media_type=media_type)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["media_type"] == 'text/plain;label="a;b";escaped="a\\\"b\\\\c"'

    malformed = (
        'text/plain;label="a"b"',
        'text/plain;label="abc\\',
        "text/plain;label=a\tb",
        "text/plain;label=a\x7fb",
        "text/plain;label=café",
        "text/plain;label",
        'text/plain;label="a"b',
    )
    for index, value in enumerate(malformed):
        assert _register(
            client, project_id, claim, f"bad-media-{index}", media_type=value,
        ).status_code == 422


def test_raw_body_limit_openapi_and_chunked_without_content_length(client: TestClient) -> None:
    operation = app.openapi()["paths"]["/projects/{project_id}/artifacts"]["post"]
    assert operation["requestBody"]["required"] is True
    assert "application/json" in operation["requestBody"]["content"]

    project_id = _project(client, "raw-body")
    _step_id, claim = _claim(client, project_id, "raw-body")
    compact = json.dumps(_body(), separators=(",", ":")).encode()

    def chunks():
        yield compact
        yield b" " * artifact_router._MAX_ARTIFACT_REQUEST_BYTES

    response = client.post(
        f"/projects/{project_id}/artifacts",
        headers=_headers(claim, "chunked") | {"Content-Type": "application/json"},
        content=chunks(),
    )
    assert response.status_code == 413


def test_raw_body_reader_stops_after_first_over_limit_chunk() -> None:
    chunks = [
        b" " * artifact_router._MAX_ARTIFACT_REQUEST_BYTES,
        b"x",
        b"must-not-be-read",
    ]
    calls = 0

    async def receive():
        nonlocal calls
        chunk = chunks[calls]
        calls += 1
        return {"type": "http.request", "body": chunk, "more_body": calls < len(chunks)}

    request = Request(
        {
            "type": "http",
            "method": "POST",
            "path": "/",
            "headers": [(b"content-length", b"1")],
        },
        receive,
    )
    with pytest.raises(HTTPException) as raised:
        asyncio.run(artifact_router._read_register_artifact_request(request))
    assert raised.value.status_code == 413
    assert calls == 2


def test_raw_body_reader_maps_deep_json_recursion_to_bounded_422() -> None:
    body = b'{"nested":' + b"[" * 10_000 + b"0" + b"]" * 10_000 + b"}"

    async def receive():
        return {"type": "http.request", "body": body, "more_body": False}

    request = Request(
        {"type": "http", "method": "POST", "path": "/", "headers": []}, receive,
    )
    with pytest.raises(HTTPException) as raised:
        asyncio.run(artifact_router._read_register_artifact_request(request))
    assert raised.value.status_code == 422
    assert raised.value.detail == "Artifact request body must be valid JSON"


def test_raw_body_reader_maps_plain_json_value_error_to_bounded_422(monkeypatch) -> None:
    async def receive():
        return {"type": "http.request", "body": b"{}", "more_body": False}

    def fail_loads(_body):
        raise ValueError("decoder rejected input")

    monkeypatch.setattr(artifact_router.json, "loads", fail_loads)
    request = Request(
        {"type": "http", "method": "POST", "path": "/", "headers": []}, receive,
    )
    with pytest.raises(HTTPException) as raised:
        asyncio.run(artifact_router._read_register_artifact_request(request))
    assert raised.value.status_code == 422
    assert raised.value.detail == "Artifact request body must be valid JSON"


def test_artifact_registration_service_runs_off_event_loop_thread(
    client: TestClient, monkeypatch,
) -> None:
    project_id = _project(client, "threadpool")
    _step_id, claim = _claim(client, project_id, "threadpool")
    event_loop_thread = None
    service_thread = None
    read_request = artifact_router._read_register_artifact_request
    register = artifact_router.register_artifact

    async def record_event_loop_thread(request):
        nonlocal event_loop_thread
        event_loop_thread = threading.get_ident()
        return await read_request(request)

    def record_service_thread(**kwargs):
        nonlocal service_thread
        service_thread = threading.get_ident()
        return register(**kwargs)

    monkeypatch.setattr(artifact_router, "_read_register_artifact_request", record_event_loop_thread)
    monkeypatch.setattr(artifact_router, "register_artifact", record_service_thread)
    response = _register(client, project_id, claim, "threadpool")
    assert response.status_code == 201, response.text
    assert event_loop_thread is not None
    assert service_thread is not None
    assert service_thread != event_loop_thread


def test_artifact_content_storage_class_corruption_fails_all_reads_and_replay(
    client: TestClient,
) -> None:
    project_id = _project(client, "storage-class")
    _step_id, claim = _claim(client, project_id, "storage-class")
    first = _register(client, project_id, claim, "storage-class", b"\x00")
    assert first.status_code == 201, first.text
    artifact_id = first.json()["artifact_id"]
    with db.get_conn() as conn:
        conn.execute("UPDATE artifacts SET content = 1 WHERE artifact_id = ?", (artifact_id,))
    assert client.get(f"/projects/{project_id}/artifacts/{artifact_id}").status_code == 409
    assert client.get(f"/projects/{project_id}/artifacts/{artifact_id}/content").status_code == 409
    assert _register(client, project_id, claim, "storage-class", b"\x00").status_code == 409

    with db.get_conn() as conn:
        row = dict(conn.execute(
            "SELECT * FROM artifacts WHERE artifact_id = ?", (artifact_id,),
        ).fetchone())
    for invalid_content in ("1", memoryview(b"\x00")):
        row["content"] = invalid_content
        with pytest.raises(HTTPException) as storage_error:
            artifact_service._artifact_from_row(row)
        assert storage_error.value.status_code == 409


def test_artifact_revision_maximum_increment_and_first_rejection_are_atomic(
    client: TestClient,
) -> None:
    maximum = 2**53 - 1
    project_id = _project(client, "revision-bound")
    _step_id, claim = _claim(client, project_id, "revision-bound")
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, planning_revision = ?, event_seq = ? "
            "WHERE id = ?",
            (maximum, maximum, maximum - 1, project_id),
        )
    allowed = _register(client, project_id, claim, "maximum")
    assert allowed.status_code == 201, allowed.text
    assert allowed.headers["X-Rabbit-Event-Seq"] == str(maximum)
    with db.get_conn() as conn:
        before = tuple(conn.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM artifacts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM events WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM receipts WHERE project_id = ?)",
            (project_id, project_id, project_id),
        ).fetchone())
    rejected = _register(client, project_id, claim, "past-maximum", b"second")
    assert rejected.status_code == 409
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM artifacts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM events WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM receipts WHERE project_id = ?)",
            (project_id, project_id, project_id),
        ).fetchone())
        revisions = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after == before
    assert revisions == (maximum, maximum, maximum)


class _StreamingResponse:
    def __init__(self, status_code: int, headers: dict[str, str], chunks: list[bytes]):
        self.status_code = status_code
        self.headers = CaseInsensitiveDict(headers)
        self._chunks = chunks
        self.iterated = False
        self.closed = False

    def iter_content(self, chunk_size: int):
        assert chunk_size > 0
        self.iterated = True
        yield from self._chunks

    def close(self):
        self.closed = True


class _StreamingSession:
    def __init__(self, response: _StreamingResponse):
        self.response = response
        self.kwargs = None

    def get(self, _url: str, **kwargs):
        self.kwargs = kwargs
        return kwargs["hooks"]["response"](self.response)


def _artifact_metadata(content: bytes = b"abc") -> ArtifactMetadata:
    return ArtifactMetadata.model_validate(
        {
            "artifact_id": "art_" + "1" * 32,
            "project_id": "proj_stream",
            "execution_id": None,
            "kind": "tool_output",
            "media_type": "application/octet-stream",
            "byte_length": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
            "redaction": "none",
            "provenance": None,
            "created_at": "2026-01-01T00:00:00Z",
        },
        strict=True,
    )


def _content_headers(metadata: ArtifactMetadata, **overrides: str) -> dict[str, str]:
    headers = {
        "Content-Type": metadata.media_type,
        "Content-Length": str(metadata.byte_length),
        "X-Content-SHA256": metadata.sha256,
        "ETag": f'"{metadata.sha256}"',
        "X-Content-Type-Options": "nosniff",
        "Content-Disposition": f'attachment; filename="{metadata.artifact_id}"',
    }
    headers.update(overrides)
    return headers


def test_client_streams_only_after_exact_content_headers(monkeypatch) -> None:
    metadata = _artifact_metadata()
    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "get_artifact_metadata", lambda *_args: metadata)
    response = _StreamingResponse(200, _content_headers(metadata), [b"a", b"bc"])
    session = _StreamingSession(response)
    monkeypatch.setattr(protocol, "_session", lambda: session)
    assert protocol.get_artifact_content(metadata.project_id, metadata.artifact_id) == b"abc"
    assert session.kwargs["stream"] is True
    assert session.kwargs["allow_redirects"] is False
    assert response.iterated and response.closed


def test_client_rejects_unbounded_server_fact_id() -> None:
    identity = ExecuteIdentity(
        "00000000-0000-4000-8000-000000000001", 0, 1, "2099-01-01T00:00:00Z",
    )
    draft = PublishFactRequest.model_validate(
        {
            "description": "observed",
            "kind": "observation",
            "source_fact_ids": [],
            "artifact_ids": ["art_" + "1" * 32],
        },
        strict=True,
    )
    body = {
        "id": "f" + "1" * (1024 * 1024),
        "description": "observed",
        "producer_step_id": "s001",
        "producer_execution_id": identity.execution_id,
        "kind": "observation",
        "created_at": "2026-01-01T00:00:00Z",
        "source_fact_ids": [],
        "artifact_ids": ["art_" + "1" * 32],
    }
    with pytest.raises(ValueError, match="does not match"):
        validate_publish_fact_response(body, step_id="s001", identity=identity, draft=draft)


def test_client_blocking_stream_stops_at_cancellation_and_closes(monkeypatch) -> None:
    metadata = _artifact_metadata()
    cancelled = threading.Event()

    class BlockingResponse(_StreamingResponse):
        def __init__(self):
            super().__init__(200, _content_headers(metadata), [])
            self.released = threading.Event()

        def iter_content(self, chunk_size: int):
            self.iterated = True
            self.released.wait(2)
            return
            yield b""  # pragma: no cover

        def close(self):
            self.closed = True
            self.released.set()

    response = BlockingResponse()
    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "_session", lambda: _StreamingSession(response))
    timer = threading.Timer(0.03, cancelled.set)
    timer.start()
    started = time.monotonic()
    with pytest.raises(ProtocolError, match="stopped"):
        protocol.get_artifact_content(
            metadata.project_id,
            metadata.artifact_id,
            expected_metadata=metadata,
            active=lambda: not cancelled.is_set(),
        )
    elapsed = time.monotonic() - started
    timer.join()
    assert elapsed < 0.2
    assert response.iterated and response.closed and response.released.is_set()


def test_client_redirect_hook_closes_without_reading_or_following(monkeypatch) -> None:
    class UnreadRedirectBody:
        def __init__(self):
            self.closed = False
            self.read_called = False

        def read(self, *_args, **_kwargs):
            self.read_called = True
            raise AssertionError("redirect body must not be read")

        def close(self):
            self.closed = True

    class RedirectAdapter(HTTPAdapter):
        def __init__(self, raw):
            super().__init__()
            self.raw = raw
            self.urls: list[str] = []

        def send(self, request, **_kwargs):
            self.urls.append(request.url)
            response = requests.Response()
            response.status_code = 302
            response.headers["Location"] = "http://test/followed"
            response.raw = self.raw
            response.request = request
            response.url = request.url
            return response

    metadata = _artifact_metadata()
    raw = UnreadRedirectBody()
    adapter = RedirectAdapter(raw)
    session = requests.Session()
    session.mount("http://", adapter)
    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "get_artifact_metadata", lambda *_args: metadata)
    monkeypatch.setattr(protocol, "_session", lambda: session)

    with pytest.raises(ProtocolError) as raised:
        protocol.get_artifact_content(metadata.project_id, metadata.artifact_id)
    assert raised.value.status_code == 302
    assert raw.closed and not raw.read_called
    assert adapter.urls == [f"http://test/projects/{metadata.project_id}/artifacts/{metadata.artifact_id}/content"]


@pytest.mark.parametrize(
    ("status", "header_overrides"),
    [
        (206, {}),
        (200, {"Content-Disposition": "attachment;"}),
        (200, {"Content-Length": "2"}),
        (200, {"Content-Type": "text/plain"}),
    ],
)
def test_client_rejects_status_and_headers_before_streaming(
    monkeypatch, status: int, header_overrides: dict[str, str],
) -> None:
    metadata = _artifact_metadata()
    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "get_artifact_metadata", lambda *_args: metadata)
    response = _StreamingResponse(
        status, _content_headers(metadata, **header_overrides), [b"abc"],
    )
    monkeypatch.setattr(protocol, "_session", lambda: _StreamingSession(response))
    with pytest.raises(ProtocolError):
        protocol.get_artifact_content(metadata.project_id, metadata.artifact_id)
    assert not response.iterated
    assert response.closed


def test_client_aborts_stream_over_declared_length(monkeypatch) -> None:
    metadata = _artifact_metadata()
    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "get_artifact_metadata", lambda *_args: metadata)
    response = _StreamingResponse(200, _content_headers(metadata), [b"abc", b"x"])
    monkeypatch.setattr(protocol, "_session", lambda: _StreamingSession(response))
    with pytest.raises(ProtocolError):
        protocol.get_artifact_content(metadata.project_id, metadata.artifact_id)
    assert response.iterated and response.closed


def test_client_artifact_exact_status_event_sequence_and_local_size_bound(
    client: TestClient, monkeypatch,
) -> None:
    project_id = _project(client, "client-framing")
    _step_id, claim = _claim(client, project_id, "client-framing")
    identity = ExecuteIdentity.from_headers(claim.headers)
    protocol = CairnClient("http://test")
    calls = 0

    def wrong_status(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return ApiResult(200, {})

    monkeypatch.setattr(protocol, "_request_json", wrong_status)
    result = protocol.register_artifact(
        project_id, "tool_output", "text/plain", b"x", "none", None,
        identity, "wrong-status",
    )
    assert result.uncertain and calls == 2

    calls = 0
    response_body = {
        "artifact_id": "art_" + "2" * 32,
        "project_id": project_id,
        "execution_id": identity.execution_id,
        "kind": "tool_output",
        "media_type": "text/plain",
        "byte_length": 1,
        "sha256": hashlib.sha256(b"x").hexdigest(),
        "redaction": "none",
        "provenance": None,
        "created_at": "2000-01-01T00:00:00Z",
    }
    response_headers = identity.request_headers() | {
        "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
        "X-Rabbit-Knowledge-Revision": "0",
        "X-Rabbit-Planning-Revision": "0",
        "X-Rabbit-Event-Seq": "0",
        "X-Rabbit-Receipt-Replayed": "false",
    }

    def zero_event(*_args, **_kwargs):
        nonlocal calls
        calls += 1
        return ApiResult(201, response_body, headers=CaseInsensitiveDict(response_headers))

    monkeypatch.setattr(protocol, "_request_json", zero_event)
    zero_event_result = protocol.register_artifact(
        project_id, "tool_output", "text/plain", b"x", "none", None,
        identity, "zero-event",
    )
    assert zero_event_result.uncertain and calls == 2

    calls = 0
    with pytest.raises(ValueError, match="8 MiB"):
        protocol.register_artifact(
            project_id, "tool_output", "text/plain", b"x" * (8 * 1024 * 1024 + 1),
            "none", None, identity, "too-large",
        )
    assert calls == 0


def test_client_one_attempt_timeout_and_verified_metadata_content_read(monkeypatch) -> None:
    metadata = _artifact_metadata()
    protocol = CairnClient("http://test")
    requests_seen: list[float] = []

    def unavailable(_method, _path, *, json, headers, timeout):
        requests_seen.append(timeout)
        return ApiResult(503)

    monkeypatch.setattr(protocol, "_request_json", unavailable)
    identity = ExecuteIdentity(
        "00000000-0000-4000-8000-000000000001", 0, 1, "2099-01-01T00:00:00Z",
    )
    result = protocol.register_artifact(
        "proj_stream", "tool_output", "application/octet-stream", b"abc", "none", None,
        identity, "one-attempt", transport_attempts=1, timeout=0.25,
    )
    assert result.status_code == 503 and requests_seen == [0.25]

    monkeypatch.setattr(
        protocol, "get_artifact_metadata",
        lambda *_args, **_kwargs: pytest.fail("verified metadata must avoid a second fetch"),
    )
    response = _StreamingResponse(200, _content_headers(metadata), [b"abc"])
    session = _StreamingSession(response)
    monkeypatch.setattr(protocol, "_session", lambda: session)
    assert protocol.get_artifact_content(
        metadata.project_id,
        metadata.artifact_id,
        expected_metadata=metadata,
        timeout=0.5,
        active=lambda: True,
    ) == b"abc"
    assert session.kwargs["timeout"] == 0.5


def test_client_metadata_rejects_partial_status(monkeypatch) -> None:
    class Response:
        status_code = 206
        text = "partial"

    class Session:
        def get(self, *_args, **_kwargs):
            return Response()

    protocol = CairnClient("http://test")
    monkeypatch.setattr(protocol, "_session", lambda: Session())
    with pytest.raises(ProtocolError):
        protocol.get_artifact_metadata("proj_stream", "art_" + "1" * 32)
