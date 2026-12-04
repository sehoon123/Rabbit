from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import hashlib
import json
import re
import threading

from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient
import httpx
import pytest
from pydantic import ValidationError

from cairn.server import cleanup_recovery, db
from cairn.server.app import app
from cairn.server.automation import _status_retry_authority_digest
from cairn.server.models import ReconcileStepRequest, ReconcileStepResponse
from cairn.server.routers import steps
from cairn.server.services import decision_event_pending, next_step_id, utcnow
from conftest import configure_authenticated_test_client, confirm_test_execution_cleanup, rewind_v12_test_fact_schema
from test_decision_automation import seed_historical_execute_decision_overlap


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


def _remigrate_current_fixture_from_v9(monkeypatch: pytest.MonkeyPatch) -> None:
    path = db._db_path
    assert path is not None
    with db.get_conn() as conn:
        rewind_v12_test_fact_schema(conn)
        conn.execute(
            "ALTER TABLE executions DROP COLUMN decision_heartbeat_tip_json"
        )
        conn.execute(
            "DELETE FROM schema_migrations WHERE version = ?",
            (db.V11_SCHEMA_VERSION,),
        )
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_project_epoch"
        )
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_status"
        )
        conn.execute(
            "ALTER TABLE projects DROP COLUMN authority_commitment_cutover_event_seq"
        )
        conn.execute(
            "DELETE FROM schema_migrations WHERE version = ?",
            (db.V10_SCHEMA_VERSION,),
        )
    monkeypatch.setattr(db, "_db_path", None)
    assert db.migrate(path) is True


def _project(client: TestClient, key: str = "reconcile-project") -> str:
    response = client.post(
        "/projects",
        headers={"Idempotency-Key": key},
        json={"title": "reconciliation", "origin": "start", "goal": "finish"},
    )
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _step(project_id: str) -> str:
    with db.get_conn() as conn:
        step_id = next_step_id(conn, project_id)
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, created_at) "
            "VALUES (?, ?, 'inspect', 'decider', ?)",
            (step_id, project_id, utcnow()),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) "
            "VALUES (?, ?, 'origin')",
            (step_id, project_id),
        )
    return step_id


def _claim(client: TestClient, project_id: str, step_id: str, key: str = "claim"):
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "executor"},
    )
    assert response.status_code == 200, response.text
    return response


def _decision_claim(client: TestClient, project_id: str, key: str = "decision-claim"):
    response = client.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": key},
        json={"worker": "planner", "trigger": "graph_changed"},
    )
    assert response.status_code == 200, response.text
    return response


def _status(client: TestClient, project_id: str, status: str, key: str, epoch: int):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": str(epoch),
        },
        json={"status": status},
    )


def _policy_status(
    client: TestClient,
    project_id: str,
    status: str,
    key: str,
    epoch: int,
):
    return client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": key,
            "X-Rabbit-Expected-Project-Epoch": str(epoch),
        },
        json={
            "status": status,
            "interruption_policy": "operator_retry_on_resume",
        },
    )


def _identity(claim, key: str) -> dict[str, str]:
    return {
        "Idempotency-Key": key,
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }


def _cleanup(
    client: TestClient, project_id: str, claim, key: str = "cleanup", *,
    automatic: bool = False,
):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    terminal = client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity(claim, f"{key}-terminal"),
        json={"runtime_seq": 1, "type": "runtime_terminal", "payload": {
            "outcome": "lost", "exit_code": None, "reason": "test execution terminated",
        }},
    )
    assert terminal.status_code == 200, terminal.text
    if not automatic:
        with db.get_conn() as conn:
            updated = conn.execute(
                "UPDATE executions SET cleanup_confirmed=1 "
                "WHERE execution_id=? AND project_id=? AND cleanup_confirmed=0",
                (execution_id, project_id),
            )
        assert updated.rowcount == 1
        return terminal
    return client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity(claim, key),
        json={
            "runtime_seq": 2,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "trusted-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "authoritative test evidence",
            },
        },
    )


def _decision_cleanup(
    client: TestClient,
    project_id: str,
    claim,
    key: str = "decision-cleanup",
):
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    return client.post(
        f"/projects/{project_id}/executions/{execution_id}/events",
        headers=_identity(claim, key),
        json={
            "runtime_seq": 1,
            "type": "cleanup_confirmed",
            "payload": {
                "supervisor_id": "trusted-supervisor",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "authoritative decision cleanup evidence",
            },
        },
    )


def _reconcile_headers(claim, key: str, expected_epoch: int = 1) -> dict[str, str]:
    return _identity(claim, key) | {
        "X-Rabbit-Expected-Project-Epoch": str(expected_epoch),
        "Content-Type": "application/json",
    }


def _reconcile(
    client: TestClient,
    project_id: str,
    step_id: str,
    claim,
    key: str = "reconcile",
    *,
    expected_epoch: int = 1,
    note: str = "operator verified retry safety",
):
    return client.post(
        f"/projects/{project_id}/steps/{step_id}/reconcile",
        headers=_reconcile_headers(claim, key, expected_epoch),
        json={"disposition": "retry_safe", "note": note},
    )


def _stopped_cancelled(client: TestClient, project_id: str, step_id: str):
    claim = _claim(client, project_id, step_id)
    stopped = _status(client, project_id, "stopped", "stop", 0)
    assert stopped.status_code == 200, stopped.text
    return claim


def _operator_client() -> TestClient:
    operator = TestClient(app, base_url="https://testserver")
    captcha = operator.get("/api/auth/captcha").json()
    numbers = [int(value) for value in re.findall(r"\d+", captcha["question"])]
    registered = operator.post(
        "/api/auth/register",
        json={
            "username": "resume-operator",
            "password": "password123",
            "captcha_id": captcha["captcha_id"],
            "captcha_answer": str(sum(numbers)),
        },
    )
    assert registered.status_code == 201, registered.text
    return operator


def test_reconciliation_models_are_strict_exact_and_bounded() -> None:
    request = ReconcileStepRequest.model_validate(
        {"disposition": "retry_safe", "note": "verified"}, strict=True
    )
    assert request.note == "verified"
    ReconcileStepResponse.model_validate(
        {
            "project_id": "proj_001",
            "step_id": "s001",
            "execution_id": "00000000-0000-4000-8000-000000000001",
            "disposition": "retry_safe",
            "generation": 3,
            "event_seq": 4,
        },
        strict=True,
    )
    invalid = [
        {"disposition": "retry_safe", "note": ""},
        {"disposition": "retry_safe", "note": "x" * 4097},
        {"disposition": "retry_safe", "note": 1},
        {"disposition": True, "note": "verified"},
        {"disposition": "retry_safe", "note": "verified", "extra": False},
    ]
    for body in invalid:
        with pytest.raises(ValidationError):
            ReconcileStepRequest.model_validate(body, strict=True)


def test_reconciliation_openapi_declares_required_command_headers_and_json_body() -> None:
    operation = app.openapi()["paths"][
        "/projects/{project_id}/steps/{step_id}/reconcile"
    ]["post"]
    parameters = {
        parameter["name"]: parameter
        for parameter in operation["parameters"]
        if parameter["in"] == "header"
    }
    expected = {
        "Idempotency-Key",
        "X-Rabbit-Execution-Id",
        "X-Rabbit-Project-Epoch",
        "X-Rabbit-Generation",
        "X-Rabbit-Expected-Project-Epoch",
    }
    assert set(parameters) == expected
    assert all(parameters[name]["required"] is True for name in expected)
    assert operation["requestBody"]["required"] is True
    assert set(operation["requestBody"]["content"]) == {"application/json"}


def test_reconciliation_requires_json_content_type_and_utf8_wire_encoding(
    client: TestClient,
) -> None:
    project_id = _project(client, "media-and-encoding")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    path = f"/projects/{project_id}/steps/{step_id}/reconcile"
    headers = _reconcile_headers(claim, "encoding")
    body = '{"disposition":"retry_safe","note":"verified 雪"}'.encode("utf-8")
    invalid = [
        ({key: value for key, value in headers.items() if key != "Content-Type"}, body),
        (headers | {"Content-Type": "text/json"}, body),
        (headers | {"Content-Type": "application/json; charset=iso-8859-1"}, body),
        (headers | {"Content-Type": 'application/json; charset="utf-8"'}, body),
        (headers | {"Content-Type": "application/json; v=1"}, body),
        (headers | {"Content-Type": "application/json; charset=utf-8; charset=utf-8"}, body),
        (headers | {"Content-Type": "application/json; v=1, text/plain"}, body),
        (headers, body.decode("utf-8").encode("utf-16")),
        (headers, body.decode("utf-8").encode("utf-32")),
        (headers, b"\xef\xbb\xbf" + body),
    ]
    for index, (case_headers, content) in enumerate(invalid):
        response = client.post(
            path,
            headers=case_headers | {"Idempotency-Key": f"invalid-encoding-{index}"},
            content=content,
        )
        assert response.status_code == 422
        assert response.json() == {"detail": "Step reconciliation request is invalid"}

    duplicate_content_type = client.post(
        path,
        headers=list(headers.items()) + [("Content-Type", "application/json")],
        content=body,
    )
    assert duplicate_content_type.status_code == 422
    assert duplicate_content_type.json() == {
        "detail": "Step reconciliation request is invalid"
    }

    async def send_non_ows_content_type() -> httpx.Response:
        raw_headers = [
            (key.encode("ascii"), value.encode("ascii"))
            for key, value in headers.items()
            if key.lower() != "content-type"
        ] + [
            (b"content-type", b"application/json; charset=\xa0utf-8"),
            (
                b"x-cairn-internal-token",
                client.headers["X-Cairn-Internal-Token"].encode("ascii"),
            ),
        ]
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as raw_client:
            return await raw_client.post(path, headers=raw_headers, content=body)

    non_ows_content_type = asyncio.run(send_non_ows_content_type())
    assert non_ows_content_type.status_code == 422
    assert non_ows_content_type.json() == {
        "detail": "Step reconciliation request is invalid"
    }

    accepted = client.post(
        path,
        headers=headers | {"Content-Type": "Application/JSON ;\tCharset = UTF-8"},
        content=body,
    )
    assert accepted.status_code == 200, accepted.text
    replay = client.post(path, headers=headers, content=body)
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_batch_retry_approval_recovers_only_explicit_confirmed_targets_and_replays(
    client: TestClient,
) -> None:
    project_id = _project(client, "batch-retry-approval")
    step_ids = [_step(project_id) for _ in range(3)]
    claims = [
        _claim(client, project_id, step_id, f"batch-claim-{index}")
        for index, step_id in enumerate(step_ids)
    ]
    stopped = _status(client, project_id, "stopped", "batch-stop", 0)
    assert stopped.status_code == 200, stopped.text
    for claim in claims:
        confirm_test_execution_cleanup(client, project_id, claim)

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ? AND reconciliation_required = 1",
            (project_id,),
        ).fetchone()[0] == 3

    operator = _operator_client()
    approvals = [
        {
            "step_id": step_id,
            "execution_id": claim.headers["X-Rabbit-Execution-Id"],
            "generation": int(claim.headers["X-Rabbit-Generation"]),
            "note": f"Reviewed known dispatcher failure for {step_id}",
            "idempotency_key": f"batch-approval-{index}",
        }
        for index, (step_id, claim) in enumerate(zip(step_ids[:2], claims[:2], strict=True))
    ]
    request = {
        "headers": {"X-Rabbit-Expected-Project-Epoch": "1"},
        "json": {"approvals": approvals},
    }
    accepted = operator.post(f"/projects/{project_id}/retry-approvals", **request)
    assert accepted.status_code == 200, accepted.text
    assert [item["step_id"] for item in accepted.json()["approvals"]] == step_ids[:2]
    assert [item["generation"] for item in accepted.json()["approvals"]] == [3, 3]

    replay = operator.post(f"/projects/{project_id}/retry-approvals", **request)
    assert replay.status_code == 200
    assert replay.json() == accepted.json()
    with db.get_conn() as conn:
        flags = dict(conn.execute(
            "SELECT id, reconciliation_required FROM steps WHERE project_id = ? ORDER BY id",
            (project_id,),
        ))
        assert [row[0] for row in conn.execute(
            "SELECT type FROM events WHERE project_id = ? AND type = 'step.reconciled' ORDER BY event_seq",
            (project_id,),
        )] == ["step.reconciled", "step.reconciled"]
    assert flags == dict(zip(step_ids, [0, 0, 1], strict=True))

    individual = operator.post(
        f"/projects/{project_id}/steps/{step_ids[2]}/retry-approval",
        headers={
            "Idempotency-Key": "individual-approval-still-supported",
            "X-Rabbit-Expected-Project-Epoch": "1",
            "X-Rabbit-Execution-Id": claims[2].headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": claims[2].headers["X-Rabbit-Generation"],
        },
        json={"note": "Reviewed individual provider failure"},
    )
    assert individual.status_code == 200, individual.text
    operator.close()


def test_batch_retry_approval_rejects_unconfirmed_cleanup_without_partial_clear(
    client: TestClient,
) -> None:
    project_id = _project(client, "batch-retry-cleanup-gate")
    step_ids = [_step(project_id) for _ in range(2)]
    claims = [
        _claim(client, project_id, step_id, f"batch-gate-claim-{index}")
        for index, step_id in enumerate(step_ids)
    ]
    stopped = _status(client, project_id, "stopped", "batch-gate-stop", 0)
    assert stopped.status_code == 200, stopped.text
    confirm_test_execution_cleanup(client, project_id, claims[0])

    operator = _operator_client()
    rejected = operator.post(
        f"/projects/{project_id}/retry-approvals",
        headers={"X-Rabbit-Expected-Project-Epoch": "1"},
        json={"approvals": [
            {
                "step_id": step_id,
                "execution_id": claim.headers["X-Rabbit-Execution-Id"],
                "generation": int(claim.headers["X-Rabbit-Generation"]),
                "note": "Reviewed known dispatcher failure",
                "idempotency_key": f"cleanup-gated-{index}",
            }
            for index, (step_id, claim) in enumerate(zip(step_ids, claims, strict=True))
        ]},
    )
    assert rejected.status_code == 409
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ? AND reconciliation_required = 1",
            (project_id,),
        ).fetchone()[0] == 2
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()[0] == 0

    active_project = _project(client, "batch-retry-active-gate")
    quarantined_step, active_step = _step(active_project), _step(active_project)
    reviewed_claim = _claim(client, active_project, quarantined_step, "active-reviewed-claim")
    released = client.post(
        f"/projects/{active_project}/steps/{quarantined_step}/release",
        headers=_identity(reviewed_claim, "active-reviewed-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    confirm_test_execution_cleanup(client, active_project, reviewed_claim)
    active_claim = _claim(client, active_project, active_step, "still-active-claim")
    active_rejected = operator.post(
        f"/projects/{active_project}/retry-approvals",
        headers={"X-Rabbit-Expected-Project-Epoch": "0"},
        json={"approvals": [{
            "step_id": quarantined_step,
            "execution_id": reviewed_claim.headers["X-Rabbit-Execution-Id"],
            "generation": int(reviewed_claim.headers["X-Rabbit-Generation"]),
            "note": "Reviewed known dispatcher failure",
            "idempotency_key": "active-execution-gated",
        }]},
    )
    assert active_rejected.status_code == 409
    operator.close()
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (active_project, quarantined_step),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (active_claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()[0] == "claimed"


def test_retry_safe_reconciliation_is_e_only_and_replays_after_resume_and_claim(
    client: TestClient,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    cleanup = _cleanup(client, project_id, claim)
    assert cleanup.status_code == 200, cleanup.text

    resume_key = "resume-after-reconcile"
    assert _status(client, project_id, "active", resume_key, 1).status_code == 409
    with db.get_conn() as conn:
        before_project = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq, project_epoch "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
        before_execution = tuple(
            conn.execute(
                "SELECT status, cleanup_confirmed, finished_at, reason FROM executions "
                "WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        )
        before_fact_count = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,)
        ).fetchone()[0]

    note = "operator verified retry safety"
    first = _reconcile(client, project_id, step_id, claim, note=note)
    assert first.status_code == 200, first.text
    assert first.json() == {
        "project_id": project_id,
        "step_id": step_id,
        "execution_id": execution_id,
        "disposition": "retry_safe",
        "generation": 3,
        "event_seq": before_project[2] + 1,
    }
    assert first.headers["X-Rabbit-Execution-Id"] == execution_id
    assert first.headers["X-Rabbit-Project-Epoch"] == "1"
    assert first.headers["X-Rabbit-Generation"] == "3"
    assert first.headers["X-Rabbit-Receipt-Replayed"] == "false"

    with db.get_conn() as conn:
        after_project = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq, project_epoch "
                "FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()
        )
        step = tuple(
            conn.execute(
                "SELECT generation, reconciliation_required, to_fact_id, concluded_at, "
                "worker, active_execution_id FROM steps WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()
        )
        execution = tuple(
            conn.execute(
                "SELECT status, cleanup_confirmed, finished_at, reason FROM executions "
                "WHERE execution_id = ?",
                (execution_id,),
            ).fetchone()
        )
        event = conn.execute(
            "SELECT type, execution_id, actor_id, payload_json FROM events "
            "WHERE project_id = ? AND event_seq = ?",
            (project_id, first.json()["event_seq"]),
        ).fetchone()
        fact_count = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ?", (project_id,)
        ).fetchone()[0]
    assert after_project == (
        before_project[0],
        before_project[1],
        before_project[2] + 1,
        before_project[3],
    )
    assert step == (3, 0, None, None, None, None)
    assert execution == before_execution
    assert fact_count == before_fact_count
    assert (event["type"], event["execution_id"], event["actor_id"]) == (
        "step.reconciled",
        execution_id,
        "service:dispatcher",
    )
    payload = json.loads(event["payload_json"])
    assert payload["disposition"] == "retry_safe"
    assert payload["generation"] == 3
    assert payload["note_sha256"] == hashlib.sha256(note.encode()).hexdigest()
    assert note not in event["payload_json"]

    new_key = _reconcile(client, project_id, step_id, claim, key="new-key")
    assert new_key.status_code == 409
    assert new_key.json()["detail"] == "Step reconciliation conflict"

    resumed = _status(client, project_id, "active", resume_key, 1)
    assert resumed.status_code == 200, resumed.text
    successor = _claim(client, project_id, step_id, "successor-claim")
    assert successor.headers["X-Rabbit-Generation"] == "4"

    replay = _reconcile(client, project_id, step_id, claim)
    assert replay.status_code == 200, replay.text
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Project-Epoch"] == "1"
    assert replay.headers["X-Rabbit-Generation"] == "3"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    stale_writes = [
        client.post(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            headers=_identity(claim, "old-heartbeat"),
            json={"worker": "executor"},
        ),
        client.post(
            f"/projects/{project_id}/steps/{step_id}/conclude",
            headers=_identity(claim, "old-conclude"),
            json={"worker": "executor", "description": "late"},
        ),
        client.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=_identity(claim, "old-release"),
            json={"worker": "executor"},
        ),
    ]
    assert [response.status_code for response in stale_writes] == [409, 409, 409]


def test_operator_retry_resume_reconciles_multiple_steps_atomically_and_replays(
    client: TestClient,
) -> None:
    project_id = _project(client, "aggregate-auto-resume")
    step_ids = [_step(project_id), _step(project_id)]
    claims = [
        _claim(client, project_id, step_id, f"auto-claim-{index}")
        for index, step_id in enumerate(step_ids)
    ]
    stopped = _policy_status(client, project_id, "stopped", "auto-stop", 0)
    assert stopped.status_code == 200, stopped.text
    for index, claim in enumerate(claims):
        cleanup = _cleanup(client, project_id, claim, f"auto-cleanup-{index}")
        assert cleanup.status_code == 200, cleanup.text

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is True
    assert lifecycle.json()["interruption_policy"] == "operator_retry_on_resume"
    assert lifecycle.json()["auto_retry_candidate_count"] == 2
    assert all(
        execution["auto_retry_on_resume"]
        and not execution["retry_approval_required"]
        for execution in lifecycle.json()["executions"]
    )

    resumed = _status(client, project_id, "active", "aggregate-resume", 1)
    replay = _status(client, project_id, "active", "aggregate-resume", 1)
    assert resumed.status_code == replay.status_code == 200
    assert resumed.json()["project_epoch"] == 2
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        steps = conn.execute(
            "SELECT id, generation, reconciliation_required FROM steps "
            "WHERE project_id = ? ORDER BY id",
            (project_id,),
        ).fetchall()
        events = conn.execute(
            "SELECT type, execution_id, payload_json FROM events "
            "WHERE project_id = ? AND type IN ('step.reconciled', 'project.resumed') "
            "ORDER BY event_seq",
            (project_id,),
        ).fetchall()
    assert [tuple(step) for step in steps] == [
        (step_id, 3, 0) for step_id in sorted(step_ids)
    ]
    assert [event["type"] for event in events] == [
        "step.reconciled", "step.reconciled", "project.resumed",
    ]
    for event, step_id, claim in zip(events[:2], sorted(step_ids), claims, strict=True):
        payload = json.loads(event["payload_json"])
        assert payload["source"] == "operator_resume"
        assert payload["interruption_policy"] == "operator_retry_on_resume"
        assert payload["step_id"] == step_id
        assert payload["historical_generation"] == 1
        assert payload["generation"] == 3
        assert event["execution_id"] == claim.headers["X-Rabbit-Execution-Id"]


@pytest.mark.parametrize(
    "damage",
    [
        "actor", "submission_key", "source", "step_id", "execution_id_type",
        "knowledge_revision",
    ],
)
def test_policy_resume_replay_validates_retry_event_envelope(
    client: TestClient,
    damage: str,
) -> None:
    project_id = _project(client, f"retry-envelope-{damage}")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"retry-envelope-claim-{damage}")
    stopped = _policy_status(
        client, project_id, "stopped", f"retry-envelope-stop-{damage}", 0,
    )
    assert stopped.status_code == 200, stopped.text
    cleanup = _cleanup(
        client, project_id, claim, f"retry-envelope-cleanup-{damage}",
    )
    assert cleanup.status_code == 200, cleanup.text
    resume_key = f"retry-envelope-resume-{damage}"
    resumed = _status(client, project_id, "active", resume_key, 1)
    assert resumed.status_code == 200, resumed.text

    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT event_seq, execution_id, actor_id, created_at, payload_json "
            "FROM events WHERE project_id = ? "
            "AND type = 'step.reconciled' AND execution_id = ?",
            (project_id, claim.headers["X-Rabbit-Execution-Id"]),
        ).fetchone()
        if damage == "actor":
            conn.execute(
                "UPDATE events SET actor_id = 'user:damaged' "
                "WHERE project_id = ? AND event_seq = ?",
                (project_id, event["event_seq"]),
            )
        else:
            payload = json.loads(event["payload_json"])
            if damage == "submission_key":
                payload["resume_submission_key_sha256"] = "0" * 64
            elif damage == "source":
                payload["source"] = "manual"
            elif damage == "step_id":
                payload["step_id"] = "s999"
            elif damage == "execution_id_type":
                payload["execution_id"] = []
            else:
                payload["knowledge_revision"] += 1
            conn.execute(
                "UPDATE events SET payload_json = ? "
                "WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":"), sort_keys=True),
                    project_id,
                    event["event_seq"],
                ),
            )
        retry_rows = conn.execute(
            "SELECT event_seq, execution_id, actor_id, created_at, payload_json "
            "FROM events WHERE project_id = ? AND type = 'step.reconciled' "
            "ORDER BY event_seq",
            (project_id,),
        ).fetchall()
        retry_authority = [
            {
                "event_seq": row["event_seq"],
                "execution_id": row["execution_id"],
                "actor_id": row["actor_id"],
                "created_at": row["created_at"],
                "payload": json.loads(row["payload_json"]),
            }
            for row in retry_rows
        ]
        resume_event = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND type = 'project.resumed'",
            (project_id,),
        ).fetchone()
        resume_payload = json.loads(resume_event["payload_json"])
        resume_payload["retry_authority_sha256"] = _status_retry_authority_digest(
            retry_authority,
        )
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(resume_payload, separators=(",", ":"), sort_keys=True),
                project_id,
                resume_event["event_seq"],
            ),
        )

    replay = _status(client, project_id, "active", resume_key, 1)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


@pytest.mark.parametrize(
    "damage",
    [
        "created_at_utf8", "payload_json_utf8", "actor_id_utf8",
        "execution_id_utf8", "actor_id_integer", "execution_id_oversized",
    ],
)
def test_policy_resume_replay_bounds_retry_event_text_storage(
    client: TestClient,
    damage: str,
) -> None:
    project_id = _project(client, f"retry-storage-{damage}")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"retry-storage-claim-{damage}")
    stopped = _policy_status(
        client, project_id, "stopped", f"retry-storage-stop-{damage}", 0,
    )
    assert stopped.status_code == 200, stopped.text
    cleanup = _cleanup(
        client, project_id, claim, f"retry-storage-cleanup-{damage}",
    )
    assert cleanup.status_code == 200, cleanup.text
    resume_key = f"retry-storage-resume-{damage}"
    resumed = _status(client, project_id, "active", resume_key, 1)
    assert resumed.status_code == 200, resumed.text

    with db.get_conn() as conn:
        if damage.startswith("execution_id_"):
            conn.execute("PRAGMA foreign_keys = OFF")
        if damage.endswith("_utf8"):
            column = damage.removesuffix("_utf8")
            conn.execute(
                f"UPDATE events SET {column} = CAST(x'80' AS TEXT) "
                "WHERE project_id = ? AND type = 'step.reconciled'",
                (project_id,),
            )
        elif damage == "actor_id_integer":
            conn.execute(
                "UPDATE events SET actor_id = 7 "
                "WHERE project_id = ? AND type = 'step.reconciled'",
                (project_id,),
            )
        else:
            conn.execute(
                "UPDATE events SET execution_id = ? "
                "WHERE project_id = ? AND type = 'step.reconciled'",
                ("x" * 257, project_id),
            )

    replay = _status(client, project_id, "active", resume_key, 1)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


def test_migrated_policy_resume_replay_requires_valid_retry_timestamp(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_id = _project(client, "migrated-retry-timestamp")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "migrated-retry-timestamp-claim")
    stopped = _policy_status(
        client, project_id, "stopped", "migrated-retry-timestamp-stop", 0,
    )
    assert stopped.status_code == 200, stopped.text
    cleanup = _cleanup(
        client, project_id, claim, "migrated-retry-timestamp-cleanup",
    )
    assert cleanup.status_code == 200, cleanup.text
    resume_key = "migrated-retry-timestamp-resume"
    resumed = _status(client, project_id, "active", resume_key, 1)
    assert resumed.status_code == 200, resumed.text

    _remigrate_current_fixture_from_v9(monkeypatch)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE events SET created_at = CAST(x'80' AS TEXT) "
            "WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        )

    replay = _status(client, project_id, "active", resume_key, 1)
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"


@pytest.mark.parametrize(
    "damaged_id",
    [[], {}, True, "", "   ", "x" * 257, "different-execution"],
    ids=["array", "object", "boolean", "empty", "blank", "oversized", "mismatch"],
)
def test_migrated_policy_resume_replay_rejects_malformed_retry_execution_id(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    damaged_id: object,
) -> None:
    project_id = _project(client, f"migrated-retry-id-{type(damaged_id).__name__}")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "migrated-retry-id-claim")
    stopped = _policy_status(
        client, project_id, "stopped", "migrated-retry-id-stop", 0,
    )
    assert stopped.status_code == 200, stopped.text
    cleanup = _cleanup(
        client, project_id, claim, "migrated-retry-id-cleanup",
    )
    assert cleanup.status_code == 200, cleanup.text
    resumed = _status(
        client, project_id, "active", "migrated-retry-id-resume", 1,
    )
    assert resumed.status_code == 200, resumed.text

    _remigrate_current_fixture_from_v9(monkeypatch)
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()
        payload = json.loads(event["payload_json"])
        payload["execution_id"] = damaged_id
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
            (
                json.dumps(payload, separators=(",", ":"), sort_keys=True),
                project_id,
                event["event_seq"],
            ),
        )
        before = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT generation, reconciliation_required, active_execution_id, worker "
                "FROM steps WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )

    replay = _status(
        client, project_id, "active", "migrated-retry-id-resume", 1,
    )
    assert replay.status_code == 409
    assert replay.json()["detail"] == "Project status receipt is invalid"
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text

    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            tuple(conn.execute(
                "SELECT generation, reconciliation_required, active_execution_id, worker "
                "FROM steps WHERE project_id = ? AND id = ?",
                (project_id, step_id),
            ).fetchone()),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,),
            ).fetchone()[0],
        )
    assert after == before


@pytest.mark.parametrize("damage", ["event_digest", "receipt_revision"])
def test_policy_resume_rejects_damaged_stop_commitment(
    client: TestClient,
    damage: str,
) -> None:
    project_id = _project(client, f"damaged-stop-{damage}")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, f"damaged-stop-claim-{damage}")
    stopped = _policy_status(client, project_id, "stopped", f"damaged-stop-{damage}", 0)
    assert stopped.status_code == 200, stopped.text
    cleanup = _cleanup(client, project_id, claim, f"damaged-stop-cleanup-{damage}")
    assert cleanup.status_code == 200, cleanup.text

    with db.get_conn() as conn:
        if damage == "event_digest":
            row = conn.execute(
                "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
                "AND type = 'project.stopped' ORDER BY event_seq DESC LIMIT 1",
                (project_id,),
            ).fetchone()
            payload = json.loads(row["payload_json"])
            payload["status_receipt_sha256"] = (
                ("0" if payload["status_receipt_sha256"][0] != "0" else "1")
                + payload["status_receipt_sha256"][1:]
            )
            conn.execute(
                "UPDATE events SET payload_json = ? WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":"), sort_keys=True),
                    project_id,
                    row["event_seq"],
                ),
            )
        else:
            receipt = conn.execute(
                "SELECT response_meta_json FROM receipts WHERE project_id = ? "
                "AND submission_key = ?",
                (project_id, f"damaged-stop-{damage}"),
            ).fetchone()
            metadata = json.loads(receipt["response_meta_json"])
            metadata["planning_revision"] += 1
            conn.execute(
                "UPDATE receipts SET response_meta_json = ? WHERE project_id = ? "
                "AND submission_key = ?",
                (
                    json.dumps(metadata, separators=(",", ":"), sort_keys=True),
                    project_id,
                    f"damaged-stop-{damage}",
                ),
            )
        before_project = conn.execute(
            "SELECT project_epoch, status FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        before_step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "reconciliation_required" in lifecycle.json()["resume_blockers"]
    replay = _policy_status(
        client, project_id, "stopped", f"damaged-stop-{damage}", 0,
    )
    assert replay.status_code == 409
    resumed = _status(client, project_id, "active", f"damaged-resume-{damage}", 1)
    assert resumed.status_code == 409

    with db.get_conn() as conn:
        after_project = conn.execute(
            "SELECT project_epoch, status FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        after_step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(after_project) == tuple(before_project) == (1, "stopped")
    assert tuple(after_step) == tuple(before_step) == (2, 1)


@pytest.mark.parametrize("damage", ["digest", "missing_event", "retyped_event"])
def test_damaged_policy_stop_without_execution_cannot_resume_as_manual(
    client: TestClient,
    damage: str,
) -> None:
    project_id = _project(client, f"damaged-empty-policy-stop-{damage}")
    stopped = _policy_status(
        client, project_id, "stopped", "damaged-empty-policy-stop", 0,
    )
    assert stopped.status_code == 200, stopped.text

    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT event_seq, payload_json FROM events WHERE project_id = ? "
            "AND type = 'project.stopped' ORDER BY event_seq DESC LIMIT 1",
            (project_id,),
        ).fetchone()
        if damage == "digest":
            payload = json.loads(row["payload_json"])
            payload["status_receipt_sha256"] = "0" * 64
            conn.execute(
                "UPDATE events SET payload_json = ? "
                "WHERE project_id = ? AND event_seq = ?",
                (
                    json.dumps(payload, separators=(",", ":"), sort_keys=True),
                    project_id,
                    row["event_seq"],
                ),
            )
        elif damage == "missing_event":
            conn.execute(
                "DELETE FROM events WHERE project_id = ? AND event_seq = ?",
                (project_id, row["event_seq"]),
            )
        else:
            conn.execute(
                "UPDATE events SET type = 'test.unrelated' "
                "WHERE project_id = ? AND event_seq = ?",
                (project_id, row["event_seq"]),
            )
        before = tuple(conn.execute(
            "SELECT project_epoch, status, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert "legacy_protocol" in lifecycle.json()["resume_blockers"]
    resumed = _status(
        client, project_id, "active", "damaged-empty-manual-resume", 1,
    )
    assert resumed.status_code == 409

    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT project_epoch, status, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after == before


def test_auto_retry_projection_waits_for_unrelated_decision_cleanup(
    client: TestClient,
) -> None:
    project_id = _project(client, "mixed-cleanup-auto-resume")
    step_id = _step(project_id)
    execute_claim = _claim(client, project_id, step_id, "mixed-execute-claim")
    with seed_historical_execute_decision_overlap(execute_claim.headers["X-Rabbit-Execution-Id"]):
        decision_claim = _decision_claim(client, project_id, "mixed-decision-claim")
    stopped = _policy_status(client, project_id, "stopped", "mixed-stop", 0)
    assert stopped.status_code == 200, stopped.text
    execute_cleanup = _cleanup(
        client, project_id, execute_claim, "mixed-execute-cleanup", automatic=True,
    )
    assert execute_cleanup.status_code == 200, execute_cleanup.text

    blocked = client.get(f"/projects/{project_id}/lifecycle")
    assert blocked.status_code == 200, blocked.text
    blocked_body = blocked.json()
    assert blocked_body["can_resume"] is False
    assert blocked_body["resume_blockers"] == ["cleanup_unconfirmed"]
    assert blocked_body["auto_retry_candidate_count"] == 0
    by_kind = {execution["kind"]: execution for execution in blocked_body["executions"]}
    assert "execute" not in by_kind  # cleanup already made it an ordinary candidate
    assert by_kind["decide"]["blockers"] == ["cleanup_unconfirmed"]
    rejected_resume = _status(
        client, project_id, "active", "mixed-blocked-resume", 1
    )
    assert rejected_resume.status_code == 409
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(step) == (3, 0)

    decision_cleanup = _decision_cleanup(
        client, project_id, decision_claim, "mixed-decision-cleanup"
    )
    assert decision_cleanup.status_code == 200, decision_cleanup.text
    ready = client.get(f"/projects/{project_id}/lifecycle")
    assert ready.status_code == 200, ready.text
    ready_body = ready.json()
    assert ready_body["can_resume"] is True
    assert ready_body["resume_blockers"] == []
    assert ready_body["auto_retry_candidate_count"] == 0
    assert ready_body["executions"] == []


def test_concurrent_distinct_operator_resumes_commit_one_aggregate_transition(
    client: TestClient,
) -> None:
    project_id = _project(client, "concurrent-aggregate-auto-resume")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "concurrent-auto-claim")
    assert _policy_status(
        client, project_id, "stopped", "concurrent-auto-stop", 0
    ).status_code == 200
    assert _cleanup(
        client, project_id, claim, "concurrent-auto-cleanup"
    ).status_code == 200
    barrier = threading.Barrier(2)

    def submit(key: str) -> httpx.Response:
        barrier.wait(timeout=5)
        return _status(client, project_id, "active", key, 1)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in [
            pool.submit(submit, "distinct-resume-a"),
            pool.submit(submit, "distinct-resume-b"),
        ]]
    assert sorted(response.status_code for response in responses) == [200, 409]
    with db.get_conn() as conn:
        project = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?", (project_id, step_id),
        ).fetchone()
        reconciled_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()[0]
        resume_receipts = conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE project_id = ? "
            "AND submission_key IN ('distinct-resume-a', 'distinct-resume-b')",
            (project_id,),
        ).fetchone()[0]
    assert tuple(project) == ("active", 2)
    assert tuple(step) == (3, 0)
    assert reconciled_count == 1
    assert resume_receipts == 1


@pytest.mark.parametrize("unsafe_effect", ["fact", "artifact"])
def test_operator_retry_resume_mixed_unsafe_candidate_mutates_nothing(
    client: TestClient,
    unsafe_effect: str,
) -> None:
    project_id = _project(client, f"aggregate-auto-blocked-{unsafe_effect}")
    step_ids = [_step(project_id), _step(project_id)]
    claims = [
        _claim(client, project_id, step_id, f"blocked-claim-{index}")
        for index, step_id in enumerate(step_ids)
    ]
    assert _policy_status(client, project_id, "stopped", "blocked-stop", 0).status_code == 200
    for index, claim in enumerate(claims):
        assert _cleanup(
            client, project_id, claim, f"blocked-cleanup-{index}"
        ).status_code == 200
    with db.get_conn() as conn:
        if unsafe_effect == "fact":
            conn.execute(
                "INSERT INTO facts (id, project_id, description, producer_step_id, "
                "producer_execution_id, kind, created_at) VALUES "
                "('f999', ?, 'unsafe historical effect', ?, ?, 'observation', ?)",
                (
                    project_id,
                    step_ids[1],
                    claims[1].headers["X-Rabbit-Execution-Id"],
                    utcnow(),
                ),
            )
        else:
            content = b"untrusted artifact"
            conn.execute(
                "INSERT INTO artifacts (artifact_id, project_id, execution_id, kind, "
                "media_type, byte_length, sha256, content, redaction, provenance_json, "
                "created_at) VALUES (?, ?, ?, 'diagnostic', 'text/plain', ?, ?, ?, "
                "'none', NULL, ?)",
                (
                    "art_" + "f" * 32,
                    project_id,
                    claims[1].headers["X-Rabbit-Execution-Id"],
                    len(content),
                    hashlib.sha256(content).hexdigest(),
                    content,
                    utcnow(),
                ),
            )
        before = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            [tuple(row) for row in conn.execute(
                "SELECT id, generation, reconciliation_required FROM steps "
                "WHERE project_id = ? ORDER BY id",
                (project_id,),
            )],
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle").json()
    assert lifecycle["can_resume"] is False
    assert lifecycle["auto_retry_candidate_count"] == 0
    blocked = _status(client, project_id, "active", "blocked-resume", 1)
    assert blocked.status_code == 409
    with db.get_conn() as conn:
        after = (
            tuple(conn.execute(
                "SELECT status, project_epoch, event_seq FROM projects WHERE id = ?",
                (project_id,),
            ).fetchone()),
            [tuple(row) for row in conn.execute(
                "SELECT id, generation, reconciliation_required FROM steps "
                "WHERE project_id = ? ORDER BY id",
                (project_id,),
            )],
        )
        auto_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()[0]
    assert after == before
    assert auto_events == 0


def test_session_operator_approves_each_retry_then_resumes_separately(
    client: TestClient,
) -> None:
    project_id = _project(client, "operator-retry-approval")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    operator = _operator_client()
    approval_path = f"/projects/{project_id}/steps/{step_id}/retry-approval"
    headers = {
        "Idempotency-Key": "operator-step-approval",
        "X-Rabbit-Expected-Project-Epoch": "1",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    mismatched = operator.post(
        approval_path,
        headers={
            **headers,
            "Idempotency-Key": "mismatched-reviewed-execution",
            "X-Rabbit-Execution-Id": "00000000-0000-0000-0000-000000000001",
        },
        json={"note": "This approval must not select a different execution."},
    )
    wrong_generation = operator.post(
        approval_path,
        headers={
            **headers,
            "Idempotency-Key": "mismatched-reviewed-generation",
            "X-Rabbit-Generation": "99",
        },
        json={"note": "This approval must not select a different generation."},
    )
    assert mismatched.status_code == wrong_generation.status_code == 409
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT reconciliation_required FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()[0] == 0

    approved = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    replay = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )

    assert approved.status_code == replay.status_code == 200
    assert approved.json() == replay.json()
    assert approved.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert approved.json()["step_id"] == step_id
    with db.get_conn() as conn:
        event = conn.execute(
            "SELECT actor_id FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()
    assert event["actor_id"].startswith("user:")

    still_stopped = operator.get(f"/projects/{project_id}/lifecycle").json()
    assert still_stopped["project_status"] == "stopped"
    assert still_stopped["can_resume"] is True
    resumed = operator.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "operator-separate-resume",
            "X-Rabbit-Expected-Project-Epoch": "1",
        },
        json={"status": "active"},
    )
    assert resumed.status_code == 200, resumed.text
    assert resumed.json()["project_epoch"] == 2
    active_replay = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert active_replay.status_code == 200, active_replay.text
    assert active_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    restopped = operator.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "operator-second-stop",
            "X-Rabbit-Expected-Project-Epoch": "2",
        },
        json={"status": "stopped"},
    )
    assert restopped.status_code == 200, restopped.text
    assert restopped.json()["project_epoch"] == 3

    historical_replay = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert historical_replay.status_code == 200, historical_replay.text
    assert historical_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET status = 'completed' WHERE id = ?",
            (project_id,),
        )
    completed_replay = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert completed_replay.status_code == 200, completed_replay.text
    assert completed_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET project_epoch = ? WHERE execution_id = ?",
            (2**53, claim.headers["X-Rabbit-Execution-Id"]),
        )
    invalid_historical_epoch = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert invalid_historical_epoch.status_code == 409
    assert invalid_historical_epoch.json() == {
        "detail": {"code": "reconciliation_receipt_unverifiable"},
    }
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET project_epoch = ? WHERE execution_id = ?",
            (
                int(claim.headers["X-Rabbit-Project-Epoch"]),
                claim.headers["X-Rabbit-Execution-Id"],
            ),
        )
        conn.execute(
            "UPDATE receipts SET submission_key = CAST(submission_key AS BLOB) "
            "WHERE project_id = ? AND submission_key = 'operator-step-approval'",
            (project_id,),
        )
    malformed_identity = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert malformed_identity.status_code == 409
    assert malformed_identity.json() == {
        "detail": {"code": "reconciliation_receipt_unverifiable"},
    }

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE receipts SET submission_key = CAST(submission_key AS TEXT), "
            "response_meta_json = '[]' WHERE project_id = ? "
            "AND submission_key = CAST('operator-step-approval' AS BLOB)",
            (project_id,),
        )
    unverifiable = operator.post(
        approval_path,
        headers=headers,
        json={"note": "I reviewed this interrupted Step and approve a retry."},
    )
    assert unverifiable.status_code == 409
    assert unverifiable.json() == {
        "detail": {"code": "reconciliation_receipt_unverifiable"},
    }
    operator.close()


def test_concurrent_operator_approval_replays_the_committed_receipt(
    client: TestClient,
) -> None:
    project_id = _project(client, "concurrent-operator-retry-approval")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    operator = _operator_client()
    path = f"/projects/{project_id}/steps/{step_id}/retry-approval"
    headers = {
        "Idempotency-Key": "concurrent-operator-step-approval",
        "X-Rabbit-Expected-Project-Epoch": "1",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    barrier = threading.Barrier(2)

    def submit() -> httpx.Response:
        barrier.wait(timeout=5)
        return operator.post(
            path,
            headers=headers,
            json={"note": "I reviewed this interrupted Step and approve a retry."},
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = [future.result(timeout=10) for future in [
            pool.submit(submit),
            pool.submit(submit),
        ]]

    assert [response.status_code for response in responses] == [200, 200]
    assert {response.headers["X-Rabbit-Receipt-Replayed"] for response in responses} == {
        "false",
        "true",
    }
    assert responses[0].json() == responses[1].json()
    operator.close()


def test_lifecycle_projection_separates_cleanup_retry_approval_and_resume(
    client: TestClient,
) -> None:
    project_id = _project(client, "lifecycle-projection")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    blocked = client.get(f"/projects/{project_id}/lifecycle")
    assert blocked.status_code == 200, blocked.text
    assert blocked.json() == {
        "project_id": project_id,
        "project_status": "stopped",
        "project_epoch": 1,
        "progress_state": "attention_required",
        "can_resume": False,
        "autonomous_work_available": False,
        "interruption_policy": "manual",
        "auto_retry_candidate_count": 0,
        "resume_blockers": ["cleanup_unconfirmed", "reconciliation_required"],
        "executions": [{
            "execution_id": execution_id,
            "kind": "execute",
            "step_id": step_id,
            "step_description": "inspect",
            "step_abandoned": False,
            "step_reconciliation_required": True,
            "retry_decline_allowed": False,
            "retire_allowed": False,
            "worker": "executor",
            "generation": 1,
            "status": "cancelled",
            "reason": "project_stopped",
            "cleanup_confirmed": False,
            "cleanup_resolution": "unresolved",
            "trace_available": False,
            "blockers": ["cleanup_unconfirmed", "reconciliation_required"],
            "retry_approval_required": True,
            "auto_retry_on_resume": False,
        }],
    }

    assert _cleanup(client, project_id, claim).status_code == 200
    cleaned = client.get(f"/projects/{project_id}/lifecycle").json()
    assert cleaned["resume_blockers"] == ["reconciliation_required"]
    assert cleaned["executions"][0]["retry_approval_required"] is True
    assert cleaned["executions"][0]["retire_allowed"] is False
    assert cleaned["executions"][0]["cleanup_confirmed"] is True
    assert cleaned["executions"][0]["cleanup_resolution"] == "trusted_supervisor"

    assert _reconcile(client, project_id, step_id, claim).status_code == 200
    ready = client.get(f"/projects/{project_id}/lifecycle").json()
    assert ready["progress_state"] == "stopped"
    assert ready["can_resume"] is True
    assert ready["resume_blockers"] == []
    assert ready["executions"] == []


def test_active_project_without_running_or_queued_work_requires_attention(
    client: TestClient,
) -> None:
    project_id = _project(client, "active-terminal-limitation")
    with db.get_conn() as conn:
        tip = conn.execute(
            "SELECT knowledge_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = ?, "
            "acknowledged_decision_event_seq = ? WHERE id = ?",
            (tip["knowledge_revision"], tip["event_seq"], project_id),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    assert body["project_status"] == "active"
    assert body["progress_state"] == "attention_required"
    assert body["autonomous_work_available"] is False
    assert body["resume_blockers"] == []
    assert body["executions"] == []


def test_active_project_does_not_treat_successful_unsupported_cleanup_as_attention(
    client: TestClient,
) -> None:
    project_id = _project(client, "active-success-cleanup")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET status = 'succeeded' WHERE execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    assert body["project_status"] == "active"
    assert body["progress_state"] == "ready"
    assert body["resume_blockers"] == ["cleanup_unconfirmed"]
    assert body["executions"][0]["blockers"] == ["cleanup_unconfirmed"]


def test_active_sole_quarantine_requires_attention_without_autonomous_work(
    client: TestClient,
) -> None:
    project_id = _project(client, "active-sole-quarantine")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "active-sole-claim")
    released = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_identity(claim, "active-sole-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    with db.get_conn() as conn:
        tip = conn.execute(
            "SELECT knowledge_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = ?, "
            "acknowledged_decision_event_seq = ? WHERE id = ?",
            (tip["knowledge_revision"], tip["event_seq"], project_id),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    assert body["project_status"] == "active"
    assert body["progress_state"] == "attention_required"
    assert body["autonomous_work_available"] is False
    assert body["resume_blockers"] == [
        "cleanup_unconfirmed", "reconciliation_required",
    ]
    execution = next(item for item in body["executions"] if item["step_id"] == step_id)
    assert execution["retry_approval_required"] is True
    assert execution["step_reconciliation_required"] is True
    assert execution["retry_decline_allowed"] is True


def test_released_execute_with_published_fact_keeps_explicit_passive_quarantine(
    client: TestClient,
) -> None:
    project_id = _project(client, "published-fact-quarantine")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "published-fact-claim")
    published = client.post(
        f"/projects/{project_id}/steps/{step_id}/facts",
        headers=_identity(claim, "published-fact"),
        json={
            "description": "bounded result",
            "kind": "inference",
            "source_fact_ids": ["origin"],
            "artifact_ids": [],
        },
    )
    assert published.status_code == 200, published.text
    released = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_identity(claim, "published-fact-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    assert body["progress_state"] == "ready"
    assert body["autonomous_work_available"] is True
    assert body["resume_blockers"] == [
        "cleanup_unconfirmed", "reconciliation_required",
    ]
    execution = next(item for item in body["executions"] if item["step_id"] == step_id)
    assert execution["step_reconciliation_required"] is True
    assert execution["retry_approval_required"] is False
    assert execution["retry_decline_allowed"] is False
    assert execution["blockers"] == ["cleanup_unconfirmed"]


def test_reopen_projects_historical_quarantine_without_unusable_decline_action(
    client: TestClient,
) -> None:
    project_id = _project(client, "reopened-quarantine")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "reopened-quarantine-claim")
    released = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_identity(claim, "reopened-quarantine-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    completed = client.post(
        f"/projects/{project_id}/goals/{goal_id}/complete",
        json={"from": ["origin"], "description": "done", "worker": "decider"},
    )
    assert completed.status_code == 200, completed.text
    confirm_test_execution_cleanup(client, project_id, claim)
    reopened = client.post(
        f"/projects/{project_id}/reopen",
        json={"description": "review more work", "creator": "human"},
    )
    assert reopened.status_code == 200, reopened.text

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    execution = next(item for item in body["executions"] if item["step_id"] == step_id)
    assert execution["step_reconciliation_required"] is True
    assert execution["retry_approval_required"] is True
    assert execution["retry_decline_allowed"] is False
    assert body["autonomous_work_available"] is True


def test_active_quarantined_step_is_review_pending_not_globally_blocked(
    client: TestClient,
) -> None:
    project_id = _project(client, "active-quarantine-review")
    interrupted_step_id = _step(project_id)
    claim = _claim(client, project_id, interrupted_step_id)
    released = client.post(
        f"/projects/{project_id}/steps/{interrupted_step_id}/release",
        headers=_identity(claim, "active-quarantine-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    replacement_step_id = _step(project_id)
    with db.get_conn() as conn:
        tip = conn.execute(
            "SELECT knowledge_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = ?, "
            "acknowledged_decision_event_seq = ? WHERE id = ?",
            (tip["knowledge_revision"], tip["event_seq"], project_id),
        )

    pending = client.get(f"/projects/{project_id}/lifecycle")
    assert pending.status_code == 200, pending.text
    pending_body = pending.json()
    assert pending_body["project_status"] == "active"
    assert pending_body["progress_state"] == "ready"
    assert pending_body["autonomous_work_available"] is True
    assert pending_body["resume_blockers"] == [
        "cleanup_unconfirmed", "reconciliation_required",
    ]
    interrupted = next(
        execution
        for execution in pending_body["executions"]
        if execution["step_id"] == interrupted_step_id
    )
    assert interrupted["retry_approval_required"] is True
    assert interrupted["step_abandoned"] is False
    assert interrupted["step_reconciliation_required"] is True
    assert interrupted["retry_decline_allowed"] is True
    assert interrupted["retire_allowed"] is False
    assert interrupted["blockers"] == [
        "cleanup_unconfirmed", "reconciliation_required",
    ]

    unfenced_patch = client.patch(
        f"/projects/{project_id}/steps/{interrupted_step_id}",
        json={"abandoned": True},
    )
    assert unfenced_patch.status_code == 409

    operator = _operator_client()
    decline_path = f"/projects/{project_id}/steps/{interrupted_step_id}/retry-decline"
    decline_headers = {
        "X-Rabbit-Expected-Project-Epoch": "0",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    wrong_execution = operator.post(
        decline_path,
        headers={
            **decline_headers,
            "X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000099",
        },
    )
    wrong_generation = operator.post(
        decline_path,
        headers={**decline_headers, "X-Rabbit-Generation": "99"},
    )
    assert wrong_execution.status_code == wrong_generation.status_code == 409

    abandoned = operator.post(
        decline_path,
        headers=decline_headers,
    )
    assert abandoned.status_code == 200, abandoned.text
    assert abandoned.json()["abandoned"] is True
    operator.close()
    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT abandoned, reconciliation_required, generation, active_execution_id "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, interrupted_step_id),
        ).fetchone()
        event = conn.execute(
            "SELECT actor_id, payload_json FROM events WHERE project_id = ? "
            "AND type = 'step.retry_declined'",
            (project_id,),
        ).fetchone()
    assert tuple(stored) == (1, 0, 2, None)
    assert event["actor_id"].startswith("user:")
    assert json.loads(event["payload_json"]) == {
        "action": "decline_retry",
        "changed_fields": ["abandoned", "reconciliation_required"],
        "execution_id": claim.headers["X-Rabbit-Execution-Id"],
        "generation": 1,
        "project_epoch": 0,
        "step_id": interrupted_step_id,
    }

    resolved = client.get(f"/projects/{project_id}/lifecycle").json()
    assert resolved["progress_state"] == "ready"
    assert resolved["autonomous_work_available"] is True
    assert resolved["resume_blockers"] == ["cleanup_unconfirmed"]
    assert all(
        execution["retry_approval_required"] is False
        for execution in resolved["executions"]
    )
    resolved_interrupted = next(
        execution
        for execution in resolved["executions"]
        if execution["step_id"] == interrupted_step_id
    )
    assert resolved_interrupted["step_abandoned"] is True
    assert resolved_interrupted["step_reconciliation_required"] is False
    assert resolved_interrupted["retry_decline_allowed"] is False
    assert client.post(
        f"/projects/{project_id}/steps/{interrupted_step_id}/claim",
        headers={"Idempotency-Key": "abandoned-successor"},
        json={"worker": "executor"},
    ).status_code == 409
    assert client.post(
        f"/projects/{project_id}/steps/{replacement_step_id}/claim",
        headers={"Idempotency-Key": "replacement-successor"},
        json={"worker": "executor"},
    ).status_code == 200


def test_retry_decline_retires_fact_producing_cancelled_execute_and_unblocks_resume(
    client: TestClient,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/steps/{step_id}"
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO scoped_counters (project_id, kind, value) VALUES (?, 'fact', 998)",
            (project_id,),
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, execution_id, kind, media_type, "
            "byte_length, sha256, content, redaction, created_at) "
            "VALUES ('retire-artifact', ?, ?, 'tool_output', 'text/plain', 0, ?, X'', 'none', ?)",
            (project_id, execution_id, hashlib.sha256(b"").hexdigest(), utcnow()),
        )
    drafts = (
        ("f999", ["origin"], ["retire-artifact"]),
        ("f1000", ["f999"], []),
    )
    for fact_id, sources, artifacts in drafts:
        published = client.post(
            f"{path}/facts",
            headers=_identity(claim, f"publish-{fact_id}"),
            json={
                "description": f"evidence {fact_id}", "kind": "inference",
                "source_fact_ids": sources, "artifact_ids": artifacts,
            },
        )
        assert published.status_code == 200, published.text
        assert published.json()["id"] == fact_id

    live = client.get(f"/projects/{project_id}/lifecycle").json()["executions"][0]
    assert live["execution_id"] == execution_id
    assert live["retire_allowed"] is False
    stopped = _policy_status(client, project_id, "stopped", "retire-stop", 0)
    assert stopped.status_code == 200, stopped.text
    unclean = client.get(f"/projects/{project_id}/lifecycle").json()["executions"][0]
    assert unclean["retire_allowed"] is False
    assert _cleanup(client, project_id, claim).status_code == 200
    assert _status(client, project_id, "active", "retire-resume", 1).status_code == 409

    def stored_evidence():
        with db.get_conn() as conn:
            return {
                table: [tuple(row) for row in conn.execute(
                    f"SELECT * FROM {table} WHERE project_id = ? ORDER BY rowid", (project_id,),
                )]
                for table in ("facts", "fact_sources", "fact_artifacts", "receipts", "executions")
            }

    before = stored_evidence()
    with _operator_client() as operator:
        lifecycle = operator.get(f"/projects/{project_id}/lifecycle").json()
        assert lifecycle["resume_blockers"] == ["reconciliation_required"]
        assert lifecycle["can_resume"] is False
        assert lifecycle["auto_retry_candidate_count"] == 0
        (eligible,) = lifecycle["executions"]
        assert eligible["execution_id"] == execution_id
        assert eligible["retire_allowed"] is True
        assert eligible["retry_approval_required"] is False
        assert eligible["retry_decline_allowed"] is False
        detail = operator.get(f"/projects/{project_id}").json()
        assert detail["project"]["project_epoch"] == lifecycle["project_epoch"]
        assert eligible["step_id"] in detail["reconciliation_required_step_ids"]
        assert {fact["id"] for fact in detail["facts"] if (
            fact["producer_execution_id"] == eligible["execution_id"]
            and fact["producer_step_id"] == eligible["step_id"]
        )} == {"f999", "f1000"}
        decline_path = f"/projects/{lifecycle['project_id']}/steps/{eligible['step_id']}/retry-decline"
        decline_headers = {
            "X-Rabbit-Expected-Project-Epoch": str(lifecycle["project_epoch"]),
            "X-Rabbit-Execution-Id": eligible["execution_id"],
            "X-Rabbit-Generation": str(eligible["generation"]),
        }
        approval = operator.post(
            f"{path}/retry-approval",
            headers=decline_headers | {"Idempotency-Key": "retire-retry-approval"},
            json={"note": "Check that published evidence still prevents retry."},
        )
        assert approval.status_code == 409, approval.text
        assert client.post(decline_path, headers=decline_headers).status_code == 403
        stale = operator.post(
            decline_path, headers=decline_headers | {"X-Rabbit-Expected-Project-Epoch": "0"},
        )
        assert stale.status_code == 409, stale.text

        retired = operator.post(decline_path, headers=decline_headers)
        assert retired.status_code == 200, retired.text
        assert retired.json()["to"] == "f1000"
        assert retired.json()["concluded_at"] is not None
        assert retired.json()["abandoned"] is False
        assert operator.post(decline_path, headers=decline_headers).status_code == 409
        ready = operator.get(f"/projects/{project_id}/lifecycle").json()
        assert ready["project_status"] == "stopped"
        assert ready["can_resume"] is True
        assert ready["resume_blockers"] == []
        assert ready["executions"] == []

    assert stored_evidence() == before
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT to_fact_id, concluded_at, abandoned, reconciliation_required, generation, "
            "active_execution_id FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
        events = conn.execute(
            "SELECT event_seq, actor_id, created_at, payload_json FROM events "
            "WHERE project_id = ? AND type = 'step.retired'",
            (project_id,),
        ).fetchall()
        assert len(events) == 1
        event = events[0]
        assert tuple(step) == ("f1000", event["created_at"], 0, 0, 2, None)
        assert event["actor_id"].startswith("user:")
        payload = json.loads(event["payload_json"])
        assert payload["disposition"] == "retired_without_retry"
        assert payload["execution_id"] == execution_id
        assert payload["step_id"] == step_id
        assert payload["fact_id"] == "f1000"
        assert not decision_event_pending(conn, project_id, event["event_seq"] - 1)

    resumed = _status(client, project_id, "active", "retire-resume", 1)
    assert resumed.status_code == 200, resumed.text
    assert resumed.json()["project_epoch"] == 2
    claim_again = client.post(
        f"{path}/claim", headers={"Idempotency-Key": "retired-step-claim"},
        json={"worker": "executor"},
    )
    assert claim_again.status_code == 409, claim_again.text


@pytest.mark.parametrize("rewrite", [
    "to_fact_id=NULL, concluded_at=NULL", "to_fact_id='origin'", "concluded_at='other'",
    "generation=generation+1", "reconciliation_required=1", "abandoned=1", "worker='other'",
    "active_execution_id='other'",
])
def test_retirement_rolls_back_if_final_step_differs_from_review(client, rewrite):
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id)
    path = f"/projects/{project_id}/steps/{step_id}"
    fact = client.post(f"{path}/facts", headers=_identity(claim, "publish-before-stop"),
                       json={"description": "evidence", "kind": "inference", "source_fact_ids": ["origin"]})
    assert fact.status_code == 200, fact.text
    assert _status(client, project_id, "stopped", "retire-stop", 0).status_code == 200
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        before_step = conn.execute("SELECT * FROM steps WHERE id=? AND project_id=?", (step_id, project_id)).fetchone()
        before_project = conn.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
        conn.execute("CREATE TRIGGER rewrite_retirement AFTER INSERT ON events WHEN NEW.type='step.retired' "
                     f"BEGIN UPDATE steps SET {rewrite} WHERE project_id=NEW.project_id; END")

    with _operator_client() as operator:
        retired = operator.post(f"{path}/retry-decline", headers={
            "X-Rabbit-Expected-Project-Epoch": "1", "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        })
    assert retired.status_code == 409, retired.text
    with db.get_conn() as conn:
        assert conn.execute("SELECT * FROM steps WHERE id=? AND project_id=?", (step_id, project_id)).fetchone() == before_step
        assert conn.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone() == before_project
        assert conn.execute("SELECT COUNT(*) FROM events WHERE type='step.retired'").fetchone()[0] == 0


def test_retry_decline_fact_producing_expired_execute_requires_exact_cleanup_attestation(
    client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    path = f"/projects/{project_id}/steps/{step_id}"
    published = client.post(
        f"{path}/facts", headers=_identity(claim, "publish-before-expiry"),
        json={"description": "evidence", "kind": "inference", "source_fact_ids": ["origin"]},
    )
    assert published.status_code == 200, published.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' WHERE execution_id = ?",
            (execution_id,),
        )
    expired = client.get(f"/projects/{project_id}/lifecycle").json()["executions"][0]
    assert expired["status"] == "expired"
    assert expired["retire_allowed"] is False
    assert _status(client, project_id, "stopped", "retire-expired-stop", 0).status_code == 200
    decline_headers = {
        "X-Rabbit-Expected-Project-Epoch": "1",
        "X-Rabbit-Execution-Id": execution_id,
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    with _operator_client() as operator:
        unclean = operator.post(f"{path}/retry-decline", headers=decline_headers)
        assert unclean.status_code == 409, unclean.text
        with db.get_conn() as conn:
            finished_at = conn.execute(
                "SELECT finished_at FROM executions WHERE execution_id = ?", (execution_id,),
            ).fetchone()[0]
        boot = cleanup_recovery.HostBoot(
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            datetime.fromisoformat(finished_at) + timedelta(seconds=1),
        )
        monkeypatch.setattr(cleanup_recovery, "current_linux_boot", lambda: boot)
        monkeypatch.setattr(cleanup_recovery, "utcnow", lambda: boot.booted_at.strftime("%Y-%m-%dT%H:%M:%SZ"))
        attested = cleanup_recovery.attest_host_reboot(
            execution_id=execution_id, expected_project_id=project_id, expected_boot_id=boot.boot_id,
            operator_id="operator:test", idempotency_key="attest-retire-expired",
            note="host boundary verified", confirm_host_boundary=True,
        )
        assert attested["cleanup_confirmed"] is False
        scope = f"cleanup-recovery:{execution_id}"
        with db.get_conn() as conn:
            receipt_body = conn.execute(
                "SELECT response_body_json FROM receipts WHERE scope_key = ?", (scope,),
            ).fetchone()[0]
            conn.execute("UPDATE receipts SET response_body_json = '{}' WHERE scope_key = ?", (scope,))
        broken = client.get(f"/projects/{project_id}/lifecycle").json()["executions"][0]
        assert broken["cleanup_resolution"] == "unresolved"
        assert broken["retire_allowed"] is False
        broken_attestation = operator.post(f"{path}/retry-decline", headers=decline_headers)
        assert broken_attestation.status_code == 409, broken_attestation.text
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE receipts SET response_body_json = ? WHERE scope_key = ?", (receipt_body, scope),
            )
        lifecycle = client.get(f"/projects/{project_id}/lifecycle").json()
        assert lifecycle["can_resume"] is False
        (eligible,) = lifecycle["executions"]
        assert eligible["cleanup_confirmed"] is False
        assert eligible["cleanup_resolution"] == "host_reboot_attestation"
        assert eligible["retire_allowed"] is True
        retired = operator.post(f"{path}/retry-decline", headers=decline_headers)
        assert retired.status_code == 200, retired.text
        assert retired.json()["to"] == published.json()["id"]
    assert _status(client, project_id, "active", "retire-expired-resume", 1).status_code == 200


@pytest.mark.parametrize("ineligible_update", [
    "UPDATE facts SET producer_step_id = NULL WHERE project_id = ? AND id = 'f002'",
    "UPDATE executions SET project_epoch = 1 WHERE project_id = ?",
    "UPDATE steps SET active_execution_id = 'other-execution' WHERE project_id = ?",
    "UPDATE steps SET generation = generation + 1 WHERE project_id = ?",
    "UPDATE projects SET protocol_mode = 'legacy' WHERE id = ?",
], ids=["latest-fact-provenance", "historical-epoch", "active-pointer", "fenced-generation", "protocol"])
def test_lifecycle_retire_allowed_matches_disposition_fences(
    client: TestClient, ineligible_update: str,
) -> None:
    project_id = _project(client)
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id)
    path = f"/projects/{project_id}/steps/{step_id}"
    for fact_id in ("f001", "f002"):
        published = client.post(
            f"{path}/facts", headers=_identity(claim, f"publish-{fact_id}"),
            json={"description": "evidence", "kind": "inference", "source_fact_ids": ["origin"]},
        )
        assert published.json()["id"] == fact_id
    assert _status(client, project_id, "stopped", "stop", 0).status_code == 200
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        conn.execute(ineligible_update, (project_id,))
    lifecycle = client.get(f"/projects/{project_id}/lifecycle").json()
    assert not any(execution["retire_allowed"] for execution in lifecycle["executions"])
    with _operator_client() as operator:
        response = operator.post(f"{path}/retry-decline", headers={
            "X-Rabbit-Expected-Project-Epoch": str(lifecycle["project_epoch"]),
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        })
        assert response.status_code == 409, response.text


def test_delayed_retry_decline_cannot_abandon_an_approved_successor(
    client: TestClient,
) -> None:
    project_id = _project(client, "stale-retry-decline")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "stale-decline-claim")
    released = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=_identity(claim, "stale-decline-release"),
        json={"worker": "executor"},
    )
    assert released.status_code == 200, released.text
    delayed_headers = {
        "X-Rabbit-Expected-Project-Epoch": "0",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }

    assert _status(client, project_id, "stopped", "stale-decline-stop", 0).status_code == 200
    assert _cleanup(client, project_id, claim).status_code == 200
    operator = _operator_client()
    approved = operator.post(
        f"/projects/{project_id}/steps/{step_id}/retry-approval",
        headers={
            "Idempotency-Key": "stale-decline-approval",
            "X-Rabbit-Expected-Project-Epoch": "1",
            "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"note": "Reviewed before resuming the successor."},
    )
    assert approved.status_code == 200, approved.text
    resumed = _status(client, project_id, "active", "stale-decline-resume", 1)
    assert resumed.status_code == 200, resumed.text

    delayed = operator.post(
        f"/projects/{project_id}/steps/{step_id}/retry-decline",
        headers=delayed_headers,
    )
    assert delayed.status_code == 409
    operator.close()
    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT abandoned, reconciliation_required, generation "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(stored) == (0, 0, 3)


def test_lifecycle_and_resume_share_orphan_reconciliation_blocker(
    client: TestClient,
) -> None:
    project_id = _project(client, "orphan-reconciliation")
    step_id = _step(project_id)
    stopped = _status(client, project_id, "stopped", "orphan-stop", 0)
    assert stopped.status_code == 200, stopped.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET reconciliation_required = 1 "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["resume_blockers"] == ["reconciliation_required"]
    assert lifecycle.json()["can_resume"] is False
    assert lifecycle.json()["executions"] == []
    assert (
        _status(client, project_id, "active", "orphan-resume", 1).status_code
        == 409
    )


def test_lifecycle_marks_legacy_protocol_as_non_resumable(
    client: TestClient,
) -> None:
    project_id = _project(client, "legacy-lifecycle")
    assert _status(client, project_id, "stopped", "legacy-stop", 0).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET protocol_mode = 'legacy' WHERE id = ?",
            (project_id,),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["can_resume"] is False
    assert lifecycle.json()["resume_blockers"] == ["legacy_protocol"]
    assert _status(client, project_id, "active", "legacy-resume", 1).status_code == 409


def test_only_current_interrupted_generation_requires_retry_approval(
    client: TestClient,
) -> None:
    project_id = _project(client, "current-generation-retry")
    step_id = _step(project_id)
    first = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, first, "first-cleanup").status_code == 200
    assert _reconcile(client, project_id, step_id, first, "first-reconcile").status_code == 200
    assert _status(client, project_id, "active", "first-resume", 1).status_code == 200

    second = _claim(client, project_id, step_id, "second-claim")
    assert _status(client, project_id, "stopped", "second-stop", 2).status_code == 200
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text

    executions = lifecycle.json()["executions"]
    assert len(executions) == 1
    assert executions[0]["execution_id"] == second.headers["X-Rabbit-Execution-Id"]
    assert executions[0]["retry_approval_required"] is True


def test_cleanup_automatically_enables_retry_and_resume_without_reconciliation(
    client: TestClient,
) -> None:
    project_id = _project(client, "cleanup-separation")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)

    missing = _reconcile(client, project_id, step_id, claim, key="missing-cleanup")
    assert missing.status_code == 409
    assert _status(client, project_id, "active", "resume-before-cleanup", 1).status_code == 409

    cleanup = _cleanup(client, project_id, claim, automatic=True)
    assert cleanup.status_code == 200, cleanup.text
    assert _status(client, project_id, "active", "resume-after-cleanup", 1).status_code == 200
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT cleanup_confirmed, reconciliation_required FROM executions e "
            "JOIN steps s ON s.project_id = e.project_id AND s.id = e.step_id "
            "WHERE e.execution_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"],),
        ).fetchone()
    assert tuple(row) == (1, 0)


def test_lifecycle_expires_execute_authority_before_reporting_progress(
    client: TestClient,
) -> None:
    project_id = _project(client, "expired-lifecycle-progress")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expired-lifecycle-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )

    lifecycle = client.get(f"/projects/{project_id}/lifecycle")

    assert lifecycle.status_code == 200, lifecycle.text
    body = lifecycle.json()
    assert body["progress_state"] == "ready"
    expired = next(
        execution
        for execution in body["executions"]
        if execution["execution_id"] == execution_id
    )
    assert expired["status"] == "expired"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        step = conn.execute(
            "SELECT worker, active_execution_id, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "expired"
    assert tuple(step) == (None, None, 1)


def test_expired_execution_can_be_reconciled_only_after_cleanup(
    client: TestClient,
) -> None:
    project_id = _project(client, "expired-reconciliation")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "expired-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (execution_id,),
        )
    assert client.get(f"/projects/{project_id}").status_code == 200
    assert _cleanup(client, project_id, claim, "expired-cleanup").status_code == 200
    assert _status(client, project_id, "stopped", "expired-stop", 0).status_code == 200
    response = _reconcile(client, project_id, step_id, claim, key="expired-reconcile")
    assert response.status_code == 200, response.text


@pytest.mark.parametrize(
    ("mutation", "parameters"),
    [
        ("UPDATE executions SET status = ? WHERE execution_id = ?", ("uncertain",)),
        ("UPDATE executions SET status = ? WHERE execution_id = ?", ("succeeded",)),
        ("UPDATE executions SET cleanup_confirmed = 0 WHERE execution_id = ?", ()),
        ("UPDATE steps SET abandoned = 1 WHERE project_id = ? AND id = ?", ()),
        ("UPDATE steps SET worker = 'other' WHERE project_id = ? AND id = ?", ()),
        ("UPDATE steps SET active_execution_id = (SELECT execution_id FROM executions WHERE project_id = steps.project_id AND step_id = steps.id LIMIT 1) WHERE project_id = ? AND id = ?", ()),
        ("UPDATE steps SET concluded_at = ? WHERE project_id = ? AND id = ?", ("2026-01-01T00:00:00Z",)),
        ("UPDATE steps SET to_fact_id = 'origin' WHERE project_id = ? AND id = ?", ()),
        ("UPDATE steps SET generation = generation + 1 WHERE project_id = ? AND id = ?", ()),
    ],
)
def test_reconciliation_fails_closed_for_ineligible_mutable_state(
    client: TestClient, mutation: str, parameters: tuple[str, ...]
) -> None:
    project_id = _project(client, f"ineligible-{len(parameters)}-{hash(mutation)}")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        if mutation.startswith("UPDATE executions"):
            conn.execute(mutation, (*parameters, claim.headers["X-Rabbit-Execution-Id"]))
        else:
            conn.execute(mutation, (*parameters, project_id, step_id))
    response = _reconcile(client, project_id, step_id, claim)
    assert response.status_code == 409
    assert response.json()["detail"] == "Step reconciliation conflict"


def test_receipt_failure_rolls_back_reconciliation_generation_event_and_flag(
    client: TestClient, monkeypatch
) -> None:
    from cairn.server import executions

    project_id = _project(client, "reconcile-rollback")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        before = (
            tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq FROM projects "
                    "WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            tuple(
                conn.execute(
                    "SELECT generation, reconciliation_required FROM steps "
                    "WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
        )

    original = executions.record_receipt

    def fail_after_insert(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError("injected reconciliation receipt failure")

    monkeypatch.setattr(executions, "record_receipt", fail_after_insert)
    with pytest.raises(RuntimeError, match="injected reconciliation receipt failure"):
        _reconcile(client, project_id, step_id, claim, key="rollback-reconcile")

    with db.get_conn() as conn:
        after = (
            tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq FROM projects "
                    "WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            tuple(
                conn.execute(
                    "SELECT generation, reconciliation_required FROM steps "
                    "WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
        )
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.reconciled'",
            (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE submission_key = 'rollback-reconcile'"
        ).fetchone()[0] == 0
    assert after == before


def test_historical_fact_is_untouched_and_makes_cancelled_execution_ineligible(
    client: TestClient,
) -> None:
    project_id = _project(client, "fact-ineligible")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, producer_step_id, "
            "producer_execution_id, kind, created_at) VALUES "
            "('f999', ?, 'already produced', ?, ?, 'observation', ?)",
            (project_id, step_id, execution_id, utcnow()),
        )
        before = tuple(
            conn.execute(
                "SELECT * FROM facts WHERE project_id = ? AND id = 'f999'", (project_id,)
            ).fetchone()
        )
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["resume_blockers"] == ["reconciliation_required"]
    assert len(lifecycle.json()["executions"]) == 1
    assert lifecycle.json()["executions"][0]["retry_approval_required"] is False

    response = _reconcile(client, project_id, step_id, claim)
    assert response.status_code == 409
    with db.get_conn() as conn:
        after = tuple(
            conn.execute(
                "SELECT * FROM facts WHERE project_id = ? AND id = 'f999'", (project_id,)
            ).fetchone()
        )
    assert after == before


def test_successful_fact_and_finding_remain_untouched_and_cannot_be_reconciled(
    client: TestClient,
) -> None:
    project_id = _project(client, "successful-ineligible")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "successful-claim")
    conclusion = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_identity(claim, "successful-conclude"),
        json={
            "worker": "executor",
            "description": "durable result",
            "finding": {
                "title": "durable finding",
                "description": "evidence",
                "severity": "high",
            },
        },
    )
    assert conclusion.status_code == 200, conclusion.text
    assert _cleanup(client, project_id, claim).status_code == 200
    assert _status(client, project_id, "stopped", "successful-stop", 0).status_code == 200
    with db.get_conn() as conn:
        before = (
            [tuple(row) for row in conn.execute("SELECT * FROM facts ORDER BY id")],
            [tuple(row) for row in conn.execute("SELECT * FROM findings ORDER BY id")],
        )
    response = _reconcile(client, project_id, step_id, claim)
    assert response.status_code == 409
    with db.get_conn() as conn:
        after = (
            [tuple(row) for row in conn.execute("SELECT * FROM facts ORDER BY id")],
            [tuple(row) for row in conn.execute("SELECT * FROM findings ORDER BY id")],
        )
    assert after == before


def test_stale_or_mismatched_authority_rejects_without_successor_disclosure(
    client: TestClient,
) -> None:
    project_id = _project(client, "authority-mismatch")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    wrong_id = "00000000-0000-4000-8000-000000000099"
    cases = [
        _reconcile_headers(claim, "wrong-id") | {"X-Rabbit-Execution-Id": wrong_id},
        _reconcile_headers(claim, "wrong-epoch") | {"X-Rabbit-Project-Epoch": "99"},
        _reconcile_headers(claim, "wrong-generation") | {"X-Rabbit-Generation": "99"},
        _reconcile_headers(claim, "stale-current", 0),
    ]
    for headers in cases:
        response = client.post(
            f"/projects/{project_id}/steps/{step_id}/reconcile",
            headers=headers,
            json={"disposition": "retry_safe", "note": "verified"},
        )
        assert response.status_code == 409
        assert response.json() == {"detail": "Step reconciliation conflict"}


def test_endpoint_rejects_coercion_extra_fields_and_non_dispatcher_actors(
    client: TestClient,
) -> None:
    project_id = _project(client, "strict-and-actor")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    headers = _reconcile_headers(claim, "strict-body")
    invalid = [
        {"disposition": "retry_safe", "note": 1},
        {"disposition": True, "note": "verified"},
        {"disposition": "other", "note": "verified"},
        {"disposition": "retry_safe", "note": "verified", "extra": 1},
    ]
    for index, body in enumerate(invalid):
        response = client.post(
            f"/projects/{project_id}/steps/{step_id}/reconcile",
            headers=headers | {"Idempotency-Key": f"strict-{index}"},
            json=body,
        )
        assert response.status_code == 422

    def session_actor(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    def other_host(request: Request) -> None:
        request.state.auth_kind = "internal"
        request.state.actor_id = "service:other-host"

    for dependency in (session_actor, other_host):
        isolated = FastAPI()
        isolated.include_router(steps.router, dependencies=[Depends(dependency)])
        with TestClient(isolated) as actor_client:
            response = actor_client.post(
                f"/projects/{project_id}/steps/{step_id}/reconcile",
                headers=_reconcile_headers(claim, "wrong-actor"),
                json={"disposition": "retry_safe", "note": "verified"},
            )
        assert response.status_code == 403


def test_reconciliation_boundary_is_bounded_duplicate_strict_and_secret_free(
    client: TestClient,
) -> None:
    project_id = _project(client, "strict-wire-boundary")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    path = f"/projects/{project_id}/steps/{step_id}/reconcile"
    headers = _reconcile_headers(claim, "strict-wire")
    secret = "DISTINCTIVE-RECONCILIATION-SECRET-93f87"

    invalid_requests = [
        client.post(
            path,
            headers=headers,
            content=(
                '{"disposition":"retry_safe","note":"verified",'
                f'"note":"{secret}"}}'
            ),
        ),
        client.post(
            path,
            headers=headers | {"Idempotency-Key": "secret-body"},
            json={"disposition": "retry_safe", "note": "verified", secret: secret},
        ),
        client.post(
            path,
            headers=headers | {
                "Idempotency-Key": "secret-header",
                "X-Rabbit-Project-Epoch": secret,
            },
            json={"disposition": "retry_safe", "note": "verified"},
        ),
        client.post(
            path,
            headers=headers | {"Idempotency-Key": "oversize"},
            content=(
                b'{"disposition":"retry_safe","note":"'
                + secret.encode()
                + b'x' * (64 * 1024)
                + b'"}'
            ),
        ),
    ]
    assert [response.status_code for response in invalid_requests] == [422, 422, 422, 413]
    assert all(secret not in response.text for response in invalid_requests)
    assert all("input" not in response.text for response in invalid_requests)

    duplicate_headers = list(headers.items()) + [
        ("X-Rabbit-Generation", headers["X-Rabbit-Generation"])
    ]
    duplicate = client.post(
        path,
        headers=duplicate_headers,
        json={"disposition": "retry_safe", "note": "verified"},
    )
    assert duplicate.status_code == 422
    assert duplicate.json() == {"detail": "Step reconciliation request is invalid"}

    noncanonical = [
        {"X-Rabbit-Execution-Id": "{" + headers["X-Rabbit-Execution-Id"] + "}"},
        {"X-Rabbit-Project-Epoch": "01"},
        {"X-Rabbit-Generation": "+1"},
        {"X-Rabbit-Expected-Project-Epoch": "1.0"},
    ]
    for index, replacement in enumerate(noncanonical):
        response = client.post(
            path,
            headers=headers | {"Idempotency-Key": f"noncanonical-{index}"} | replacement,
            json={"disposition": "retry_safe", "note": "verified"},
        )
        assert response.status_code == 422
        assert response.json() == {"detail": "Step reconciliation request is invalid"}

    escaped_note = "\\ud83d\\ude00" * 4096
    accepted = client.post(
        path,
        headers=headers | {"Idempotency-Key": "maximum-escaped-note"},
        content=(
            '{"disposition":"retry_safe","note":"' + escaped_note + '"}'
        ).encode(),
    )
    assert accepted.status_code == 200, accepted.text


def test_reconciliation_authenticates_exact_actor_before_reading_secret_body(
    client: TestClient,
) -> None:
    project_id = _project(client, "auth-before-body")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    secret = "DISTINCTIVE-UNAUTHORIZED-BODY-SECRET-51d2"

    def session_actor(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    isolated = FastAPI()
    isolated.include_router(steps.router, dependencies=[Depends(session_actor)])
    with TestClient(isolated) as actor_client:
        response = actor_client.post(
            f"/projects/{project_id}/steps/{step_id}/reconcile",
            headers=_reconcile_headers(claim, "unauthorized-secret"),
            content=(secret.encode() + b"x" * (64 * 1024)),
        )

    assert response.status_code == 403
    assert secret not in response.text


@pytest.mark.parametrize(
    "column", ["knowledge_revision", "planning_revision", "event_seq"]
)
def test_fresh_reconciliation_rejects_fractional_project_counters(
    client: TestClient, column: str
) -> None:
    project_id = _project(client, f"fractional-{column}")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE projects SET {column} = {column} + 0.5 WHERE id = ?",
            (project_id,),
        )

    response = _reconcile(client, project_id, step_id, claim)

    assert response.status_code == 409
    assert response.json() == {"detail": "Step reconciliation conflict"}
    with db.get_conn() as conn:
        step = conn.execute(
            "SELECT generation, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert tuple(step) == (2, 1)


@pytest.mark.parametrize(
    "corruption",
    [
        "event_duplicate",
        "event_malformed",
        "event_invalid_utf8_text",
        "event_matching_json_blob",
        "receipt_body_oversized_integer",
        "receipt_body_recursive",
        "receipt_body_invalid_utf8_text",
        "receipt_body_matching_json_blob",
        "receipt_meta_duplicate",
        "receipt_meta_wrong_type",
        "receipt_meta_invalid_utf8_text",
        "receipt_meta_matching_json_blob",
    ],
)
def test_reconciliation_replay_rejects_corrupt_json_without_fresh_write(
    client: TestClient, corruption: str
) -> None:
    project_id = _project(client, f"corrupt-replay-{corruption}")
    step_id = _step(project_id)
    claim = _stopped_cancelled(client, project_id, step_id)
    assert _cleanup(client, project_id, claim).status_code == 200
    first = _reconcile(client, project_id, step_id, claim)
    assert first.status_code == 200
    execution_id = claim.headers["X-Rabbit-Execution-Id"]

    with db.get_conn() as conn:
        if corruption.startswith("event_"):
            row = conn.execute(
                "SELECT payload_json FROM events WHERE project_id = ? AND type = 'step.reconciled'",
                (project_id,),
            ).fetchone()
            if corruption == "event_invalid_utf8_text":
                conn.execute(
                    "UPDATE events SET payload_json = CAST(X'FF' AS TEXT) "
                    "WHERE project_id = ? AND type = 'step.reconciled'",
                    (project_id,),
                )
            elif corruption == "event_matching_json_blob":
                conn.execute(
                    "UPDATE events SET payload_json = CAST(payload_json AS BLOB) "
                    "WHERE project_id = ? AND type = 'step.reconciled'",
                    (project_id,),
                )
            else:
                corrupt = (
                    '{"disposition":"other",' + row["payload_json"][1:]
                    if corruption == "event_duplicate"
                    else row["payload_json"][:-1]
                )
                conn.execute(
                    "UPDATE events SET payload_json = ? "
                    "WHERE project_id = ? AND type = 'step.reconciled'",
                    (corrupt, project_id),
                )
        else:
            receipt = conn.execute(
                "SELECT response_body_json, response_meta_json FROM receipts "
                "WHERE execution_id = ? AND submission_key = 'reconcile'",
                (execution_id,),
            ).fetchone()
            if corruption == "receipt_body_oversized_integer":
                body = json.loads(receipt["response_body_json"])
                body["event_seq"] = 0
                corrupt = json.dumps(body).replace('"event_seq": 0', '"event_seq": ' + "9" * 5000)
                column = "response_body_json"
            elif corruption == "receipt_body_recursive":
                corrupt = receipt["response_body_json"][:-1] + ',"extra":' + "[" * 10000 + "0" + "]" * 10000 + "}"
                column = "response_body_json"
            elif corruption == "receipt_meta_duplicate":
                corrupt = '{"event_seq":0,' + receipt["response_meta_json"][1:]
                column = "response_meta_json"
            elif corruption == "receipt_meta_wrong_type":
                corrupt = "[]"
                column = "response_meta_json"
            else:
                column = (
                    "response_body_json"
                    if corruption.startswith("receipt_body_")
                    else "response_meta_json"
                )
                expression = (
                    "CAST(X'FF' AS TEXT)"
                    if corruption.endswith("invalid_utf8_text")
                    else f"CAST({column} AS BLOB)"
                )
                conn.execute(
                    f"UPDATE receipts SET {column} = {expression} "
                    "WHERE execution_id = ? AND submission_key = 'reconcile'",
                    (execution_id,),
                )
                corrupt = None
            if corrupt is not None:
                conn.execute(
                    f"UPDATE receipts SET {column} = ? "
                    "WHERE execution_id = ? AND submission_key = 'reconcile'",
                    (corrupt, execution_id),
                )
        before = (
            tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq FROM projects "
                    "WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            tuple(
                conn.execute(
                    "SELECT generation, reconciliation_required FROM steps "
                    "WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,)
            ).fetchone()[0],
        )

    replay = _reconcile(client, project_id, step_id, claim)

    assert replay.status_code == 409
    assert replay.json() == {
        "detail": {"code": "reconciliation_receipt_unverifiable"},
    }
    with db.get_conn() as conn:
        after = (
            tuple(
                conn.execute(
                    "SELECT knowledge_revision, planning_revision, event_seq FROM projects "
                    "WHERE id = ?",
                    (project_id,),
                ).fetchone()
            ),
            tuple(
                conn.execute(
                    "SELECT generation, reconciliation_required FROM steps "
                    "WHERE project_id = ? AND id = ?",
                    (project_id, step_id),
                ).fetchone()
            ),
            conn.execute(
                "SELECT COUNT(*) FROM events WHERE project_id = ?", (project_id,)
            ).fetchone()[0],
            conn.execute(
                "SELECT COUNT(*) FROM receipts WHERE project_id = ?", (project_id,)
            ).fetchone()[0],
        )
    assert after == before


def test_resume_after_last_step_retirement_triggers_continuation(client):
    project_id = _project(client, "resume-continuation")
    step_id = _step(project_id)
    claim = _claim(client, project_id, step_id, "resume-continuation-claim")
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    concluded = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers={
            "Idempotency-Key": "resume-continuation-conclude",
            "X-Rabbit-Execution-Id": execution_id,
            "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
        },
        json={"worker": "executor", "description": "partial evidence"},
    )
    assert concluded.status_code == 200, concluded.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = knowledge_revision, "
            "acknowledged_decision_event_seq = event_seq "
            "WHERE id = ?",
            (project_id,),
        )
    from conftest import confirm_test_execution_cleanup
    confirm_test_execution_cleanup(client, project_id, claim)
    from conftest import confirm_test_execution_cleanup
    confirm_test_execution_cleanup(client, project_id, claim)
    stopped = _status(client, project_id, "stopped", "resume-continuation-stop", 0)
    assert stopped.status_code == 200, stopped.text
    resumed = _status(client, project_id, "active", "resume-continuation-resume", 1)
    assert resumed.status_code == 200, resumed.text
    detail = client.get(f"/projects/{project_id}")
    assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == "knowledge"
