from __future__ import annotations

import hashlib
import time

from fastapi.testclient import TestClient
import pytest
import requests

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity
from cairn.dispatcher.tools import (
    ArtifactDraft,
    CaptureLocalObservationDraft,
    ExecutionToolContext,
    FinishStepDraft,
    HostObservationResource,
    ObservationDraft,
    PublishArtifactObservationDraft,
    ReadArtifactDraft,
    ToolCall,
    ToolDispatcher,
    ToolRecoveryStore,
)
from cairn.server import db
from cairn.server.app import app
from conftest import configure_authenticated_test_client


@pytest.fixture
def server(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as client:
        yield client


def _protocol(server: TestClient, monkeypatch) -> CairnClient:
    protocol = CairnClient("http://in-process")

    def request(method, path, json, headers, **kwargs):
        send_guard = kwargs.get("send_guard")
        if send_guard is not None:
            send_guard()
        response = server.request(method, path, json=json, headers=headers)
        data = response.json() if response.headers.get("content-type", "").startswith("application/json") else None
        return ApiResult(response.status_code, data, response.text, response.headers)

    class Session(requests.Session):
        def send(self, request, **_kwargs):
            response = server.get(request.url.removeprefix("http://in-process"))
            response.iter_content = lambda chunk_size: (
                response.content[index:index + chunk_size]
                for index in range(0, len(response.content), chunk_size)
            )
            response.close = lambda: None
            return response

    monkeypatch.setattr(protocol, "_request_json", request)
    monkeypatch.setattr(protocol, "_session", lambda: Session())
    return protocol


def test_in_process_publish_replay_finish_read_and_decision_due(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects",
        headers={"Idempotency-Key": "tool-dispatcher-project"},
        json={"title": "dispatcher", "origin": "origin evidence", "goal": "finish"},
    )
    assert created.status_code == 201, created.text
    project_id = created.json()["project"]["id"]
    made_step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    assert made_step.status_code == 201, made_step.text
    step_id = made_step.json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "tool-dispatcher-claim"},
        json={"worker": "executor"},
    )
    assert claimed.status_code == 200, claimed.text
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    context = ExecutionToolContext(
        project_id=project_id,
        step_id=step_id,
        identity=identity,
        deadline_monotonic=time.monotonic() + 60,
        max_calls=4,
        max_artifact_bytes=1024,
        max_result_bytes=1024,
    )
    with db.get_conn() as conn:
        before_publish = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    call = ToolCall(
        "stable-observation",
        "publish_observation",
        ObservationDraft(
            description="durable evidence",
            kind="observation",
            artifact=ArtifactDraft(b"exact evidence bytes", "tool_output", "text/plain", "none"),
        ),
    )

    recovery_path = tmp_path / "tool-recovery.db"
    first = ToolDispatcher(protocol, context, ToolRecoveryStore(recovery_path)).invoke(call)
    assert first.status == "success"
    summary = next(item for item in server.get("/projects").json() if item["id"] == project_id)
    assert summary["knowledge_revision"] > summary["acknowledged_knowledge_revision"]

    restarted = ToolDispatcher(protocol, context, ToolRecoveryStore(recovery_path))
    replay = restarted.invoke(call)
    assert replay.status == "success"
    assert replay.artifact == first.artifact and replay.fact == first.fact
    assert replay.artifact_key == first.artifact_key and replay.fact_key == first.fact_key
    changed = restarted.invoke(
        ToolCall(
            "stable-observation",
            "publish_observation",
            ObservationDraft("changed", ArtifactDraft(b"changed", media_type="text/plain")),
        )
    )
    assert changed.status == "refusal"
    changed_after_restart = ToolDispatcher(
        protocol, context, ToolRecoveryStore(recovery_path),
    ).invoke(
        ToolCall(
            "stable-observation",
            "publish_observation",
            ObservationDraft(
                "changed after restart",
                ArtifactDraft(b"changed again", media_type="text/plain"),
            ),
        )
    )
    assert changed_after_restart.status == "refusal"
    assert changed_after_restart.artifact_key == first.artifact_key
    assert changed_after_restart.fact_key == first.fact_key

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, identity.execution_id),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM fact_artifacts WHERE project_id = ? AND fact_id = ?",
            (project_id, first.fact.fact_id),
        ).fetchone()[0] == 1
        revisions = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert revisions == (
        before_publish[0] + 1,
        before_publish[1],
        before_publish[2] + 2,
    )

    finished = restarted.invoke(
        ToolCall("stable-finish", "finish_step", FinishStepDraft(first.fact.fact_id))
    )
    assert finished.status == "success" and finished.step.step_id == step_id
    detail = server.get(f"/projects/{project_id}").json()
    terminal = next(item for item in detail["steps"] if item["id"] == step_id)
    assert terminal["to"] == first.fact.fact_id and terminal["concluded_at"] is not None
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, identity.execution_id),
        ).fetchone()[0] == 1
        after_finish = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone())
    assert after_finish == (revisions[0], revisions[1] + 1, revisions[2] + 1)

    read = restarted.invoke(
        ToolCall("stable-read", "read_artifact", ReadArtifactDraft(first.artifact.artifact_id))
    )
    assert read.status == "success" and read.content == b"exact evidence bytes"
    protocol.close()


def test_restart_preserves_committed_artifact_uncertainty_after_lease_expiry(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects",
        headers={"Idempotency-Key": "tool-uncertain-project"},
        json={"title": "uncertain", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    made_step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    step_id = made_step.json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "tool-uncertain-claim"},
        json={"worker": "executor"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    protocol = _protocol(server, monkeypatch)
    context = ExecutionToolContext(
        project_id=project_id,
        step_id=step_id,
        identity=identity,
        deadline_monotonic=time.monotonic() + 60,
        max_calls=2,
        max_artifact_bytes=1024,
        max_result_bytes=1024,
    )
    call = ToolCall(
        "lost-artifact-response",
        "publish_observation",
        ObservationDraft(
            "durable but response lost",
            ArtifactDraft(b"committed once", media_type="text/plain"),
        ),
    )
    recovery_path = tmp_path / "uncertain-recovery.db"
    request = protocol._request_json
    sends = 0

    def lose_response(*args, **kwargs):
        nonlocal sends
        sends += 1
        committed = request(*args, **kwargs)
        assert committed.status_code == 201
        return ApiResult(0)

    monkeypatch.setattr(protocol, "_request_json", lose_response)
    first = ToolDispatcher(protocol, context, ToolRecoveryStore(recovery_path)).invoke(call)
    assert first.status == "uncertain" and sends == 2
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (identity.execution_id,),
        )

    monkeypatch.setattr(protocol, "_request_json", request)
    replay = ToolDispatcher(
        protocol, context, ToolRecoveryStore(recovery_path),
    ).invoke(call)
    assert replay.status == "uncertain" and replay.fact is None
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id = ? AND producer_execution_id = ?",
            (project_id, identity.execution_id),
        ).fetchone()[0] == 0
    protocol.close()


def test_in_process_capture_publish_existing_finish_and_decision_snapshot(
    server: TestClient, monkeypatch, tmp_path,
) -> None:
    created = server.post(
        "/projects", headers={"Idempotency-Key": "host-observation-project"},
        json={"title": "host", "origin": "origin", "goal": "finish"},
    )
    project_id = created.json()["project"]["id"]
    made_step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "inspect", "creator": "decider"},
    )
    step_id = made_step.json()["id"]
    claimed = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "host-observation-claim"},
        json={"worker": "executor"},
    )
    identity = ExecuteIdentity.from_headers(claimed.headers)
    raw = b'{"raw":"host-owned"}'
    context = ExecutionToolContext(
        project_id=project_id,
        step_id=step_id,
        identity=identity,
        deadline_monotonic=time.monotonic() + 60,
        max_calls=4,
        max_artifact_bytes=2 * len(raw),
        max_result_bytes=2 * len(raw),
        observation_resources=(HostObservationResource(
            "task-input", raw, "tool_output", "application/json", "none", 64 * 1024,
        ),),
    )
    recovery = ToolRecoveryStore(tmp_path / "host-tools.db")
    dispatcher = ToolDispatcher(_protocol(server, monkeypatch), context, recovery)
    capture_arguments = CaptureLocalObservationDraft("task-input")
    recovery.admit_call(
        context,
        "capture-admitted-first",
        "capture_local_observation",
        hashlib.sha256(
            ToolDispatcher._canonical_input("capture_local_observation", capture_arguments)
        ).hexdigest(),
        len(raw),
        len(raw),
    )

    captured = dispatcher.invoke(ToolCall(
        "capture-confirmed-second", "capture_local_observation", capture_arguments,
    ))
    assert captured.status == "success" and captured.content == raw
    assert captured.artifact is not None and captured.artifact.key is not None
    replay = dispatcher.invoke(ToolCall(
        "capture-admitted-first", "capture_local_observation", capture_arguments,
    ))
    fresh = dispatcher.invoke(ToolCall(
        "capture-fresh-third", "capture_local_observation", capture_arguments,
    ))
    assert replay.status == "uncertain" and replay.artifact is None
    assert fresh.status == "refusal"
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM artifacts WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 1
    description = "The model interpreted the host JSON without replacing its raw bytes."
    published = dispatcher.invoke(ToolCall(
        "publish", "publish_artifact_observation",
        PublishArtifactObservationDraft(captured.artifact.artifact_id, description),
    ))
    assert published.status == "success" and published.fact is not None
    assert published.artifact is None and published.content is None
    finished = dispatcher.invoke(ToolCall(
        "finish", "finish_step", FinishStepDraft(published.fact.fact_id),
    ))
    assert finished.status == "success"

    with db.get_conn() as conn:
        stored = conn.execute(
            "SELECT content FROM artifacts WHERE project_id = ? AND artifact_id = ?",
            (project_id, captured.artifact.artifact_id),
        ).fetchone()[0]
        links = conn.execute(
            "SELECT artifact_id FROM fact_artifacts WHERE project_id = ? AND fact_id = ?",
            (project_id, published.fact.fact_id),
        ).fetchall()
    assert stored == raw and [tuple(row) for row in links] == [
        (captured.artifact.artifact_id,),
    ]
    assert raw.decode() != description

    decision = server.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "host-next-decision"},
        json={"worker": "planner", "trigger": "graph_changed"},
    )
    assert decision.status_code == 200, decision.text
    snapshot = server.get(
        f"/projects/{project_id}/decisions/{decision.headers['X-Rabbit-Execution-Id']}/snapshot",
        headers={
            "X-Rabbit-Execution-Id": decision.headers["X-Rabbit-Execution-Id"],
            "X-Rabbit-Project-Epoch": decision.headers["X-Rabbit-Project-Epoch"],
            "X-Rabbit-Generation": decision.headers["X-Rabbit-Generation"],
        },
    )
    assert snapshot.status_code == 200
    fact = next(item for item in snapshot.json()["facts"] if item["id"] == published.fact.fact_id)
    assert fact["description"] == description
    assert fact["artifact_ids"] == [captured.artifact.artifact_id]
