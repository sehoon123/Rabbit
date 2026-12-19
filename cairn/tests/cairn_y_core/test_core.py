import base64
import json
import logging
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.contracts import validate_decide_payload, validate_execute_payload
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.tasks import execute as execute_task
from cairn.server import db
from cairn.server.app import _static_cache_control, app
from cairn.server.routers import web_api
from conftest import configure_authenticated_test_client


@pytest.fixture
def client(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "core.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as value:
        yield value


def project(client):
    response = client.post("/projects", json={"title": "p", "origin": "o", "goal": "g"})
    assert response.status_code == 201
    return response.json()["project"]["id"]


def test_product_accuracy_endpoints_report_real_counts_and_persist_status(client):
    project_id = project(client)

    missing_batch = client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": ["missing-1"], "status": "confirmed"},
    )
    assert missing_batch.status_code == 404

    campaign = client.get(f"/api/projects/{project_id}/campaign")
    assert campaign.status_code == 200
    assert campaign.json()["counts"]["high_value_vulnerabilities"] == 0


def test_completed_project_results_campaign_and_markdown_report(client):
    project_id = project(client)
    completion = "Administrative access was confirmed with the recovered credential."
    completed = client.post(
        f"/projects/{project_id}/goals/g001/complete",
        json={"from": ["origin"], "description": completion, "worker": "tester"},
    )
    assert completed.status_code == 200

    campaign = client.get(f"/api/projects/{project_id}/campaign")
    assert campaign.status_code == 200
    assert campaign.json()["goal_status"] == "completed"
    assert campaign.json()["completion_description"] == completion
    assert campaign.json()["supporting_fact_ids"] == ["origin"]

    results = client.get(f"/api/projects/{project_id}/results")
    assert results.status_code == 200
    payload = results.json()
    assert payload["project"] == {"id": project_id, "title": "p", "status": "completed"}
    assert payload["goals"][0]["completion_description"] == completion
    assert payload["key_findings"] == []
    assert payload["total_steps"] == 0
    assert payload["total_facts"] == 1

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE facts SET description=? WHERE project_id=? AND id='origin'",
            ("Admin credential exposed password access", project_id),
        )
    results = client.get(f"/api/projects/{project_id}/results").json()
    assert results["key_findings"][0]["description"] == "Admin credential exposed password access"

    report = client.get(f"/projects/{project_id}/report")
    assert report.status_code == 200
    assert report.headers["content-type"].startswith("text/markdown")
    assert "# p" in report.text
    assert "## Goal: g" in report.text
    assert f"### Result\n{completion}" in report.text
    assert "## Key Findings\n- Admin credential exposed password access" in report.text
    assert "## Supporting Facts\n- [origin] Admin credential exposed password access" in report.text
    full = client.get(f"/projects/{project_id}/report", params={"include_all_facts": "true"})
    assert full.status_code == 200
    assert "## All Facts\n- [origin] Admin credential exposed password access" in full.text


def test_results_endpoints_reject_unknown_projects(client):
    assert client.get("/api/projects/missing/results").status_code == 404
    assert client.get("/projects/missing/report").status_code == 404


def test_worker_db_failure_reports_unknown_status(monkeypatch):
    monkeypatch.setattr(
        web_api,
        "_configured_workers",
        lambda: [{"name": "worker-1", "type": "pi", "enabled": True}],
    )

    def unavailable_connection():
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(web_api.db, "get_conn", unavailable_connection)

    workers = web_api.list_workers()
    assert workers[0]["status"] == "unknown"
    assert web_api.workers_observability() == {
        "summary": {
            "total": 1,
            "online": None,
            "busy": None,
            "idle": None,
            "offline": None,
        }
    }


def test_static_cache_control_is_immutable_only_for_hashed_js_and_css():
    immutable = "public, max-age=31536000, immutable"
    assert _static_cache_control("/static/app.0123abcd.js") == immutable
    assert _static_cache_control("/static/app.0123abcd.css") == immutable
    assert _static_cache_control("/static/app.js") == "no-cache"
    assert _static_cache_control("/static/index.html") == "no-cache"
    assert _static_cache_control("/static/logo.0123abcd.png") == "no-cache"


def test_project_goal_hint_and_fact_graph_crud(client):
    project_id = project(client)
    hint = client.post(f"/projects/{project_id}/hints", json={"content": "look", "creator": "human"})
    assert hint.status_code == 201
    goal = client.post(f"/projects/{project_id}/goals", json={"description": "sub", "creator": "planner"})
    assert goal.status_code == 201
    detail = client.get(f"/projects/{project_id}").json()
    assert [fact["id"] for fact in detail["facts"]] == ["origin"]
    assert len(detail["goals"]) == 2 and detail["hints"][0]["content"] == "look"


def test_finding_create_list_and_vulnerabilities_use_structured_records(client):
    project_id = project(client)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE facts SET description='Critical RCE vulnerability' "
            "WHERE project_id=? AND id='origin'",
            (project_id,),
        )

    assert client.get("/api/vulnerabilities").json() == []

    created = client.post(f"/projects/{project_id}/findings", json={
        "fact_id": "origin",
        "kind": "security_vulnerability",
        "severity": "high",
        "title": "Exposed administration endpoint",
        "description": "Administrative access was reachable without authentication.",
        "location": "https://example.test/admin",
    })

    assert created.status_code == 201
    finding = created.json()
    assert finding["project_id"] == project_id
    assert finding["fact_id"] == "origin"
    assert client.get(f"/projects/{project_id}/findings").json() == [finding]
    assert client.get(f"/projects/{project_id}").json()["findings"] == [finding]
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["finding_count"] == 1

    vulnerabilities = client.get("/api/vulnerabilities").json()
    assert len(vulnerabilities) == 1
    assert vulnerabilities[0]["id"] == f"{project_id}:{finding['id']}"
    assert vulnerabilities[0]["finding_id"] == finding["id"]
    assert vulnerabilities[0]["status"] == "confirmed"
    assert vulnerabilities[0]["title"] == finding["title"]
    assert vulnerabilities[0]["severity"] == "high"
    assert vulnerabilities[0]["data"]["location"] == "https://example.test/admin"


def test_execution_claim_running_publish_finish(client):
    project_id = project(client)
    made = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    })
    step_id = made.json()["id"]
    claim = client.post(f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "pi"})
    assert claim.status_code == 200
    headers = {key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")}
    beat = client.post(f"/projects/{project_id}/steps/{step_id}/heartbeat", headers=headers, json={"worker": "pi"})
    assert beat.status_code == 200
    fact = client.post(f"/projects/{project_id}/steps/{step_id}/facts", headers=headers, json={
        "description": "done", "kind": "observation", "source_fact_ids": ["origin"], "artifact_ids": []
    })
    assert fact.status_code == 201
    finished = client.post(f"/projects/{project_id}/steps/{step_id}/finish", headers=headers,
                           json={"outcome_fact_id": fact.json()["id"]})
    assert finished.status_code == 200 and finished.json()["to"] == fact.json()["id"]


def test_abandoning_concluded_step_is_noop(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "completed work", "creator": "planner"
    }).json()
    concluded_at = "2026-01-01T00:00:00Z"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET concluded_at=? WHERE project_id=? AND id=?",
            (concluded_at, project_id, step["id"]),
        )

    response = client.patch(
        f"/projects/{project_id}/steps/{step['id']}", json={"abandoned": True}
    )

    assert response.status_code == 200
    assert response.json()["abandoned"] is False
    assert response.json()["concluded_at"] == concluded_at


def test_claimed_unconcluded_step_can_still_be_abandoned(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "running work", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "pi"}
    )
    assert claim.status_code == 200

    response = client.patch(
        f"/projects/{project_id}/steps/{step['id']}", json={"abandoned": True}
    )

    assert response.status_code == 200
    assert response.json()["worker"] == "pi"
    assert response.json()["concluded_at"] is None
    assert response.json()["abandoned"] is True


def test_late_finish_does_not_resurrect_abandoned_step(client):
    project_id = project(client)
    made = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    })
    step_id = made.json()["id"]
    claim = client.post(f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": "pi"})
    headers = {key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")}
    fact = client.post(f"/projects/{project_id}/steps/{step_id}/facts", headers=headers, json={
        "description": "late result", "kind": "observation", "source_fact_ids": ["origin"], "artifact_ids": []
    })
    abandoned = client.patch(
        f"/projects/{project_id}/steps/{step_id}", json={"abandoned": True}
    )
    assert abandoned.status_code == 200

    finished = client.post(
        f"/projects/{project_id}/steps/{step_id}/finish",
        headers=headers,
        json={"outcome_fact_id": fact.json()["id"]},
    )

    assert finished.status_code == 200
    assert finished.json()["abandoned"] is True
    assert finished.json()["to"] is None
    assert finished.json()["concluded_at"] is None
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE id=?", (headers["x-rabbit-execution-id"],)
        ).fetchone()
    assert execution["status"] == "succeeded"


def test_publish_not_observed_fact_uses_negative_result_kind(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "bounded check", "creator": "planner"
    }).json()
    claim = client.post(f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "pi"})
    headers = {key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")}

    response = client.post(f"/projects/{project_id}/steps/{step['id']}/facts", headers=headers, json={
        "description": "The expected response was not observed in the bounded check.",
        "kind": "observation",
        "source_fact_ids": ["origin"],
        "artifact_ids": [],
        "test_result": "not_observed",
    })

    assert response.status_code == 201
    assert response.json()["test_result"] == "not_observed"
    assert response.json()["kind"] == "negative_result"


def test_step_claim_requires_open_step_and_active_goal(client):
    project_id = project(client)
    goal_id = client.get(f"/projects/{project_id}").json()["goals"][0]["id"]
    client.post(f"/projects/{project_id}/goals/{goal_id}/complete", json={
        "from": ["origin"], "description": "done", "worker": "planner"
    })
    response = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "late", "creator": "planner", "goal_id": goal_id
    })
    assert response.status_code == 403


def test_contracts_accept_simple_decide_and_execute():
    kind, data = validate_decide_payload({"steps": [{"from": ["origin"], "description": "x"}]}, True, 3)
    assert kind == "steps" and data["steps"][0]["description"] == "x"
    assert validate_execute_payload({"description": "observed"}) == ("fact", {"description": "observed"})
    assert validate_execute_payload({
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {
            "key": "bounded-check",
            "question": "Was it present?",
            "method": "Send the bounded check with a known-good baseline.",
            "condition_fact_ids": ["origin"],
        },
    }) == ("fact", {
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {
            "key": "bounded-check",
            "question": "Was it present?",
            "method": "Send the bounded check with a known-good baseline.",
            "condition_fact_ids": ["origin"],
        },
    })


def test_parallel_claims_are_independent(client):
    project_id = project(client)
    ids = []
    for description in ("a", "b"):
        ids.append(client.post(f"/projects/{project_id}/steps", json={
            "from": ["origin"], "description": description, "creator": "planner"
        }).json()["id"])
    claims = [client.post(f"/projects/{project_id}/steps/{step_id}/claim", json={"worker": f"w{i}"})
              for i, step_id in enumerate(ids)]
    assert all(response.status_code == 200 for response in claims)


class _FailingStartProcess:
    def start(self):
        raise RuntimeError("process failed to start")


class _FailingStartManager:
    def ensure_running(self, project_id):
        return project_id

    def build_exec_process(self, *args, **kwargs):
        return _FailingStartProcess()


class _ExecuteDriver:
    def prepare_session(self):
        return None

    def build_execute(self, worker, prompt, session):
        return SimpleNamespace(argv=["mock-worker"])

    def extract_response_text(self, stdout, stderr):
        return stdout


class _SuccessfulProcess:
    def __init__(self, payload):
        self.payload = payload

    def start(self):
        pass

    def communicate(self, timeout):
        return SimpleNamespace(
            stdout=json.dumps(self.payload), stderr="", returncode=0, timed_out=False, cancelled=False,
        )


class _SuccessfulManager:
    def __init__(self, payload):
        self.payload = payload

    def ensure_running(self, project_id):
        return project_id

    def build_exec_process(self, *args, **kwargs):
        return _SuccessfulProcess(self.payload)


class _ServerExecuteClient:
    def __init__(self, server):
        self.server = server

    @staticmethod
    def _headers(identity, idempotency_key):
        return identity.request_headers() | {"Idempotency-Key": idempotency_key}

    def register_artifact(
        self, project_id, kind, media_type, content, redaction, provenance, identity, idempotency_key,
    ):
        response = self.server.post(
            f"/projects/{project_id}/artifacts",
            headers=self._headers(identity, idempotency_key),
            json={
                "kind": kind,
                "media_type": media_type,
                "content_base64": base64.b64encode(content).decode("ascii"),
                "redaction": redaction,
                "provenance": provenance,
            },
        )
        data = SimpleNamespace(**response.json()) if response.status_code < 300 else None
        return SimpleNamespace(ok=response.status_code < 300, data=data)

    def publish_fact(
        self, project_id, step_id, description, kind, source_fact_ids, artifact_ids, identity,
        idempotency_key, test_result=None, test=None,
    ):
        response = self.server.post(
            f"/projects/{project_id}/steps/{step_id}/facts",
            headers=self._headers(identity, idempotency_key),
            json={
                "description": description,
                "kind": kind,
                "source_fact_ids": source_fact_ids,
                "artifact_ids": artifact_ids,
                "test_result": test_result,
                "test": test,
            },
        )
        data = SimpleNamespace(**response.json()) if response.status_code < 300 else None
        return SimpleNamespace(ok=response.status_code < 300, data=data)

    def create_finding(
        self, project_id, step_id, fact_id, kind, severity, title, description, location,
        verification=None, verification_detail=None, evidence_artifact_id=None,
    ):
        payload = {
            "step_id": step_id,
            "fact_id": fact_id,
            "kind": kind,
            "severity": severity,
            "title": title,
            "description": description,
            "location": location,
            "verification": verification,
            "verification_detail": verification_detail,
        }
        if evidence_artifact_id is not None:
            payload["evidence_artifact_id"] = evidence_artifact_id
        response = self.server.post(
            f"/projects/{project_id}/findings",
            json=payload,
        )
        data = SimpleNamespace(**response.json()) if response.status_code < 300 else None
        return SimpleNamespace(ok=response.status_code < 300, data=data)

    def create_capability(
        self, project_id, type, value_ref, scope=None, source_fact_id=None,
    ):
        response = self.server.post(
            f"/projects/{project_id}/capabilities",
            json={
                "type": type,
                "value_ref": value_ref,
                "scope": scope,
                "source_fact_id": source_fact_id,
            },
        )
        data = SimpleNamespace(**response.json()) if response.status_code < 300 else None
        return SimpleNamespace(
            ok=response.status_code < 300,
            status_code=response.status_code,
            text=response.text,
            data=data,
        )

    def finish_step(self, project_id, step_id, outcome_fact_id, identity, idempotency_key):
        response = self.server.post(
            f"/projects/{project_id}/steps/{step_id}/finish",
            headers=self._headers(identity, idempotency_key),
            json={"outcome_fact_id": outcome_fact_id},
        )
        return SimpleNamespace(ok=response.status_code < 300)

    def release_step(
        self, project_id, step_id, worker, identity, idempotency_key, failure_reason=None,
    ):
        response = self.server.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=self._headers(identity, idempotency_key),
            json={"worker": worker, "failure_reason": failure_reason},
        )
        return SimpleNamespace(ok=response.status_code < 300)


class _ServerReleaseClient:
    def __init__(self, server):
        self.server = server

    def release_step(
        self, project_id, step_id, worker, identity, idempotency_key, failure_reason=None,
    ):
        return self.server.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
            json={"worker": worker, "failure_reason": failure_reason},
        )


def test_execute_start_failure_releases_step_and_allows_reclaim(client, monkeypatch):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    assert claim.status_code == 200
    identity = ExecuteIdentity.from_headers(claim.headers)
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: _ExecuteDriver())

    outcome = execute_task.run_execute_task(
        SimpleNamespace(
            runtime=SimpleNamespace(prompt_group="mock", execution="local"),
            tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1)),
        ),
        _ServerReleaseClient(client),
        _FailingStartManager(),
        SimpleNamespace(project=SimpleNamespace(id=project_id)),
        "facts: []\n",
        SimpleNamespace(id=step["id"], description=step["description"]),
        SimpleNamespace(type="mock", env={}, name="worker-1"),
        identity=identity,
    )

    assert outcome == "failed"
    released_step = next(item for item in client.get(f"/projects/{project_id}").json()["steps"]
                         if item["id"] == step["id"])
    assert released_step["worker"] is None
    assert released_step["failure_count"] == 1
    assert released_step["failure_reason"] == "process_error"
    reclaimed = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-2"}
    )
    assert reclaimed.status_code == 200
    assert reclaimed.json()["worker"] == "worker-2"


def _run_execute_response(client, monkeypatch, payload, *, project_facts=()):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "collect evidence", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    identity = ExecuteIdentity.from_headers(claim.headers)
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: _ExecuteDriver())

    outcome = execute_task.run_execute_task(
        SimpleNamespace(
            runtime=SimpleNamespace(prompt_group="mock", execution="local"),
            tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1)),
        ),
        _ServerExecuteClient(client),
        _SuccessfulManager(payload),
        SimpleNamespace(
            project=SimpleNamespace(id=project_id),
            facts=[SimpleNamespace(id=fact_id) for fact_id in project_facts],
        ),
        "facts: []\n",
        SimpleNamespace(id=step["id"], description=step["description"]),
        SimpleNamespace(type="mock", env={}, name="worker-1"),
        identity=identity,
    )
    assert outcome == "success"
    detail = client.get(f"/projects/{project_id}")
    payload = detail.json()
    fact = next((item for item in payload["facts"] if item["id"] != "origin"), None)
    if fact is None:
        fact = next(item for item in payload.get("attempts", []) if item["id"] != "origin")
    return project_id, fact, detail.text


def test_execute_keeps_short_description_inline_without_artifact(client, monkeypatch):
    description = "A concise response was observed."

    _, fact, _ = _run_execute_response(client, monkeypatch, {"description": description})

    assert fact["description"] == description
    assert fact["artifact_ids"] == []


def test_execute_preserves_credentials_by_default(client, monkeypatch):
    monkeypatch.delenv("CAIRN_SCRUB_SECRETS", raising=False)
    project_id, fact, project_detail = _run_execute_response(
        client,
        monkeypatch,
        {"description": "Extracted password: hunter2 for user carlos"},
    )

    assert "hunter2" in fact["description"]
    assert "hunter2" in project_detail
    assert fact["artifact_ids"] == []
    assert client.get(f"/projects/{project_id}").status_code == 200


def test_execute_never_masks_fact_credentials(client, monkeypatch):
    monkeypatch.setenv("CAIRN_SCRUB_SECRETS", "1")
    project_id, fact, project_detail = _run_execute_response(
        client,
        monkeypatch,
        {"description": "Extracted password: hunter2 for user carlos"},
    )

    assert "hunter2" in project_detail
    assert fact["description"] == "Extracted password: hunter2 for user carlos"
    assert fact["artifact_ids"] == []
    assert client.get(f"/projects/{project_id}").status_code == 200


def test_execute_preserves_test_result_kind_and_metadata_as_attempt(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "The expected header was not observed.",
        "test_result": "not_observed",
        "test": {
            "key": "header-check",
            "question": "Was the expected header present?",
            "method": "Inspect the response headers.",
            "condition_fact_ids": ["origin"],
        },
    })

    assert fact["kind"] == "negative_result"
    assert fact["test_result"] == "not_observed"
    assert fact["source_fact_ids"] == ["origin"]
    assert fact["test_key"] == "header-check"
    assert fact["test_question"] == "Was the expected header present?"
    assert fact["test_method"] == "Inspect the response headers."
    assert fact["test_condition_fact_ids"] == ["origin"]
    detail = client.get(f"/projects/{project_id}").json()
    assert fact["id"] not in {item["id"] for item in detail["facts"]}
    assert fact["id"] in {item["id"] for item in detail["attempts"]}


def test_execute_keeps_bare_attempt_as_history_not_evidence(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "Observed literal output on the tested surface; no control was recorded.",
        "test_result": "not_observed",
    })

    assert fact["kind"] == "negative_result"
    assert fact["test_result"] == "not_observed"
    assert fact["description"] == "Observed literal output on the tested surface; no control was recorded."
    detail = client.get(f"/projects/{project_id}").json()
    assert fact["id"] not in {item["id"] for item in detail["facts"]}
    assert fact["id"] in {item["id"] for item in detail["attempts"]}


def test_execute_attempt_condition_ids_are_snapshot_filtered(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "Observed the tested surface; the only cited condition fact is unavailable.",
        "test_result": "not_observed",
        "test": {
            "key": "bounded-check",
            "question": "Was the behavior present?",
            "method": "Send the probe with the known-good baseline.",
            "condition_fact_ids": ["f999_hallucinated"],
        },
    }, project_facts=("origin",))

    assert fact["kind"] == "negative_result"
    assert fact["test_result"] == "not_observed"
    assert fact["test_key"] == "bounded-check"
    assert fact["test_condition_fact_ids"] == []
    assert fact["source_fact_ids"] == []
    detail = client.get(f"/projects/{project_id}").json()
    assert fact["id"] not in {item["id"] for item in detail["facts"]}
    assert fact["id"] in {item["id"] for item in detail["attempts"]}


def test_execute_attempt_keeps_surviving_condition_id(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "Observed the tested surface; one cited condition fact is in the snapshot.",
        "test_result": "not_observed",
        "test": {
            "key": "bounded-check",
            "question": "Was the behavior present?",
            "method": "Send the probe with the known-good baseline.",
            "condition_fact_ids": ["origin", "f999_hallucinated"],
        },
    }, project_facts=("origin",))

    assert fact["kind"] == "negative_result"
    assert fact["test_result"] == "not_observed"
    assert fact["test_key"] == "bounded-check"
    assert fact["test_question"] == "Was the behavior present?"
    assert fact["test_method"] == "Send the probe with the known-good baseline."
    assert fact["test_condition_fact_ids"] == ["origin"]
    detail = client.get(f"/projects/{project_id}").json()
    assert fact["id"] not in {item["id"] for item in detail["facts"]}
    assert fact["id"] in {item["id"] for item in detail["attempts"]}


def test_execute_creates_structured_finding(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "An unauthenticated administration endpoint was observed.",
        "finding": {
            "title": "Exposed administration endpoint",
            "description": "The endpoint was reachable without authentication.",
            "severity": "critical",
            "verification": "confirmed by the executing model",
            "verification_detail": "The response exposed the administration interface.",
            "data": {"endpoint": "https://example.test/admin"},
        },
    })

    findings = client.get(f"/projects/{project_id}/findings").json()
    assert len(findings) == 1
    assert findings[0]["fact_id"] == fact["id"]
    assert findings[0]["kind"] == "security_vulnerability"
    assert findings[0]["severity"] == "critical"
    assert findings[0]["title"] == "Exposed administration endpoint"
    assert findings[0]["location"] == "https://example.test/admin"
    assert findings[0]["verification"] == "confirmed by the executing model"
    assert findings[0]["verification_detail"] == (
        "The response exposed the administration interface."
    )


def test_execute_preserves_raw_credentials_in_finding_description(client, monkeypatch):
    monkeypatch.setenv("CAIRN_SCRUB_SECRETS", "1")
    project_id, _, _ = _run_execute_response(client, monkeypatch, {
        "description": "A credential disclosure was observed.",
        "finding": {
            "title": "Exposed credential",
            "description": "Extracted password: hunter2 for user carlos",
            "severity": "high",
        },
    })

    findings = client.get(f"/projects/{project_id}/findings").json()
    assert len(findings) == 1
    assert findings[0]["description"] == "Extracted password: hunter2 for user carlos"


def test_supported_execute_result_commits_acquired_capability(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "A reusable database credential was acquired.",
        "test_result": "supported",
        "test": {
            "key": "database-access",
            "question": "Was reusable database access acquired?",
            "condition_fact_ids": ["origin"],
        },
        "finding": {
            "title": "Database credential acquired",
            "description": "The credential is recorded by Fact pointer only.",
            "data": {
                "acquired": {
                    "type": "credential",
                    "scope": "database",
                    "value_ref": "origin",
                }
            },
        },
    })

    capabilities = client.get(f"/projects/{project_id}/capabilities").json()
    assert len(capabilities) == 1
    assert capabilities[0]["type"] == "credential"
    assert capabilities[0]["scope"] == "database"
    assert capabilities[0]["value_ref"] == "origin"
    assert capabilities[0]["source_fact_id"] == fact["id"]


def test_supported_execute_result_without_acquired_commits_no_phantom_capability(client, monkeypatch):
    project_id, _, _ = _run_execute_response(client, monkeypatch, {
        "description": "A reusable database credential and password were mentioned in notes.",
        "test_result": "supported",
        "test": {
            "key": "database-access",
            "question": "Was reusable database access acquired?",
            "condition_fact_ids": ["origin"],
        },
    })

    capabilities = client.get(f"/projects/{project_id}/capabilities").json()
    assert capabilities == []


def test_supported_execute_result_commits_explicit_other_capability_only(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "The expected behavior was confirmed.",
        "test_result": "supported",
        "acquired": [{"type": "other", "scope": "app:behavior"}],
        "test": {
            "key": "behavior-check",
            "question": "Was the expected behavior confirmed?",
            "condition_fact_ids": ["origin"],
        },
    })

    capabilities = client.get(f"/projects/{project_id}/capabilities").json()
    assert len(capabilities) == 1
    assert capabilities[0]["type"] == "other"
    assert capabilities[0]["scope"] == "app:behavior"
    assert capabilities[0]["value_ref"] == fact["id"]
    assert capabilities[0]["source_fact_id"] == fact["id"]


def test_acquired_capability_defaults_value_ref_to_published_fact(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "A reusable session was acquired.",
        "finding": {
            "title": "Session acquired",
            "description": "The session is recorded by Fact pointer only.",
            "data": {"acquired": {"type": "session", "scope": "application"}},
        },
    })

    capabilities = client.get(f"/projects/{project_id}/capabilities").json()
    assert len(capabilities) == 1
    assert capabilities[0]["type"] == "session"
    assert capabilities[0]["value_ref"] == fact["id"]


def test_unknown_capability_type_retries_invalid_reference_with_published_fact(client, monkeypatch):
    project_id, fact, _ = _run_execute_response(client, monkeypatch, {
        "description": "A reusable capability was acquired.",
        "finding": {
            "title": "Capability acquired",
            "description": "The capability is recorded by Fact pointer only.",
            "data": {
                "acquired": {
                    "type": "model-invented-type",
                    "value_ref": "missing-fact",
                },
            },
        },
    })

    capabilities = client.get(f"/projects/{project_id}/capabilities").json()
    assert len(capabilities) == 1
    assert capabilities[0]["type"] == "other"
    assert capabilities[0]["value_ref"] == fact["id"]


def test_capability_create_failure_does_not_fail_execute_step(client, monkeypatch, caplog):
    monkeypatch.setattr(
        _ServerExecuteClient,
        "create_capability",
        lambda *args, **kwargs: SimpleNamespace(
            ok=False, status_code=500, text="capability service unavailable",
        ),
    )

    project_id, _, _ = _run_execute_response(client, monkeypatch, {
        "description": "A reusable credential was acquired.",
        "finding": {
            "title": "Credential acquired",
            "description": "The credential is recorded by Fact pointer only.",
            "data": {"acquired": {"type": "credential"}},
        },
    })

    assert client.get(f"/projects/{project_id}/capabilities").json() == []
    assert "capability commit failed" in caplog.text


def test_capability_api_deduplicates_by_type_scope_and_value_ref(client):
    project_id = project(client)
    body = {
        "type": "session",
        "scope": None,
        "value_ref": "origin",
        "source_fact_id": "origin",
    }

    first = client.post(f"/projects/{project_id}/capabilities", json=body)
    second = client.post(f"/projects/{project_id}/capabilities", json=body)
    capabilities = client.get(f"/projects/{project_id}/capabilities")

    assert first.status_code == 201
    assert second.status_code == 201
    assert second.json()["id"] == first.json()["id"]
    assert capabilities.status_code == 200
    assert capabilities.json() == [second.json()]


def test_capability_api_rejects_plaintext_value_ref(client):
    project_id = project(client)

    response = client.post(
        f"/projects/{project_id}/capabilities",
        json={
            "type": "credential",
            "scope": "database",
            "value_ref": "plaintext-secret",
        },
    )

    assert response.status_code == 422
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT value_ref FROM capabilities WHERE project_id=?", (project_id,)
        ).fetchall() == []


def test_execute_stores_long_descriptions_as_artifacts_and_bounds_graph(client, monkeypatch):
    description = "response-body:" + "A" * 20_000
    finding_description = "finding-evidence:" + "B" * 30_000

    project_id, fact, serialized_graph = _run_execute_response(client, monkeypatch, {
        "description": description,
        "finding": {
            "title": "Large response finding",
            "description": finding_description,
            "severity": "high",
        },
    })

    assert fact["description"].startswith(description[:execute_task.MAX_FACT_DESCRIPTION])
    assert fact["description"].endswith(
        f"[Full output: artifact id {fact['artifact_ids'][0]}]"
    ) or fact["description"].endswith(
        f"[Full output: artifact id {fact['artifact_ids'][1]}]"
    )
    assert len(fact["description"]) < execute_task.MAX_FACT_DESCRIPTION + 100
    assert len(fact["artifact_ids"]) == 2
    artifact_contents = {
        client.get(f"/projects/{project_id}/artifacts/{artifact_id}/content").text
        for artifact_id in fact["artifact_ids"]
    }
    assert artifact_contents == {description, finding_description}
    assert description not in serialized_graph
    assert finding_description not in serialized_graph


def test_step_heartbeat_renews_execution_lease(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    headers = {
        key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")
    }
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (execution_id,),
        )

    heartbeat = client.post(
        f"/projects/{project_id}/steps/{step['id']}/heartbeat",
        headers=headers,
        json={"worker": "worker-1"},
    )

    assert heartbeat.status_code == 200
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] > "2000-01-01T00:00:00Z"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status,lease_expires_at FROM executions WHERE id=?", (execution_id,)
        ).fetchone()
    assert execution["status"] == "running"
    assert execution["lease_expires_at"] > "2000-01-01T00:00:00Z"


def test_local_process_heartbeat_reaches_server_and_renews_execution_lease(
    client, monkeypatch, tmp_path,
):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    headers = {
        key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")
    }
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (execution_id,),
        )

    heartbeat_statuses: list[int] = []

    def heartbeat() -> None:
        response = client.post(
            f"/projects/{project_id}/steps/{step['id']}/heartbeat",
            headers=headers,
            json={"worker": "worker-1"},
        )
        heartbeat_statuses.append(response.status_code)

    monkeypatch.setattr(local_process_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(0.08)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        heartbeat_callback=heartbeat,
    )
    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert heartbeat_statuses
    assert set(heartbeat_statuses) == {200}
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status,lease_expires_at FROM executions WHERE id=?", (execution_id,)
        ).fetchone()
    assert execution["status"] == "running"
    assert execution["lease_expires_at"] > "2000-01-01T00:00:00Z"


def test_decide_heartbeat_renews_execution_lease(client):
    project_id = project(client)
    claim = client.post(
        f"/projects/{project_id}/decisions/claim",
        json={"worker": "planner-1", "trigger": "event"},
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    headers = {
        key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")
    }
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (execution_id,),
        )

    heartbeat = client.post(
        f"/projects/{project_id}/decide/heartbeat", headers=headers, json={}
    )

    assert heartbeat.status_code == 200
    assert heartbeat.headers["X-Rabbit-Lease-Expires-At"] > "2000-01-01T00:00:00Z"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status,lease_expires_at FROM executions WHERE id=?", (execution_id,)
        ).fetchone()
    assert execution["status"] == "running"
    assert execution["lease_expires_at"] > "2000-01-01T00:00:00Z"


def test_expired_step_lease_is_reclaimed(client):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    }).json()
    first = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    first_execution_id = first.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (first_execution_id,),
        )

    reclaimed = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-2"}
    )

    assert reclaimed.status_code == 200
    assert reclaimed.json()["worker"] == "worker-2"
    assert reclaimed.headers["X-Rabbit-Execution-Id"] != first_execution_id
    with db.get_conn() as conn:
        old_execution = conn.execute(
            "SELECT status,finished_at FROM executions WHERE id=?", (first_execution_id,)
        ).fetchone()
    assert old_execution["status"] == "expired"
    assert old_execution["finished_at"] is not None


def test_expire_stale_sweep_logs_expired_execution_id(client, caplog):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "work", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (execution_id,),
        )
    caplog.set_level(logging.INFO, logger="cairn.server.routers.steps")

    response = client.post("/executions/expire-stale")

    assert response.status_code == 200
    assert response.json() == {"expired": 1}
    assert f"execution_id={execution_id}" in caplog.text
    assert f"project={project_id}" in caplog.text
    assert f"step={step['id']}" in caplog.text


def test_expired_decide_lease_is_reclaimed(client):
    project_id = project(client)
    first = client.post(
        f"/projects/{project_id}/decisions/claim",
        json={"worker": "planner-1", "trigger": "event"},
    )
    assert first.status_code == 200
    first_execution_id = first.headers["X-Rabbit-Execution-Id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at='2000-01-01T00:00:00Z' WHERE id=?",
            (first_execution_id,),
        )

    reclaimed = client.post(
        f"/projects/{project_id}/decisions/claim",
        json={"worker": "planner-2", "trigger": "event"},
    )

    assert reclaimed.status_code == 200
    assert reclaimed.headers["X-Rabbit-Execution-Id"] != first_execution_id
    assert reclaimed.json()["decide"]["worker"] == "planner-2"
    with db.get_conn() as conn:
        old_execution = conn.execute(
            "SELECT status,finished_at FROM executions WHERE id=?", (first_execution_id,)
        ).fetchone()
    assert old_execution["status"] == "expired"
    assert old_execution["finished_at"] is not None


def test_sqlite_wal_and_project_indexes_and_batched_project_build(client):
    project_id = project(client)
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "step one", "creator": "planner"},
    ).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"},
    )
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    fact = client.post(
        f"/projects/{project_id}/steps/{step['id']}/facts",
        json={"description": "observed port 80", "kind": "observation", "source_fact_ids": ["origin"], "artifact_ids": []},
        headers=headers,
    )
    assert fact.status_code == 201
    assert fact.json()["source_fact_ids"] == ["origin"]

    with db.get_conn() as conn:
        journal_mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
        indexes = {
            row[0] for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index'"
            ).fetchall()
        }

    assert str(journal_mode).lower() == "wal"
    assert {
        "idx_facts_project",
        "idx_steps_project_open",
        "idx_goals_project_status",
        "idx_executions_project_kind_status",
        "idx_findings_project",
        "idx_artifacts_project",
    } <= indexes

    detail = client.get(f"/projects/{project_id}").json()
    fact_by_id = {item["id"]: item for item in detail["facts"]}
    assert fact_by_id[fact.json()["id"]]["source_fact_ids"] == ["origin"]
    step_by_id = {item["id"]: item for item in detail["steps"]}
    assert step_by_id[step["id"]]["from"] == ["origin"]
