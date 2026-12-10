from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.contracts import validate_decide_payload, validate_execute_payload
from cairn.dispatcher.prompting import build_decision_context
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.tasks import execute as execute_task
from cairn.server import db
from cairn.server.app import _static_cache_control, app
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step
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


def test_product_accuracy_endpoints_do_not_report_uncollected_values_as_zero(client):
    project_id = project(client)

    batch = client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": ["fact-1"], "status": "confirmed"},
    )
    assert batch.status_code == 200
    assert batch.json() == {
        "accepted": False,
        "error": "Review status persistence is not supported",
    }

    campaign = client.get(f"/api/projects/{project_id}/campaign")
    assert campaign.status_code == 200
    assert campaign.json()["counts"]["high_value_vulnerabilities"] is None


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
    assert "## All Facts\n- [origin] Admin credential exposed password access" in report.text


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


def test_decision_context_is_bounded_and_keeps_goals_steps_and_referenced_facts():
    facts = [
        Fact(
            id="origin",
            description="https://bounded-context.invalid",
            created_at="2026-01-01T00:00:00Z",
        ),
        Fact(
            id="f001",
            description="Referenced execution error must remain visible",
            kind="execution_error",
            test_result="execution_error",
            created_at="2026-01-01T00:00:01Z",
        ),
    ]
    facts.extend(
        Fact(
            id=f"f{index:03d}",
            description=f"Supported observation {index}: " + "x" * 300,
            test_result="supported",
            created_at=f"2026-01-01T00:00:{index:02d}Z",
        )
        for index in range(2, 62)
    )
    project_detail = ProjectDetail(
        project=ProjectMeta(
            id="project-bounded",
            title="Bounded decision context",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[
            Step(
                id="s001",
                **{"from": ["f001"]},
                description="Investigate the referenced failure",
                goal_id="g001",
                creator="planner",
                created_at="2026-01-01T00:01:00Z",
            )
        ],
        goals=[
            Goal(
                id="g001",
                description="Find the bounded result",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )

    context = build_decision_context(project_detail, byte_limit=4 * 1024)

    assert len(context.encode("utf-8")) <= 4 * 1024 < 128 * 1024
    assert "Find the bounded result" in context
    assert "Investigate the referenced failure" in context
    assert "Referenced execution error must remain visible" in context
    assert "additional facts omitted" in context


def test_contracts_accept_simple_decide_and_execute():
    kind, data = validate_decide_payload({"steps": [{"from": ["origin"], "description": "x"}]}, True, 3)
    assert kind == "steps" and data["steps"][0]["description"] == "x"
    assert validate_execute_payload({"description": "observed"}) == ("fact", {"description": "observed"})
    assert validate_execute_payload({
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {"key": "bounded-check", "question": "Was it present?", "condition_fact_ids": ["origin"]},
    }) == ("fact", {
        "description": "not observed in scope",
        "test_result": "not_observed",
        "test": {"key": "bounded-check", "question": "Was it present?", "condition_fact_ids": ["origin"]},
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


class _CompletedExecuteProcess:
    def __init__(self, stdout):
        self.stdout = stdout

    def start(self):
        pass

    def communicate(self, timeout):
        return SimpleNamespace(
            returncode=0, timed_out=False, cancelled=False, stdout=self.stdout, stderr="",
        )


class _CompletedExecuteManager:
    def __init__(self, stdout):
        self.process = _CompletedExecuteProcess(stdout)

    def ensure_running(self, project_id):
        return project_id

    def build_exec_process(self, *args, **kwargs):
        return self.process


class _ServerReleaseClient:
    def __init__(self, server):
        self.server = server

    def release_step(self, project_id, step_id, worker, identity, idempotency_key):
        return self.server.post(
            f"/projects/{project_id}/steps/{step_id}/release",
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
            json={"worker": worker},
        )


class _ServerExecuteClient(_ServerReleaseClient):
    def publish_fact(
        self, project_id, step_id, description, kind, source_fact_ids, artifact_ids,
        identity, idempotency_key, test_result=None, test=None,
    ):
        response = self.server.post(
            f"/projects/{project_id}/steps/{step_id}/facts",
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
            json={
                "description": description,
                "kind": kind,
                "source_fact_ids": source_fact_ids,
                "artifact_ids": artifact_ids,
                "test_result": test_result,
                "test": test,
            },
        )
        return SimpleNamespace(ok=response.is_success, data=SimpleNamespace(**response.json()))

    def finish_step(self, project_id, step_id, outcome_fact_id, identity, idempotency_key):
        response = self.server.post(
            f"/projects/{project_id}/steps/{step_id}/finish",
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
            json={"outcome_fact_id": outcome_fact_id},
        )
        return SimpleNamespace(ok=response.is_success, data=response.json())


def test_execute_preserves_not_observed_result_and_test_metadata(client, monkeypatch):
    project_id = project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "bounded check", "creator": "planner"
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"}
    )
    identity = ExecuteIdentity.from_headers(claim.headers)
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: _ExecuteDriver())
    model_result = (
        '{"accepted":true,"data":{"description":"Header was absent",'
        '"test_result":"not_observed","test":{"key":"header-check",'
        '"question":"Was the header present?","method":"Inspect the response",'
        '"condition_fact_ids":["origin"]},"finding":{"title":"Missing header",'
        '"description":"The response omitted the header","severity":"low"}}}'
    )

    outcome = execute_task.run_execute_task(
        SimpleNamespace(
            runtime=SimpleNamespace(prompt_group="mock", execution="local"),
            tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1)),
        ),
        _ServerExecuteClient(client),
        _CompletedExecuteManager(model_result),
        SimpleNamespace(project=SimpleNamespace(id=project_id)),
        "facts: []\n",
        SimpleNamespace(id=step["id"], description=step["description"]),
        SimpleNamespace(type="mock", env={}, name="worker-1"),
        identity=identity,
    )

    assert outcome == "success"
    fact = next(
        item for item in client.get(f"/projects/{project_id}").json()["facts"]
        if item["producer_step_id"] == step["id"]
    )
    assert fact["kind"] == "negative_result"
    assert fact["test_result"] == "not_observed"
    assert fact["source_fact_ids"] == ["origin"]
    assert fact["test_key"] == "header-check"
    assert fact["test_question"] == "Was the header present?"
    assert fact["test_method"] == "Inspect the response"
    assert fact["test_condition_fact_ids"] == ["origin"]
    assert fact["description"].startswith("Header was absent\n\nFinding:\n")
    assert '"title": "Missing header"' in fact["description"]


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
    reclaimed = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-2"}
    )
    assert reclaimed.status_code == 200
    assert reclaimed.json()["worker"] == "worker-2"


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
