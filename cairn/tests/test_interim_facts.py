from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.prompting import build_decision_context
from cairn.server import db
from cairn.server.app import app
from cairn.server.services import build_project

TEST_INTERNAL_TOKEN = "cairn-core-test-token"


@pytest.fixture
def api_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "interim-facts.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    with TestClient(app, headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}) as client:
        yield client


def _make_project(api_client: TestClient) -> str:
    resp = api_client.post(
        "/projects",
        json={"title": "Interim Test", "origin": "https://target.example", "goal": "Verify milestone facts"},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["project"]["id"]


def _claim(api_client: TestClient, pid: str, worker: str = "w1", description: str = "Check endpoint"):
    step = api_client.post(
        f"/projects/{pid}/steps",
        json={"from": ["origin"], "description": description, "creator": "planner"},
    )
    assert step.status_code == 201, step.text
    step_id = step.json()["id"]
    claim = api_client.post(f"/projects/{pid}/steps/{step_id}/claim", json={"worker": worker})
    assert claim.status_code == 200, claim.text
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    return step_id, headers


def _interim(description: str, **extra) -> dict:
    return {
        "description": description,
        "kind": "observation",
        "test_result": "supported",
        "source_fact_ids": ["origin"],
        "artifact_ids": [],
        "interim": True,
        **extra,
    }


def _final(description: str, **extra) -> dict:
    return {
        "description": description,
        "kind": "observation",
        "test_result": "supported",
        "source_fact_ids": ["origin"],
        "artifact_ids": [],
        "interim": False,
        **extra,
    }


def _revisions(pid: str) -> tuple[int, int, int]:
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id=?",
            (pid,),
        ).fetchone()
    return row["knowledge_revision"], row["planning_revision"], row["event_seq"]


def test_interim_publish_revisions_dedupe_and_final_distinction(api_client: TestClient) -> None:
    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    before = _revisions(pid)

    first = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_interim("Verified admin session: session=ABC123"),
        headers=headers,
    )
    assert first.status_code == 201, first.text
    fact = first.json()
    assert fact["interim"] is True
    after = _revisions(pid)
    assert after == (before[0] + 1, before[1], before[2] + 1)

    # Identical retry returns the same Fact and does not bump revisions.
    retry = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_interim("Verified admin session: session=ABC123"),
        headers=headers,
    )
    assert retry.status_code == 201
    assert retry.json()["id"] == fact["id"]
    assert _revisions(pid) == after

    # The same payload as a final outcome is a distinct Fact.
    final_same = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_final("Verified admin session: session=ABC123"),
        headers=headers,
    )
    assert final_same.status_code == 201, final_same.text
    assert final_same.json()["id"] != fact["id"]
    assert final_same.json()["interim"] is False
    # Non-interim publish keeps existing behavior (revisions bumped by finish only).
    assert _revisions(pid) == after


def test_interim_validation_and_feature_gate(
    api_client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    base_url = f"/projects/{pid}/steps/{step_id}/facts"

    assert api_client.post(base_url, json=_interim("   "), headers=headers).status_code == 422
    assert api_client.post(base_url, json=_interim("x" * 801), headers=headers).status_code == 422
    assert api_client.post(
        base_url, json=_interim("negative", test_result="not_observed"), headers=headers,
    ).status_code == 422
    assert api_client.post(
        base_url,
        json={**_interim("negative"), "kind": "negative_result", "test_result": None},
        headers=headers,
    ).status_code == 422
    assert api_client.post(
        base_url,
        json={**_interim("error"), "kind": "execution_error", "test_result": None},
        headers=headers,
    ).status_code == 422

    monkeypatch.setenv("CAIRN_ENABLE_INTERIM_FACTS", "0")
    disabled = api_client.post(base_url, json=_interim("disabled milestone"), headers=headers)
    assert disabled.status_code == 409
    assert "disabled" in disabled.json()["detail"].lower()
    # Final Facts remain allowed when interim publication is disabled.
    allowed_final = api_client.post(base_url, json=_final("final outcome"), headers=headers)
    assert allowed_final.status_code == 201


def test_interim_cap_dedupe_before_cap_and_finish_rules(api_client: TestClient) -> None:
    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    base_url = f"/projects/{pid}/steps/{step_id}/facts"

    ids = []
    for i in range(4):
        resp = api_client.post(base_url, json=_interim(f"milestone {i}"), headers=headers)
        assert resp.status_code == 201, resp.text
        ids.append(resp.json()["id"])

    blocked = api_client.post(base_url, json=_interim("milestone 5"), headers=headers)
    assert blocked.status_code == 409
    assert "Milestone cap reached" in blocked.json()["detail"]
    # Dedupe happens before the cap: retrying an existing milestone works at the cap.
    retry = api_client.post(base_url, json=_interim("milestone 0"), headers=headers)
    assert retry.status_code == 201
    assert retry.json()["id"] == ids[0]

    # The final outcome Fact is exempt from the interim cap.
    final = api_client.post(base_url, json=_final("final outcome"), headers=headers)
    assert final.status_code == 201, final.text
    final_id = final.json()["id"]

    # finish_step rejects an interim Fact as the outcome.
    bad_finish = api_client.post(
        f"/projects/{pid}/steps/{step_id}/finish",
        json={"outcome_fact_id": ids[0]},
        headers=headers,
    )
    assert bad_finish.status_code == 409
    assert "interim" in bad_finish.json()["detail"].lower()

    good_finish = api_client.post(
        f"/projects/{pid}/steps/{step_id}/finish",
        json={"outcome_fact_id": final_id},
        headers=headers,
    )
    assert good_finish.status_code == 200, good_finish.text
    assert good_finish.json()["to"] == final_id

    detail = api_client.get(f"/projects/{pid}").json()
    by_id = {fact["id"]: fact for fact in detail["facts"]}
    assert by_id[ids[0]]["interim"] is True
    assert by_id[final_id]["interim"] is False


def test_complete_goal_requires_final_outcome_when_citing_interim(api_client: TestClient) -> None:
    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    interim = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_interim("verified positive interim"),
        headers=headers,
    ).json()
    final = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_final("final outcome"),
        headers=headers,
    ).json()
    finish = api_client.post(
        f"/projects/{pid}/steps/{step_id}/finish",
        json={"outcome_fact_id": final["id"]},
        headers=headers,
    )
    assert finish.status_code == 200

    only_interim = api_client.post(
        f"/projects/{pid}/goals/g001/complete",
        json={"from": [interim["id"]], "description": "Premature", "worker": "planner"},
    )
    assert only_interim.status_code == 409
    assert "non-interim" in only_interim.json()["detail"].lower()

    interim_plus_origin = api_client.post(
        f"/projects/{pid}/goals/g001/complete",
        json={"from": [interim["id"], "origin"], "description": "Still premature", "worker": "planner"},
    )
    assert interim_plus_origin.status_code == 409

    valid = api_client.post(
        f"/projects/{pid}/goals/g001/complete",
        json={"from": [interim["id"], final["id"]], "description": "Done", "worker": "planner"},
    )
    assert valid.status_code == 200, valid.text


def test_decision_context_renders_bounded_interim_section(api_client: TestClient) -> None:
    pid = _make_project(api_client)
    interim_ids: list[str] = []
    final_ids: list[str] = []
    for step_idx in range(3):
        step_id, headers = _claim(api_client, pid, worker=f"w{step_idx}", description=f"Step {step_idx}")
        for i in range(4):
            desc = f"interim milestone step {step_idx} item {i} " + ("detail " * 25)
            resp = api_client.post(
                f"/projects/{pid}/steps/{step_id}/facts",
                json=_interim(desc),
                headers=headers,
            )
            assert resp.status_code == 201, resp.text
            interim_ids.append(resp.json()["id"])
        final = api_client.post(
            f"/projects/{pid}/steps/{step_id}/facts",
            json=_final(f"final outcome {step_idx}"),
            headers=headers,
        )
        assert final.status_code == 201
        final_ids.append(final.json()["id"])

    with db.get_conn() as conn:
        project = build_project(conn, pid)
    context = build_decision_context(project)
    assert "# Interim Milestones" in context
    assert "not independently confirmed" in context
    assert "interim milestone step" in context
    assert "additional interim milestones omitted" in context
    interim_lines = [line for line in context.splitlines() if line.startswith("- id: f")]
    interim_rendered = [line for line in interim_lines if line in context[: context.find("# Key Facts")]]
    assert 1 <= len(interim_rendered) <= 8
    key_facts = context.split("# Key Facts", 1)[1]
    for fid in interim_ids:
        assert f"id: {fid}" not in key_facts
    assert any(fid in key_facts for fid in final_ids)


def test_interim_supported_fact_does_not_trigger_breakthrough(monkeypatch) -> None:
    from types import SimpleNamespace
    from cairn.dispatcher.scheduler import loop as loop_module
    from tests.test_scheduler_liveness import _loop, _prime_seen_facts, _project
    from cairn.dispatcher.prompting import build_decision_context as real_build  # noqa: F401

    now = [0.0]
    monkeypatch.setattr(loop_module.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(loop_module, "build_decision_context", lambda *args, **kwargs: "graph")
    project = _project()
    loop = _loop(project, task_type="decide")
    _prime_seen_facts(loop, project)
    project.facts.append(
        SimpleNamespace(
            id="f002", description="Interim milestone", test_result="supported", interim=True,
        )
    )
    # Suppress the normal evidence-review path and the 30s floor so only a
    # breakthrough could bypass the active cooldown.
    loop._evidence_reviewed_rev["project-1"] = 1
    loop._last_decide_end["project-1"] = -100.0
    loop._decide_cooldown_until["project-1"] = 100.0
    loop._dispatch()
    assert loop.client.decide_claims == 0
    assert loop._decide_waiting["project-1"]["reason"] == "cooldown"

    # The same fact as a non-interim supported Fact still triggers breakthrough.
    project2 = _project()
    project2.facts.append(
        SimpleNamespace(
            id="f002", description="confirmed result", test_result="supported", interim=False,
        )
    )
    loop2 = _loop(project2, task_type="decide")
    _prime_seen_facts(loop2, project2)
    loop2._evidence_reviewed_rev["project-1"] = 1
    loop2._last_decide_end["project-1"] = -100.0
    loop2._decide_cooldown_until["project-1"] = 100.0
    loop2._dispatch()
    assert loop2.client.decide_claims == 1


def test_interim_concurrent_cap_atomicity(api_client: TestClient) -> None:
    from concurrent.futures import ThreadPoolExecutor

    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    base_url = f"/projects/{pid}/steps/{step_id}/facts"
    for i in range(3):
        resp = api_client.post(base_url, json=_interim(f"pre-race {i}"), headers=headers)
        assert resp.status_code == 201

    def publish(desc: str) -> int:
        return api_client.post(base_url, json=_interim(desc), headers=headers).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        statuses = sorted(pool.map(publish, ["race-a", "race-b"]))
    assert statuses == [201, 409]
    with db.get_conn() as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM facts WHERE project_id=? AND interim=1", (pid,)
        ).fetchone()[0]
    assert count == 4


def test_delete_interim_fact_removes_source_citations(api_client: TestClient) -> None:
    pid = _make_project(api_client)
    step_id, headers = _claim(api_client, pid)
    interim = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json=_interim("to be deleted"),
        headers=headers,
    ).json()
    final = api_client.post(
        f"/projects/{pid}/steps/{step_id}/facts",
        json={
            **_final("final citing interim"),
            "source_fact_ids": ["origin", interim["id"]],
        },
        headers=headers,
    )
    assert final.status_code == 201
    deleted = api_client.delete(f"/projects/{pid}/facts/{interim['id']}")
    assert deleted.status_code == 204
    detail = api_client.get(f"/projects/{pid}").json()
    by_id = {fact["id"]: fact for fact in detail["facts"]}
    assert interim["id"] not in by_id
    assert interim["id"] not in by_id[final.json()["id"]]["source_fact_ids"]
