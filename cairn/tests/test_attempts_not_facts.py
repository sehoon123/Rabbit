from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.contracts import validate_execute_payload
from cairn.server import db
from cairn.server.app import app
from cairn.server.services import utcnow
TEST_INTERNAL_TOKEN = "cairn-core-test-token"


@pytest.fixture
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "attempts.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    with TestClient(app, headers={"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}) as value:
        yield value


def _create_project(client: TestClient) -> str:
    response = client.post(
        "/projects",
        json={"title": "attempts", "origin": "synthetic origin", "goal": "verify attempts boundary"},
    )
    assert response.status_code == 201
    return response.json()["project"]["id"]


def _insert_fact(
    client: TestClient,
    project_id: str,
    fact_id: str,
    *,
    kind: str = "observation",
    test_result: str | None = None,
) -> None:
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts(id,project_id,description,kind,test_result,created_at) VALUES(?,?,?,?,?,?)",
            (fact_id, project_id, f"record {fact_id}", kind, test_result, utcnow()),
        )


def test_validate_execute_payload_keeps_not_observed_as_attempt_without_gate() -> None:
    kind, result = validate_execute_payload({
        "accepted": True,
        "data": {
            "description": "The probe ran; no control was recorded and no test metadata was supplied.",
            "test_result": "not_observed",
        },
    })
    assert kind == "fact"
    assert result["test_result"] == "not_observed"
    assert "test" not in result


def test_validate_execute_payload_keeps_partial_test_metadata_for_history() -> None:
    kind, result = validate_execute_payload({
        "accepted": True,
        "data": {
            "description": "Attempt with partial historical metadata.",
            "test_result": "not_observed",
            "test": {"key": "partial-check", "question": "Did it appear?", "condition_fact_ids": ["origin"]},
        },
    })
    assert kind == "fact"
    assert result["test_result"] == "not_observed"
    assert result["test"]["key"] == "partial-check"
    assert result["test"]["condition_fact_ids"] == ["origin"]
    assert "method" not in result["test"]


def test_project_projection_separates_authoritative_facts_and_attempts(client: TestClient) -> None:
    project_id = _create_project(client)
    _insert_fact(client, project_id, "f001", test_result="supported")
    _insert_fact(client, project_id, "f002", kind="negative_result", test_result="not_observed")
    _insert_fact(client, project_id, "f003", test_result="inconclusive")
    _insert_fact(client, project_id, "f004", kind="execution_error", test_result="execution_error")
    _insert_fact(client, project_id, "f005")

    detail = client.get(f"/projects/{project_id}").json()
    assert {item["id"] for item in detail["facts"]} == {"origin", "f001", "f005"}
    assert {item["id"] for item in detail["attempts"]} == {"f002", "f003", "f004"}
    assert {item["id"] for item in client.get(f"/projects/{project_id}/facts").json()} == {
        "origin", "f001", "f005",
    }


def test_attempts_cannot_be_cited_as_step_or_goal_evidence(client: TestClient) -> None:
    project_id = _create_project(client)
    _insert_fact(client, project_id, "f_attempt", kind="negative_result", test_result="not_observed")

    rejected_step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["f_attempt"], "description": "Use attempt as prerequisite", "creator": "planner",
    })
    assert rejected_step.status_code == 404

    accepted_step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "Use origin", "creator": "planner",
    })
    assert accepted_step.status_code == 201

    rejected_goal = client.post(f"/projects/{project_id}/goals/g001/complete", json={
        "from": ["f_attempt"], "description": "Close goal on an attempt", "worker": "planner",
    })
    assert rejected_goal.status_code == 404
    detail = client.get(f"/projects/{project_id}").json()
    assert detail["goals"][0]["status"] == "active"


def test_execute_attempt_finishes_step_but_stays_history(client: TestClient) -> None:
    project_id = _create_project(client)
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["origin"], "description": "Probe the surface", "creator": "planner",
    }).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim", json={"worker": "worker-1"},
    )
    assert claim.status_code == 200
    headers = {
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    published = client.post(
        f"/projects/{project_id}/steps/{step['id']}/facts",
        headers=headers,
        json={
            "description": "Scoped attempt observed literal output.",
            "kind": "negative_result",
            "source_fact_ids": ["origin"],
            "artifact_ids": [],
            "test_result": "not_observed",
            "test": {
                "key": "probe-check",
                "question": "Did the marker execute?",
                "method": "Send marker and inspect rendered output.",
                "condition_fact_ids": ["origin"],
            },
        },
    )
    assert published.status_code == 201
    attempt = published.json()
    assert attempt["test_result"] == "not_observed"

    finished = client.post(
        f"/projects/{project_id}/steps/{step['id']}/finish",
        headers=headers,
        json={"outcome_fact_id": attempt["id"]},
    )
    assert finished.status_code == 200
    assert finished.json()["to"] == attempt["id"]

    detail = client.get(f"/projects/{project_id}").json()
    assert attempt["id"] not in {item["id"] for item in detail["facts"]}
    assert attempt["id"] in {item["id"] for item in detail["attempts"]}
    assert next(item for item in detail["steps"] if item["id"] == step["id"])["to"] == attempt["id"]


def test_authoritative_facts_remain_citable_evidence(client: TestClient) -> None:
    project_id = _create_project(client)
    _insert_fact(client, project_id, "f_supported", test_result="supported")
    _insert_fact(client, project_id, "f_observation")
    step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["f_supported", "f_observation"],
        "description": "Use verified evidence",
        "creator": "planner",
    })
    assert step.status_code == 201
    completed = client.post(f"/projects/{project_id}/goals/g001/complete", json={
        "from": ["f_supported"], "description": "Verified evidence completes the goal", "worker": "planner",
    })
    assert completed.status_code == 200


def test_v2_decide_requires_positive_witness_for_coverage() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide = load_prompt("v2", "decide.md")
    assert "Supported negative observations are citable Facts, never coverage" in decide
    assert "a completed Step means execution ended, not coverage" in decide
    assert "Only a positive witness of the claimed behavior on the exact named surface grants coverage for that surface" in decide
    assert "unproven surfaces remain unknown or explicitly deferred without automatic retry" in decide
    assert "confirms its Step tested the core question" not in decide
    assert "Supported negative observations are citable Facts" not in load_prompt("default", "decide.md")


def test_v2_execute_requires_version_verification_and_advisory_lookup() -> None:
    from cairn.dispatcher.prompting import load_prompt

    execute = load_prompt("v2", "execute.md")
    assert "Before version-specific probes or CVE claims, verify the target's component, version/build, patch status, and environment" in execute
    assert "Check live advisories (vendor/distro preferred) for that exact version" in execute
    assert "record the source and affected/fixed range" in execute
    assert "Treat Step examples as nonbinding" in execute
    assert "mark missing version/patch/lookup as inconclusive" in execute
    default = load_prompt("default", "execute.md")
    assert "Versioned targets" not in default
    assert "Before version-specific probes or CVE claims" not in default


def test_v2_execute_clarifies_hypothesis_outcome_and_probe_validity() -> None:
    from cairn.dispatcher.prompting import load_prompt

    execute = load_prompt("v2", "execute.md")
    assert "Use `test_result` to label the Step's stated hypothesis" in execute
    assert "never adjust it to preserve incidental findings or capabilities" in execute
    assert "Record independently verified incidental findings and usable capabilities in `findings`/`acquired` regardless of that outcome" in execute
    assert "A negative conclusion requires a valid, isolated probe whose control produced the expected observable signal; invalid or ambiguous probes are inconclusive" in execute
    assert "invalid/ambiguous probes as inconclusive" not in execute
    default = load_prompt("default", "execute.md")
    assert "label the Step's stated hypothesis" not in default
    assert "whose control produced the expected observable signal" not in default


def test_v2_decide_forbids_negative_enumeration_as_step_success() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide = load_prompt("v2", "decide.md")
    assert "Define success as goal-relevant evidence or a bounded, valid negative that changes a named next decision" in decide
    assert "exhaustive per-payload negative enumeration is not a success criterion" in decide
    assert "exhaustive per-payload negative enumeration is not a success criterion" not in load_prompt("default", "decide.md")


def test_v2_decide_treats_step_scope_as_provisional_before_negatives() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide = load_prompt("v2", "decide.md")
    assert "Treat proposed scope as provisional" in decide
    assert "before relying on a negative or declaring exhaustion, consider plausible decision-relevant omissions" in decide
    assert "investigate them within budget or explicitly defer them, and mark unexamined scope unknown" in decide
    assert "Treat proposed scope as provisional" not in load_prompt("default", "decide.md")


def test_confirmed_attempt_linked_finding_does_not_make_attempt_citable(client: TestClient) -> None:
    project_id = _create_project(client)
    _insert_fact(client, project_id, "f_attempt", kind="negative_result", test_result="not_observed")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO findings(id,project_id,fact_id,kind,severity,title,description,verification,created_at) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            ("v001", project_id, "f_attempt", "security_vulnerability", "low", "Incidental visible finding",
             "Confirmed incidental finding linked to an attempt.", "confirmed", utcnow()),
        )
    detail = client.get(f"/projects/{project_id}").json()
    assert [item["id"] for item in detail["facts"]] == ["origin"]
    assert "f_attempt" in {item["id"] for item in detail["attempts"]}
    assert detail["findings"][0]["id"] == "v001"

    rejected_step = client.post(f"/projects/{project_id}/steps", json={
        "from": ["f_attempt"], "description": "Cite visible finding's attempt source", "creator": "planner",
    })
    assert rejected_step.status_code == 404
    rejected_goal = client.post(f"/projects/{project_id}/goals/g001/complete", json={
        "from": ["f_attempt"], "description": "Close goal on visible finding's source", "worker": "planner",
    })
    assert rejected_goal.status_code == 404


def test_v2_prompts_trim_incident_examples_and_duplicate_negative_wording() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide = load_prompt("v2", "decide.md")
    execute = load_prompt("v2", "execute.md")
    both = decide + execute
    for forbidden in (
        "single-slot exploit server",
        "STORE+DELIVER",
        "delivered or attempted delivery to a victim",
        "authoritative access log/callback source",
    ):
        assert forbidden not in both
    assert "boundary-scoped" not in both
    assert "Write autonomous, testable Steps" in decide
    assert "Versioned-component intel" not in decide
    assert "Check live advisories (vendor/distro preferred) for that exact version" in execute
    assert "Serialize writers on a shared mutable resource: one owning Step at a time" in decide
    assert "one Step owns it throughout its write-and-use sequence" in execute
    assert "Past attempts (`-> attempt` in `Recent Completed / Abandoned Steps`) are history, not evidence" in decide
    assert "`not_observed`/`inconclusive`/`execution_error` attempts are history, not Facts" in decide
    assert "any goal-completion claim citing an interim Fact must also cite a non-interim Step outcome Fact supporting that claim" in decide
    assert "Before reporting absence, re-check the current authoritative evidence source and allow for delayed effects" in execute
    assert "never mask or redact" in execute

def test_v2_prompts_prioritize_confirmed_lead_depth_over_breadth() -> None:
    from cairn.dispatcher.prompting import load_prompt

    decide = load_prompt("v2", "decide.md")
    execute = load_prompt("v2", "execute.md")
    assert "Depth before breadth" in decide
    assert "prioritize confirmed or verified weaknesses over unprobed surfaces" in decide
    assert "keep the next Step on the strongest lead until its impact is verified or a concrete blocker forces a switch" in decide
    assert "Pursue independent claims only when they do not displace a stronger lead" in decide
    assert "use negative checks only when they retire a hypothesis or change the next action" in decide
    assert "breadth across independent claims is part of the deliverable" not in decide
    assert "deepen the strongest confirmed lead toward its furthest Goal-relevant consequence before switching" in execute
    assert "no confirmed lead has untested Goal-relevant consequences" in execute
    assert "angles are exhausted" not in execute
    for phrase in (
        "Depth before breadth",
        "deepen the strongest confirmed lead",
        "no confirmed lead has untested Goal-relevant consequences",
    ):
        assert phrase not in load_prompt("default", "decide.md")
        assert phrase not in load_prompt("default", "execute.md")

def test_v2_execute_allows_bounded_public_research_without_writeups() -> None:
    from cairn.dispatcher.prompting import load_prompt

    execute = load_prompt("v2", "execute.md")
    assert "Use available shell/network tools to search public documentation, use relevant open-source tooling when appropriate, and validate findings against the target" in execute
    assert "When missing tool, protocol, or language knowledge" not in execute
    assert "Never send secrets or target-specific evidence externally" not in execute
    assert "never search for challenge write-ups or solutions" not in execute
    default = load_prompt("default", "execute.md")
    assert "When missing tool, protocol, or language knowledge" not in default
    assert "search public documentation" not in default
