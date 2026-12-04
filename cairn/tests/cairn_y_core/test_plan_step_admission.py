import pytest

from cairn.server import db
from cairn.server.evidence import command_evidence
from cairn.server.models import FactEvidenceRef, SupersedesCommand
from test_decision_automation import (
    _apply,
    _basis,
    _claim,
    _claim_execute,
    _create_project,
    _identity_headers,
    _install_candidate_fact,
    client,
)
from test_project_review_admission import _authority


def _fixture_test(client_key):
    return {
        "client_key": client_key, "goal_id": "g001", "from": ["origin", "scope-peer"],
        "description": "Read the fixture's READY field",
        "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
        "test_method": "Read the READY field", "test_condition_fact_ids": ["edition-one", "ready-field"],
    }


def _new_fixture(client):
    project_id = _create_project(client, title="Step test admission")
    for fact_id in ("scope-peer", "edition-one", "ready-field", "edition-two"):
        _install_candidate_fact(project_id, fact_id)
    return project_id


def _propose(client, project_id, *steps):
    key = steps[0]["client_key"]
    claim = _claim(client, project_id, f"decide-{key}")
    assert claim.status_code == 200, claim.text
    response = _apply(client, project_id, claim, {"steps": steps}, f"apply-{key}")
    assert response.status_code == 200, response.text
    return claim, response


def _conclude(client, project_id, step, step_id, test_result, **test_overrides):
    key = step["client_key"]
    claim = _claim_execute(client, project_id, step_id, f"execute-{key}")
    test = {name.removeprefix("test_"): value for name, value in step.items() if name.startswith("test_")}
    response = client.post(
        f"/projects/{project_id}/steps/{step_id}/conclude",
        headers=_identity_headers(claim, key=f"conclude-{key}"),
        json={"worker": "executor", "description": "Fixture result", "test_result": test_result,
              "test": test | test_overrides},
    )
    assert response.status_code == 200, response.text
    return response.json()["fact"]


def test_apply_distinguishes_changed_conditions_from_an_equivalent_open_check(client):
    project_id = _new_fixture(client)
    original = _fixture_test("first")
    _, first = _propose(client, project_id, original)
    original_id = first.json()["created_steps"]["first"]
    changed = _fixture_test("new-edition") | {"test_condition_fact_ids": ["edition-two", "ready-field"]}
    _, second = _propose(
        client, project_id, changed,
        original | {"client_key": "reworded", "description": "Inspect the same field again"},
        changed | {"client_key": "batch-copy", "test_condition_fact_ids": ["ready-field", "edition-two"]},
    )
    assert second.json()["skipped_duplicate_step_keys"] == ["reworded", "batch-copy"]
    [changed_id] = second.json()["created_steps"].values()
    assert changed_id != original_id
    detail = client.get(f"/projects/{project_id}").json()
    assert {step["id"]: step["test_condition_fact_ids"] for step in detail["steps"]} == {
        original_id: original["test_condition_fact_ids"], changed_id: changed["test_condition_fact_ids"],
    }


@pytest.mark.parametrize("result,change,reuse", [
    pytest.param("supported", {}, True, id="identical-support"),
    pytest.param("not_observed", {}, True, id="identical-scoped-negative"),
    pytest.param("supported", {"test_condition_fact_ids": ["edition-two", "ready-field"]}, False, id="changed-condition"),
    pytest.param("supported", {"test_method": "Cross-check the edition"}, False, id="changed-method"),
    pytest.param("supported", {"goal_id": None}, False, id="different-target"),
    pytest.param("supported", {"test_key": "fixture-value"}, False, id="different-question"),
    pytest.param("not_observed", {"from": ["origin", "scope-peer", "wider-scope"]}, False, id="wider-negative-scope"),
])
def test_apply_reuses_only_an_equivalent_linked_conclusive_test(client, result, change, reuse):
    project_id = _new_fixture(client)
    original = _fixture_test("first")
    _, first = _propose(client, project_id, original)
    step_id = first.json()["created_steps"]["first"]
    fact = _conclude(client, project_id, original, step_id, result)
    # An unrelated Fact/revision is deliberately not a new test condition.
    with db.get_conn() as conn:
        revision = conn.execute(
            "SELECT knowledge_revision FROM projects WHERE id = ?", (project_id,),
        ).fetchone()[0]
    unrelated = client.post(f"/projects/{project_id}/steps", json={
        "description": "Make an unrelated fixture note", "from": ["origin"], "creator": "operator",
    })
    assert unrelated.status_code == 201, unrelated.text
    unrelated_id = unrelated.json()["id"]
    note_claim = _claim_execute(client, project_id, unrelated_id, "execute-note")
    note = client.post(
        f"/projects/{project_id}/steps/{unrelated_id}/conclude",
        headers=_identity_headers(note_claim, key="conclude-note"),
        json={"worker": "executor", "description": "Unrelated fixture note"},
    )
    assert note.status_code == 200, note.text
    if change.get("from"):
        _install_candidate_fact(project_id, "wider-scope")

    repeat = _fixture_test("repeat") | {
        "description": "Check readiness in the fixture", "from": list(reversed(original["from"])),
        "test_condition_fact_ids": list(reversed(original["test_condition_fact_ids"])),
    } | change
    claim, applied = _propose(client, project_id, repeat)
    assert _basis(claim)["knowledge_revision"] > revision
    commit = applied.json()
    if reuse:
        assert commit["created_steps"] == {} and commit["skipped_duplicate_step_keys"] == ["repeat"]
        assert commit["planning_revision"] == _basis(claim)["planning_revision"]
    else:
        assert set(commit["created_steps"]) == {"repeat"}
        assert "skipped_duplicate_step_keys" not in commit
    detail = client.get(f"/projects/{project_id}").json()
    assert next(f for f in detail["facts"] if f["id"] == fact["id"]) == fact
    assert [f["id"] for f in detail["facts"] if f.get("test_result")] == [fact["id"]]
    assert {s["id"] for s in detail["steps"]} == {step_id, unrelated_id, *commit["created_steps"].values()}
    replay = _apply(client, project_id, claim, {"steps": [repeat]}, "apply-repeat")
    assert replay.status_code == 200 and replay.content == applied.content, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


@pytest.mark.parametrize("result", ["inconclusive", "execution_error"])
def test_apply_allows_one_reason_limited_retry_per_test_identity(client, result):
    project_id = _new_fixture(client)
    for key in ("first", "retry"):
        attempt = _fixture_test(key)
        _, response = _propose(client, project_id, attempt)
        step_id = response.json()["created_steps"][key]
        assert _conclude(client, project_id, attempt, step_id, result)["test_result"] == result

    _, exhausted = _propose(client, project_id, _fixture_test("exhausted"))
    assert exhausted.json()["created_steps"] == {}
    assert exhausted.json()["skipped_duplicate_step_keys"] == ["exhausted"]
    _, changed = _propose(client, project_id, _fixture_test("changed") | {"test_condition_fact_ids": ["edition-two"]})
    assert set(changed.json()["created_steps"]) == {"changed"}


@pytest.mark.parametrize("result_issue", ["different-method", "superseded"])
def test_apply_does_not_reuse_a_result_that_did_not_settle_the_requested_check(client, result_issue):
    project_id = _new_fixture(client)
    original = _fixture_test("first")
    _, first = _propose(client, project_id, original)
    overrides = {"method": "Read another field"} if result_issue == "different-method" else {}
    fact = _conclude(client, project_id, original, first.json()["created_steps"]["first"], "supported", **overrides)
    if result_issue == "superseded":
        _install_candidate_fact(project_id, "correction")
        command_evidence(
            project_id=project_id, actor_id="user:test", submission_key="correct-result",
            command=SupersedesCommand(
                command="supersedes", expected_project_epoch=0, reason="The result cited the wrong fixture field",
                replaced_fact_id=fact["id"], replacement_fact_id="correction",
                evidence_ref=FactEvidenceRef(kind="fact", fact_id="correction"),
            ),
        )
    _, response = _propose(client, project_id, _fixture_test("fresh-check"))
    assert set(response.json()["created_steps"]) == {"fresh-check"}


@pytest.mark.parametrize("location", ["missing", "other-project", "deleted-after-freeze"])
def test_apply_requires_a_condition_fact_in_both_snapshot_and_live_project(client, location):
    project_id = _new_fixture(client)
    fact_id = "does-not-exist"
    if location == "other-project":
        other = _create_project(client, title="Other project")
        _install_candidate_fact(other, fact_id)
    if location == "deleted-after-freeze":
        fact_id = "edition-one"
    claim = _claim(client, project_id)
    assert claim.status_code == 200, claim.text
    if location == "deleted-after-freeze":
        with db.get_conn() as conn:
            assert conn.execute("DELETE FROM facts WHERE project_id = ? AND id = ?", (project_id, fact_id)).rowcount == 1
    before = _authority(project_id)
    bad = _fixture_test("bad-reference") | {"test_condition_fact_ids": [fact_id]}
    response = _apply(client, project_id, claim, {"steps": [bad]})
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    if location == "deleted-after-freeze":
        assert detail["code"] == "INVALID_PROJECT_HISTORY" and "frozen Fact reference" in detail["message"]
    else:
        assert detail["code"] == "INVALID_PLAN_DELTA" and f"Step condition Fact {fact_id}" in detail["message"]
    assert _authority(project_id) == before
