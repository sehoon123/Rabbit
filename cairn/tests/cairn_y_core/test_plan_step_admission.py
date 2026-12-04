import json

import pytest

from cairn.dispatcher.protocol.client import DecisionIdentity, validate_plan_commit_response
from cairn.server import db
from cairn.server.evidence import command_evidence
from cairn.server.models import (
    ConflictCandidateCommand,
    ConfirmConflictCommand,
    FactEvidenceRef,
    PlanDeltaRequest,
    SupersedesCommand,
)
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


@pytest.mark.parametrize("typed_first", [True, False], ids=["typed-first", "untyped-first"])
def test_apply_keeps_the_typed_step_when_mixed_proposals_share_goal_text_and_sources(client, typed_first):
    project_id = _new_fixture(client)
    typed = _fixture_test("typed")
    untyped = {
        "client_key": "untyped", "goal_id": typed["goal_id"],
        "from": list(reversed(typed["from"])), "description": typed["description"],
    }
    proposals = [typed, untyped] if typed_first else [untyped, typed]
    _, applied = _propose(client, project_id, *proposals)
    commit = applied.json()
    assert set(commit["created_steps"]) == {"typed"}
    assert commit["skipped_duplicate_step_keys"] == ["untyped"]
    [saved] = client.get(f"/projects/{project_id}").json()["steps"]
    assert saved["id"] == commit["created_steps"]["typed"]
    assert saved["test_key"] == typed["test_key"]
    assert saved["test_condition_fact_ids"] == typed["test_condition_fact_ids"]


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
        assert commit["outcome"] == "incomplete"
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


@pytest.mark.parametrize("remaining_work", [False, True], ids=["no-frontier", "admissible-frontier"])
def test_apply_duplicate_only_plan_reports_incomplete_unless_an_admissible_step_remains(client, remaining_work):
    project_id = _new_fixture(client)
    goal = client.post(f"/projects/{project_id}/goals", json={
        "description": "Independent fixture criterion", "creator": "operator", "parent_goal_id": "g001",
    })
    assert goal.status_code == 201, goal.text
    other_goal = goal.json()["id"]
    original = _fixture_test("first")
    _, first = _propose(client, project_id, original)
    original_id = first.json()["created_steps"]["first"]
    _conclude(client, project_id, original, original_id, "supported")
    other_step = None
    if remaining_work:
        pending = client.post(f"/projects/{project_id}/steps", json={
            "description": "Check the independent criterion", "goal_id": other_goal,
            "from": ["origin"], "creator": "operator",
        })
        assert pending.status_code == 201, pending.text
        other_step = pending.json()["id"]

    repeat = _fixture_test("repeat")
    claim, applied = _propose(client, project_id, repeat)
    commit = applied.json()
    assert commit["outcome"] == ("planned" if remaining_work else "incomplete")
    assert commit["created_steps"] == {} and commit["skipped_duplicate_step_keys"] == ["repeat"]
    assert commit["planning_revision"] == _basis(claim)["planning_revision"]
    identity = DecisionIdentity.from_headers(claim.headers)
    delta = PlanDeltaRequest.model_validate({"basis": _basis(claim), "steps": [repeat]})
    validate_plan_commit_response(commit, applied.headers, project_id=project_id, identity=identity, delta=delta)

    with db.get_conn() as conn:
        [terminal] = conn.execute(
            "SELECT type, payload_json FROM events WHERE project_id = ? AND event_seq > ?",
            (project_id, _basis(claim)["event_seq"]),
        ).fetchall()
    assert terminal["type"] == ("decision.applied" if remaining_work else "decision.incomplete")
    assert json.loads(terminal["payload_json"])["result_kind"] == (
        "work_remains" if remaining_work else "terminal_limitation"
    )

    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == "none"
    assert {goal["id"] for goal in detail.json()["goals"] if goal["status"] == "active"} == {"g001", other_goal}
    lifecycle = client.get(f"/projects/{project_id}/lifecycle")
    assert lifecycle.status_code == 200, lifecycle.text
    assert lifecycle.json()["progress_state"] == ("ready" if remaining_work else "attention_required")
    assert lifecycle.json()["autonomous_work_available"] is remaining_work
    if other_step is None:
        assert lifecycle.json()["availability_blockers"] == ["no_admissible_frontier"]
        work_remains = PlanDeltaRequest.model_validate({"basis": _basis(claim), "no_op": {"kind": "work_remains"}})
        unrequested_incomplete = {key: value for key, value in commit.items() if key != "skipped_duplicate_step_keys"}
        with pytest.raises(ValueError, match="PlanCommit does not match submitted Decision"):
            validate_plan_commit_response(
                unrequested_incomplete, applied.headers, project_id=project_id, identity=identity, delta=work_remains,
            )
    else:
        # Historical work_remains remains replayable after the frontier disappears.
        abandoned = client.patch(f"/projects/{project_id}/steps/{other_step}", json={"abandoned": True})
        assert abandoned.status_code == 200 and abandoned.json()["abandoned"], abandoned.text
    before_replay = _authority(project_id)
    replay = _apply(client, project_id, claim, {"steps": [repeat]}, "apply-repeat")
    assert replay.status_code == 200 and replay.content == applied.content, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _authority(project_id) == before_replay


@pytest.mark.parametrize("result", ["inconclusive", "execution_error"])
def test_apply_allows_one_reason_limited_retry_per_test_identity(client, result):
    project_id = _new_fixture(client)
    for key in ("first", "retry"):
        attempt = _fixture_test(key)
        _, response = _propose(client, project_id, attempt)
        step_id = response.json()["created_steps"][key]
        assert _conclude(client, project_id, attempt, step_id, result)["test_result"] == result

    _, exhausted = _propose(client, project_id, _fixture_test("exhausted"))
    assert exhausted.json()["outcome"] == "incomplete"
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


@pytest.mark.parametrize("confirmed", [False, True], ids=["candidate", "confirmed"])
def test_apply_counts_a_confirmed_conflict_as_an_unsettled_attempt(client, confirmed):
    project_id = _new_fixture(client)
    original = _fixture_test("first")
    _, first = _propose(client, project_id, original)
    fact = _conclude(client, project_id, original, first.json()["created_steps"]["first"], "supported")
    pair = sorted([fact["id"], "scope-peer"])
    reference = FactEvidenceRef(kind="fact", fact_id="scope-peer")
    candidate, _, _ = command_evidence(
        project_id=project_id, actor_id="user:test", submission_key="suggest-fixture-conflict",
        command=ConflictCandidateCommand(
            command="conflict_candidate", expected_project_epoch=0, fact_ids=pair,
            reason="The recorded fixture observations might disagree", evidence_ref=reference,
        ),
    )
    if confirmed:
        command_evidence(
            project_id=project_id, actor_id="user:test", submission_key="confirm-fixture-conflict",
            command=ConfirmConflictCommand(
                command="confirm_conflict", expected_project_epoch=0, fact_ids=pair,
                candidate_event_seq=candidate.event_seq,
                reason="The fixture observations were confirmed to disagree", evidence_ref=reference,
            ),
        )

    retry = _fixture_test("retry")
    _, response = _propose(client, project_id, retry)
    applied = response.json()
    if not confirmed:
        assert applied["outcome"] == "incomplete"
        assert applied["created_steps"] == {} and applied["skipped_duplicate_step_keys"] == ["retry"]
        return
    assert set(applied["created_steps"]) == {"retry"}
    assert "skipped_duplicate_step_keys" not in applied
    _conclude(client, project_id, retry, applied["created_steps"]["retry"], "inconclusive")
    _, exhausted = _propose(client, project_id, _fixture_test("exhausted"))
    exhausted_commit = exhausted.json()
    assert exhausted_commit["outcome"] == "incomplete"
    assert exhausted_commit["created_steps"] == {} and exhausted_commit["skipped_duplicate_step_keys"] == ["exhausted"]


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
