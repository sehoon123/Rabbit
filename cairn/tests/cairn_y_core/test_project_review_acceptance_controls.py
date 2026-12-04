"""P13a positive and typed-refusal controls: a deny-everything brake cannot pass."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json

import pytest

from cairn.context_capacity import FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    SELECTED_DECISION_CONTEXT_POLICY, DecisionContextBudgetError, measure_selected_decision_required_prefix,
)
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server import db
from cairn.server.project_review import CriterionAttestation, charge_fresh_claim, revoke_criterion, verify_criterion
from test_decision_automation import _apply
from test_decision_context_capacity import growth_detail
from test_execution_reconciliation import _operator_client
from test_project_review_acceptance_traces import _STEP, _conclusion, _enroll_at, _review, _review_rows, _utc
from test_project_review_admission import (
    _authority, _claim, _identity, _ledger, _project, _refused, _release, _step, client,
)
from test_project_review_capacity import _capacity_denial
from test_project_review_writes import _assert_exact_receipt_replay


def test_below_cutoff_admits_work_without_treating_delivery_as_progress(client):
    """Astra F4/F5/F12: normal work is admitted; success and graph churn do not earn credit."""
    project_id = _project(client)
    base = f"/projects/{project_id}"
    _enroll_at(project_id, datetime.now(timezone.utc) - timedelta(hours=1))
    for alias in ("decide", "reason"):
        body = {"worker": "inert-decider", "trigger": "manual"}
        issued = client.post(f"{base}/{alias}/claim", json=body)
        assert issued.status_code == 200, issued.text
        readback = client.post(f"{base}/{alias}/claim", json=body)
        assert readback.status_code == 200 and readback.content == issued.content, readback.text
        assert client.post(f"{base}/{alias}/release", json={"worker": "inert-decider"}).status_code == 200

    decision = _claim(client, project_id, "below-cap-plan")
    assert decision.status_code == 200, decision.text
    assert _release(client, project_id, decision, "below-cap-release").status_code == 200
    child = client.post(f"{base}/goals", json={
        "description": "Generated sub-goal: inspect one fixture row", "creator": "inert-decider", "parent_goal_id": "g001",
    })
    assert child.status_code == 201, child.text
    for result in ("supported", "not_observed"):
        step_id = _step(client, project_id, goal_id=child.json()["id"])
        claim = _claim(client, project_id, f"below-cap-{result}", step_id=step_id)
        assert claim.status_code == 200, claim.text
        conclusion = client.post(f"{base}/steps/{step_id}/conclude", headers=_identity(claim, f"result-{result}"),
                                 json=_conclusion(result))
        assert conclusion.status_code == 200, conclusion.text
        assert conclusion.json()["fact"]["test_result"] == result
    for route in ("steps", "intents"):
        for worker in ({}, {"worker": "inert-executor"}):
            created = client.post(f"{base}/{route}", json=_STEP | worker)
            assert created.status_code == 201, created.text
    with closing(_operator_client()) as operator:
        report = _review(operator, project_id)
    assert (report["state"], report["fresh_claims_since_coverage"], report["holds"]) == ("observed", 7, [])
    [root] = report["root_progress"]["items"]
    assert (root["root_incarnation"], root["status"], root["last_verified_progress_at"]) == ("g001", "active", None)
    assert 3600 <= root["observation_age_seconds"] < 14400


@pytest.mark.parametrize("milestone", ["current", "corrected", "old_evidence_delayed_approval"])
def test_independent_milestone_uses_evidence_time_without_rearming_claim_budget(client, milestone):
    """Astra F4/F12: genuine progress buys elapsed time, not additional claims or a successful goal."""
    project_id = _project(client)
    base = f"/projects/{project_id}"
    checkpoint = datetime.now(timezone.utc)
    coverage = checkpoint - timedelta(hours=5)
    evidence_at = checkpoint - (timedelta(hours=4, minutes=30) if milestone == "old_evidence_delayed_approval"
                                else timedelta(hours=2))
    approval_at = checkpoint - timedelta(minutes=15)
    _enroll_at(project_id, coverage)
    # Load the covered prefix from the fixture timeline. No replay of legacy claims,
    # no substitution of the live clock, and no runtime endpoint for offline attestation.
    before = _authority(project_id)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for minute in (5, 10):
            assert charge_fresh_claim(
                conn, project_id=project_id, recorded_at=_utc(coverage + timedelta(minutes=minute)),
                claim_kind="decide", receipt_disposition="fresh",
            ) == "charged"
        assert verify_criterion(
            conn, project_id=project_id, actor_id="operator:independent-fixture-reviewer", recorded_at=_utc(approval_at),
            attestation=CriterionAttestation(
                project_id, "g001", "fixture-checksum-matches", _utc(evidence_at), "signed_offline",
                sha256(b"Offline witness: the fixture checksum matches the predeclared manifest.").hexdigest(), "current",
            ),
        ) == "recorded"
        if milestone == "corrected":
            assert revoke_criterion(
                conn, project_id=project_id, actor_id="operator:independent-fixture-reviewer",
                recorded_at=_utc(checkpoint - timedelta(minutes=1)), verified_revision=3,
            ) == "recorded"
    assert _authority(project_id) == before

    with closing(_operator_client()) as operator:
        observed = _review(operator, project_id)
        assert (observed["state"], observed["fresh_claims_since_coverage"], observed["holds"]) == ("observed", 2, [])
        [root] = observed["root_progress"]["items"]
        assert root["observation_age_seconds"] > 14400 and root["status"] == "active"
        if milestone == "corrected":
            assert root["last_verified_progress_at"] is None and root["seconds_since_verified_progress"] is None
        else:
            assert root["last_verified_progress_at"] == _utc(evidence_at) != _utc(approval_at)
            age = datetime.fromisoformat(observed["observed_at"]) - datetime.fromisoformat(_utc(evidence_at))
            assert root["seconds_since_verified_progress"] == int(age.total_seconds())

        first = _claim(client, project_id, "past-original-four-hours")
        if milestone != "current":
            _refused(first)
            assert _authority(project_id) == before
            refused = _review(operator, project_id)
            [hold] = refused["holds"]
            anchor, kind = (coverage, "observation_age") if milestone == "corrected" else (evidence_at, "verified_progress")
            assert (hold["basis"]["trigger"], hold["basis"]["anchor_kind"], hold["basis"]["anchor_at"], hold["due_at"]) == (
                "elapsed_limit", kind, _utc(anchor), _utc(anchor + timedelta(hours=4)),
            )
            assert refused["fresh_claims_since_coverage"] == 2
            return

        assert first.status_code == 200, first.text
        assert _release(client, project_id, first, "post-evidence-release").status_code == 200
        for count in range(4, 12):
            admission = _claim(client, project_id, f"claim-{count}")
            assert admission.status_code == 200, admission.text
            assert _release(client, project_id, admission, f"release-{count}").status_code == 200
        assert (_ledger(project_id).state, _ledger(project_id).fresh_claims_since_coverage) == ("observed", 11)
        last = _claim(client, project_id, "progress-last-slot")
        assert last.status_code == 200, last.text
        report = _review(operator, project_id)
        assert (report["state"], report["fresh_claims_since_coverage"]) == ("held", 12)
        [hold] = report["holds"]
        assert hold["basis"] == {
            "policy": "project-review:v1", "trigger": "claim_limit", "charged_count": 12, "due_at": hold["detected_at"],
            "coverage_started_utc": _utc(coverage), "coverage_start_event_seq": report["coverage_start_event_seq"],
        }
        [root] = report["root_progress"]["items"]
        assert root["last_verified_progress_at"] == _utc(evidence_at) and root["status"] == "active"
        assert root["seconds_since_verified_progress"] < 14400
        at_hold, review_at_hold = _authority(project_id), _review_rows(project_id)
        _refused(_claim(client, project_id, "after-progress-budget"))
        _assert_exact_receipt_replay(last, _claim(client, project_id, "progress-last-slot"))
        _refused(_apply(client, project_id, last, {"steps": [
            {"client_key": "extra-review", "description": "Read another fixture row", "from": ["origin"]},
        ]}))
        path = f"{base}/decisions/{last.headers['X-Rabbit-Execution-Id']}/heartbeat"
        _refused(client.post(path, headers=_identity(last, "fresh-renewal"), json={"worker": "inert-decider"}))
        assert _authority(project_id) == at_hold
        assert _review_rows(project_id) == review_at_hold


def _load_growth_boundary(detail, count):
    project = detail.project
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, created_at, knowledge_revision, planning_revision, event_seq) "
            "VALUES (?, ?, ?, 10000, 1, 99999)", (project.id, project.title, project.created_at),
        )
        conn.executemany(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at, completed_at, completion_description, "
            "completed_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ((g.id, project.id, g.description, g.status, g.priority, g.created_at, g.completed_at, g.completion_description,
              g.completed_by) for g in detail.goals[:count]),
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, created_at) VALUES (?, ?, ?, ?)",
            ((fact.id, project.id, fact.description, fact.created_at) for fact in detail.facts),
        )
        one_open = detail.steps[:1] + detail.steps[500:]
        conn.executemany(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, priority, creator, created_at, concluded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ((step.id, project.id, step.to, step.description, step.goal_id, step.priority, step.creator, step.created_at,
              step.concluded_at) for step in one_open),
        )
        conn.executemany(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, ?, ?)",
            ((step.id, project.id, fact_id) for step in one_open for fact_id in step.from_),
        )
    _enroll_at(project.id, datetime.now(timezone.utc) - timedelta(hours=1))
    return project.id


@pytest.mark.parametrize("goals", [89, 90], ids=["89-fit", "90-refuse"])
def test_89_90_goal_boundary_uses_typed_capacity_not_silent_denial(client, growth_detail, goals):
    """Astra F11/F12: the same frozen growth corpus fits or refuses at the known required-input boundary."""
    project_id = _load_growth_boundary(growth_detail, goals)
    claim = _claim(client, project_id, "boundary-claim")
    assert claim.status_code == 200, claim.text  # The server freeze limit is a different guard.
    identity = DecisionIdentity.from_headers(claim.headers)
    base = f"/projects/{project_id}/decisions/{identity.execution_id}"
    snapshot = client.get(f"{base}/snapshot", headers=identity.request_headers())
    assert snapshot.status_code == 200, snapshot.text
    args = {"project_id": project_id, "project_created_at": growth_detail.project.created_at,
            "policy": SELECTED_DECISION_CONTEXT_POLICY}
    before = _authority(project_id)
    if goals == 89:
        pin = derive_decision_context_pin(snapshot.content, identity, **args)
        assert measure_selected_decision_required_prefix(pin.frozen).utf8_bytes == 32_754
        context = json.loads(pin.model_package().context)
        assert context["policy"] == FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
        expected_ids = {goal.id for goal in growth_detail.goals[:89]}
        assert {row["id"] for row in context["top_level_goals"]} == expected_ids
        assert len(context["progress"]["goals"]) == 89
        assert [row["id"] for row in context["open_steps"]] == [growth_detail.steps[0].id]
        assert _authority(project_id) == before
        assert (_ledger(project_id).state, _ledger(project_id).fresh_claims_since_coverage) == ("observed", 1)
        assert not _review_rows(project_id)["project_review_holds"]
        return

    with pytest.raises(DecisionContextBudgetError) as caught:
        derive_decision_context_pin(snapshot.content, identity, **args)
    measured = caught.value.measurement.model_dump(mode="json")
    assert measured["policy"] == FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
    assert (measured["component"], measured["item_count"], measured["unit"], measured["observed_value"], measured["limit"],
            measured["is_lower_bound"]) == ("global_progress_overview", 90, "utf8_bytes", 32_916, 32_768, False)
    reported = {"snapshot_sha256": identity.snapshot_sha256, "measurement": measured}
    basis = _capacity_denial(client.post(f"{base}/capacity-report", headers=identity.request_headers(), json=reported))
    assert (basis["source"], basis["execution_id"], basis["input_snapshot_sha256"], basis["snapshot_sha256"]) == (
        "dispatcher", identity.execution_id, identity.snapshot_sha256, identity.snapshot_sha256,
    )
    assert {key: basis[key] for key in measured} == measured
    assert _authority(project_id) == before
    review_at_hold = _review_rows(project_id)
    with closing(_operator_client()) as operator:
        report = _review(operator, project_id)
    assert (report["state"], report["fresh_claims_since_coverage"]) == ("held", 1)
    [hold] = report["holds"]
    assert hold["reason"] == "context_capacity_exhausted" and hold["basis"]["capacity"] == basis
    assert _capacity_denial(client.post(f"{base}/capacity-report", headers=identity.request_headers(), json=reported)) == basis
    _refused(_claim(client, project_id, "fresh-after-capacity"))
    _assert_exact_receipt_replay(claim, _claim(client, project_id, "boundary-claim"))
    assert _authority(project_id) == before
    assert _review_rows(project_id) == review_at_hold
