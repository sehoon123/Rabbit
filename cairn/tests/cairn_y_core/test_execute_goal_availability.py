from __future__ import annotations

import hashlib
import json

import pytest

from cairn.context_capacity import FINDING_SUMMARY_DECISION_CONTEXT_POLICY, SELECTED_DECISION_CONTEXT_POLICY
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.protocol.client import DecisionIdentity, validate_scheduling_project_response
from cairn.server import db, project_review_admission
from test_decision_automation import _apply, _snapshot
from test_project_review_admission import (
    _DUE,
    _authority,
    _claim,
    _enrolled,
    _identity,
    _ledger,
    _project,
    _refused,
    _release,
    _step,
    _stop,
    client,
    clock,
)


_COMPLETION = {"description": "The existing fixture meets this Goal", "from": ["origin"]}


def _add_goal(client, project_id, *, parent_goal_id=None):
    response = client.post(f"/projects/{project_id}/goals", json={
        "description": "An independent remaining criterion", "creator": "operator",
        "parent_goal_id": parent_goal_id,
    })
    assert response.status_code == 201, response.text
    return response.json()["id"]


def _complete_root(client, project_id):
    response = client.post(f"/projects/{project_id}/goals/g001/complete", json={
        **_COMPLETION, "worker": "inert-decider",
    })
    assert response.status_code == 200, response.text


def _quarantine(client, project_id, step_id):
    claim = _claim(client, project_id, "interrupted-claim", step_id=step_id)
    assert claim.status_code == 200, claim.text
    released = _release(client, project_id, claim, "interrupted-release", step_id=step_id)
    assert released.status_code == 200, released.text
    return claim.headers["X-Rabbit-Execution-Id"]


def _read_lifecycle(client, project_id):
    response = client.get(f"/projects/{project_id}/lifecycle")
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.parametrize("epoch", [None, 0], ids=["legacy-request", "epoch-bound-request"])
def test_completed_goal_denies_fresh_execute_and_preserves_real_step_states(client, epoch):
    project_id = _project(client)
    _add_goal(client, project_id, parent_goal_id="g001")
    queued, working, quarantined, concluded, abandoned = (
        _step(client, project_id, goal_id="g001", description=state)
        for state in ("queued", "working", "quarantined", "concluded", "abandoned")
    )
    quarantine_id = _quarantine(client, project_id, quarantined)
    concluded_claim = _claim(client, project_id, "concluded-claim", step_id=concluded)
    assert concluded_claim.status_code == 200, concluded_claim.text
    result = client.post(
        f"/projects/{project_id}/steps/{concluded}/conclude",
        json={"worker": "inert-executor", "description": "Known fixture result"},
        headers=_identity(concluded_claim, "concluded-result"),
    )
    assert result.status_code == 200, result.text
    abandoned_patch = client.patch(f"/projects/{project_id}/steps/{abandoned}", json={"abandoned": True})
    assert abandoned_patch.status_code == 200, abandoned_patch.text
    claim = _claim(client, project_id, "current", step_id=working, epoch=epoch)
    assert claim.status_code == 200, claim.text
    _complete_root(client, project_id)

    before = _authority(project_id)
    base = f"/projects/{project_id}"
    detail = client.get(base)
    assert detail.status_code == 200 and detail.json()["project"]["status"] == "active", detail.text
    body = detail.json()
    assert body["step_goal_blockers"] == {queued: "retired_by_goal"}
    assert body["reconciliation_required_step_ids"] == [quarantined]
    steps = {step["id"]: step for step in body["steps"]}
    assert set(steps) == {queued, working, quarantined, concluded, abandoned}
    assert all(step["from"] == ["origin"] for step in steps.values())
    assert steps[queued]["worker"] is None and steps[queued]["abandoned"] is False
    assert steps[working] == claim.json()
    assert steps[quarantined]["worker"] is None and steps[quarantined]["abandoned"] is False
    assert steps[concluded]["to"] is not None and steps[concluded]["concluded_at"] is not None
    assert steps[abandoned]["abandoned"] is True

    scheduling = validate_scheduling_project_response(body, detail.headers, project_id=project_id)
    assert scheduling.unclaimed_step_count == 0
    assert scheduling.step_generations.keys() == {quarantined}
    lifecycle = _read_lifecycle(client, project_id)
    assert lifecycle["progress_state"] == "running" and lifecycle["autonomous_work_available"] is True
    executions = {execution["execution_id"]: execution for execution in lifecycle["executions"]}
    assert executions[claim.headers["X-Rabbit-Execution-Id"]]["status"] == "claimed"
    assert executions[quarantine_id]["step_reconciliation_required"] is True

    denied = _claim(client, project_id, "fresh-queued", step_id=queued, epoch=epoch)
    assert denied.status_code == 409
    assert denied.json()["detail"]["code"] == "STEP_GOAL_COMPLETED"
    assert denied.json()["detail"]["retryable"] is False
    assert "X-Rabbit-Execution-Id" not in denied.headers
    occupied = _claim(client, project_id, "fresh-working", step_id=working, epoch=epoch)
    assert occupied.status_code == 409 and occupied.json()["detail"] == "Step already has an active execution"
    quarantined_claim = _claim(client, project_id, "fresh-quarantined", step_id=quarantined, epoch=epoch)
    assert quarantined_claim.status_code == 409 and "requires reconciliation" in quarantined_claim.json()["detail"]

    for receipt_only in (False, True):
        replay = _claim(client, project_id, "current", step_id=working, epoch=epoch, receipt_only=receipt_only)
        assert replay.status_code == 200 and replay.content == claim.content, replay.text
        assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert replay.headers["X-Rabbit-Event-Seq"] == claim.headers["X-Rabbit-Event-Seq"]
    assert _authority(project_id) == before


def _frontier_pin(project_id, claim, snapshot, *, policy=SELECTED_DECISION_CONTEXT_POLICY):
    return derive_decision_context_pin(
        snapshot.content, DecisionIdentity.from_headers(claim.headers), project_id=project_id,
        project_created_at=claim.json()["created_at"], policy=policy,
    )


def test_execute_goal_admission_distinguishes_dangling_unassigned_and_active_descendant(client):
    project_id = _project(client)
    child_id = _add_goal(client, project_id, parent_goal_id="g001")
    dangling, unassigned, child_step = (
        _step(client, project_id, goal_id=goal_id, description=description)
        for goal_id, description in ((None, "dangling"), (None, "unassigned"), (child_id, "child"))
    )
    other_project = _project(client, key="other-project")
    _add_goal(client, other_project)
    foreign_goal_id = _add_goal(client, other_project)
    _complete_root(client, project_id)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET goal_id = ? WHERE project_id = ? AND id = ?",
            (foreign_goal_id, project_id, dangling),
        )

    before = _authority(project_id)
    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.json()["step_goal_blockers"] == {dangling: "invalid_step_goal_reference"}
    scheduling = validate_scheduling_project_response(detail.json(), detail.headers, project_id=project_id)
    assert scheduling.authoritative_ordinary_step_generations == {unassigned: 0, child_step: 0}
    summary = next(row for row in client.get("/projects").json() if row["id"] == project_id)
    assert summary["unclaimed_step_count"] == 2 and summary["step_count"] == 3
    refused = _claim(client, project_id, "dangling", step_id=dangling)
    assert refused.status_code == 409 and refused.json()["detail"]["code"] == "INVALID_STEP_GOAL_REFERENCE"
    assert refused.json()["detail"]["retryable"] is False
    assert _authority(project_id) == before

    decision = _claim(client, project_id, "valid-frontier-with-dangling-history")
    assert decision.status_code == 200, decision.text
    snapshot = _snapshot(client, project_id, decision)
    pin = _frontier_pin(project_id, decision, snapshot)
    assert {s.id for s in pin.frozen.open_steps} == {unassigned, child_step}
    work = _apply(client, project_id, decision, {"no_op": {"kind": "work_remains"}}, "ordinary-work-remains")
    assert work.status_code == 200, work.text

    for step_id, goal_id in ((unassigned, None), (child_step, child_id)):
        issued = _claim(client, project_id, f"eligible-{step_id}", step_id=step_id)
        assert issued.status_code == 200 and issued.json()["goal_id"] == goal_id, issued.text


@pytest.mark.parametrize("remaining_work", ["none", "unassigned", "active-goal"])
def test_completed_goal_availability_does_not_rewrite_frozen_frontier_or_apply_receipt(client, remaining_work):
    project_id = _project(client)
    child_id = _add_goal(client, project_id, parent_goal_id="g001")
    queued = _step(client, project_id, goal_id="g001")
    remaining = [] if remaining_work == "none" else [
        _step(client, project_id, goal_id=child_id if remaining_work == "active-goal" else None),
    ]
    claim = _claim(client, project_id, "completion-claim")
    assert claim.status_code == 200, claim.text
    snapshot_before = _snapshot(client, project_id, claim)
    assert snapshot_before.status_code == 200, snapshot_before.text
    assert hashlib.sha256(snapshot_before.content).hexdigest() == claim.headers["X-Rabbit-Snapshot-SHA256"]
    completion = {"completion": _COMPLETION | {"goal_id": "g001"}}
    applied = _apply(client, project_id, claim, completion, "complete-and-retain")
    assert applied.status_code == 200 and applied.json()["project"]["status"] == "active", applied.text

    before = _authority(project_id)
    detail = client.get(f"/projects/{project_id}")
    assert detail.status_code == 200, detail.text
    assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == ("none" if remaining else "event")
    assert detail.json()["step_goal_blockers"] == {queued: "retired_by_goal"}
    scheduling = validate_scheduling_project_response(detail.json(), detail.headers, project_id=project_id)
    assert scheduling.authoritative_ordinary_step_generations == dict.fromkeys(remaining, 0)
    summary = next(row for row in client.get("/projects").json() if row["id"] == project_id)
    assert summary["decision_event_pending"] is (not remaining)
    lifecycle = _read_lifecycle(client, project_id)
    assert lifecycle["progress_state"] == "ready" and lifecycle["autonomous_work_available"] is True
    assert lifecycle["availability_blockers"] == ["retired_by_goal"]
    assert _snapshot(client, project_id, claim).content == snapshot_before.content
    assert [step.id for step in _frontier_pin(project_id, claim, snapshot_before).frozen.open_steps] == [queued, *remaining]
    replay = _apply(client, project_id, claim, completion, "complete-and-retain")
    assert replay.status_code == 200 and replay.content == applied.content, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _authority(project_id) == before  # Includes Steps, sources, events and persisted receipts.

    denied = _claim(client, project_id, "retired-after-apply", step_id=queued)
    assert denied.status_code == 409 and denied.json()["detail"]["code"] == "STEP_GOAL_COMPLETED"
    frontier = _claim(client, project_id, "frozen-frontier")
    assert frontier.status_code == 200, frontier.text
    snapshot = _snapshot(client, project_id, frontier)
    frozen = snapshot.json()
    assert [step["id"] for step in frozen["steps"]] == [queued, *remaining]
    assert "step_goal_blockers" not in frozen and "availability_blockers" not in frozen
    historical = _frontier_pin(project_id, frontier, snapshot, policy=FINDING_SUMMARY_DECISION_CONTEXT_POLICY)
    assert [step.id for step in historical.frozen.open_steps] == [queued, *remaining]
    current = _frontier_pin(project_id, frontier, snapshot)
    assert [row["id"] for row in json.loads(current.model_package().context)["open_steps"]] == remaining

    work_remains = _apply(client, project_id, frontier, {"no_op": {"kind": "work_remains"}}, "frozen-work-remains")
    if not remaining:
        assert work_remains.status_code == 409 and work_remains.json()["detail"]["code"] == "INVALID_PLAN_DELTA"
        follow_up = _apply(client, project_id, frontier, {
            "steps": [{"client_key": "child", "goal_id": child_id, "from": ["origin"], "description": "Read child fixture"}],
        }, "create-child-step")
        assert follow_up.status_code == 200, follow_up.text
        remaining = [follow_up.json()["created_steps"]["child"]]
    else:
        assert work_remains.status_code == 200, work_remains.text
    issued = _claim(client, project_id, "continue-work", step_id=remaining[0])
    assert issued.status_code == 200, issued.text


def test_project_availability_reports_review_and_quarantine_without_retiring_uncertain_work(client, clock):
    project_id = _enrolled(client)
    _add_goal(client, project_id)
    queued = _step(client, project_id, goal_id="g001", description="Queued")
    quarantined = _step(client, project_id, goal_id="g001", description="Uncertain")
    ordinary = _step(client, project_id, description="Unassigned")
    quarantine_id = _quarantine(client, project_id, quarantined)
    _complete_root(client, project_id)
    assert _read_lifecycle(client, project_id)["autonomous_work_available"] is True

    clock.now = _DUE
    for durable in (False, True):
        assert _ledger(project_id).state == ("held" if durable else "observed")
        before, ledger = _authority(project_id), _ledger(project_id)
        detail = client.get(f"/projects/{project_id}")
        assert detail.status_code == 200, detail.text
        body = detail.json()
        assert body["step_goal_blockers"] == {queued: "retired_by_goal"}
        assert body["reconciliation_required_step_ids"] == [quarantined]
        assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == "initial"
        lifecycle = _read_lifecycle(client, project_id)
        assert lifecycle["progress_state"] == "attention_required" and lifecycle["autonomous_work_available"] is False
        assert lifecycle["can_resume"] is False
        assert lifecycle["availability_blockers"] == body["availability_blockers"] == [
            "project_review_required", "reconciliation_required", "retired_by_goal", "no_admissible_frontier",
        ]
        quarantined_execution = next(e for e in lifecycle["executions"] if e["execution_id"] == quarantine_id)
        assert quarantined_execution["step_id"] == quarantined and quarantined_execution["status"] == "cancelled"
        assert quarantined_execution["step_reconciliation_required"] is True
        assert _authority(project_id) == before and _ledger(project_id) == ledger
        if not durable:
            assert project_review_admission.sweep_project_review().recorded == 1
    _refused(_claim(client, project_id, "held-unassigned", step_id=ordinary))
    assert _authority(project_id) == before and _ledger(project_id) == ledger


def test_project_lifecycle_review_refuses_resume_without_fabricating_cleanup_blockers(client, clock):
    project_id = _enrolled(client)
    stopped = _stop(client, project_id)
    assert stopped.status_code == 200, stopped.text
    assert _read_lifecycle(client, project_id)["can_resume"] is True
    clock.now = _DUE
    assert project_review_admission.sweep_project_review().recorded == 1

    before, ledger = _authority(project_id), _ledger(project_id)
    lifecycle = _read_lifecycle(client, project_id)
    assert lifecycle["progress_state"] == "attention_required"
    assert lifecycle["can_resume"] is False and lifecycle["autonomous_work_available"] is False
    assert lifecycle["availability_blockers"] == ["project_review_required"]
    assert lifecycle["resume_blockers"] == lifecycle["executions"] == []
    assert _authority(project_id) == before and _ledger(project_id) == ledger
