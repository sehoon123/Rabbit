from __future__ import annotations

from contextlib import closing, nullcontext
from dataclasses import dataclass, field

import pytest
from fastapi.testclient import TestClient

from cairn.server import automation, db, project_review_admission, services
from cairn.server.project_review import ReconciliationBasis, record_review_hold
from cairn.server.routers import goals, projects, steps
from conftest import confirm_test_execution_cleanup
from test_decision_automation import _apply, _basis
from test_execution_reconciliation import _operator_client, _policy_status, _status
from test_execution_traces import _put as _put_trace, _trace_bytes
from test_project_review_admission import (
    _DUE,
    _authority,
    _claim,
    _enrolled,
    _hold_basis,
    _identity,
    _ledger,
    _project,
    _refused,
    _step,
    _stop,
    client,
    clock,
)


_RECEIPTED_WRITES = (
    "decisions/apply", "decisions/heartbeat", "steps/facts", "steps/finish",
    "steps/conclude", "intents/conclude", "steps/heartbeat", "intents/heartbeat",
)
_REFUSALS = ("held", "clock_unavailable", "storage_unavailable")
_PUBLISH = {"description": "Inert inference", "kind": "inference", "source_fact_ids": ["origin"]}
_COMPLETE = {"description": "Fixture completed", "from": ["origin"]}


@dataclass(frozen=True)
class _Write:
    method: str
    path: str
    body: dict
    headers: dict[str, str] = field(default_factory=dict)

    def send(self, client, key="write"):
        return client.request(self.method, self.path, json=self.body, headers=self.headers | {"Idempotency-Key": key})


def _claimed_write(client, project_id, route, *, completion=False):
    resource, command = route.split("/")
    if resource == "decisions":
        claim = _claim(client, project_id, "decide-claim")
        assert claim.status_code == 200, claim.text
        target = claim.headers["X-Rabbit-Execution-Id"]
        if command == "apply":
            body = {"basis": _basis(claim)}
            if completion:
                body["completion"] = _COMPLETE | {"goal_id": "g001"}
            else:
                body["steps"] = [{"client_key": "inert", "description": "Inspect local fixture", "from": ["origin"]}]
        else:
            body = {"worker": "inert-decider"}
    else:
        target = _step(client, project_id)
        claim = _claim(client, project_id, "execute-claim", step_id=target)
        assert claim.status_code == 200, claim.text
        if command == "facts":
            body = _PUBLISH
        elif command == "finish":
            publication = client.post(f"/projects/{project_id}/steps/{target}/facts", headers=_identity(claim, "outcome"), json=_PUBLISH)
            assert publication.status_code == 200, publication.text
            body = {"outcome_fact_id": publication.json()["id"]}
        else:
            body = {"worker": "inert-executor"}
            if command == "conclude":
                body["description"] = "Inert result"
    return _Write("POST", f"/projects/{project_id}/{resource}/{target}/{command}", body, _identity(claim, "write"))


def _watchdog_hold(clock):
    clock.now = _DUE
    assert project_review_admission.sweep_project_review().recorded == 1


def _prepare_refusal(clock, reason):
    if reason == "held":
        _watchdog_hold(clock)
    elif reason == "clock_unavailable":
        clock.now = None
    else:
        assert reason == "storage_unavailable"
        clock.now = _DUE
        with db.get_conn() as conn:
            conn.execute("CREATE TRIGGER fail_hold BEFORE INSERT ON project_review_holds BEGIN SELECT RAISE(IGNORE); END")


@pytest.mark.parametrize("route", _RECEIPTED_WRITES)
@pytest.mark.parametrize("reason", _REFUSALS)
def test_review_refuses_fresh_writes_from_pre_hold_claims(client, clock, route, reason):
    project_id = _enrolled(client)
    write = _claimed_write(client, project_id, route)
    _prepare_refusal(clock, reason)
    before, ledger = _authority(project_id), _ledger(project_id)
    assert ledger.fresh_claims_since_coverage == 1
    _refused(write.send(client), reason)
    assert _authority(project_id) == before
    assert _ledger(project_id) == ledger


@pytest.mark.parametrize("route", _RECEIPTED_WRITES)
def test_review_preserves_exact_write_receipts_without_granting_renewal(client, clock, route):
    project_id = _enrolled(client)
    write = _claimed_write(client, project_id, route)
    accepted = write.send(client)
    assert accepted.status_code == 200, accepted.text
    assert accepted.headers["X-Rabbit-Receipt-Replayed"] == "false"
    assert _ledger(project_id).fresh_claims_since_coverage == 1
    _watchdog_hold(clock)
    before, ledger = _authority(project_id), _ledger(project_id)

    replay = write.send(client)
    assert replay.status_code == 200 and replay.content == accepted.content, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    for header, value in accepted.headers.items():
        if header.startswith("x-rabbit-") and header != "x-rabbit-receipt-replayed":
            assert replay.headers[header] == value
    if route.endswith("/heartbeat"):
        _refused(write.send(client, "new-renewal"))
    assert _authority(project_id) == before
    assert _ledger(project_id) == ledger


@pytest.mark.parametrize("method,route,body", [
    pytest.param("POST", "complete", _COMPLETE | {"worker": "inert-decider"}, id="complete-project"),
    pytest.param("POST", "goals/g001/complete", _COMPLETE | {"worker": "inert-decider"}, id="complete-goal"),
    pytest.param("POST", "goals", {"description": "New criterion", "creator": "operator"}, id="create-goal"),
    pytest.param("POST", "goals", {"description": "New child", "creator": "operator", "parent_goal_id": "g001"}, id="create-sub-goal"),
    pytest.param("POST", "findings", {"title": "Fixture finding", "description": "Uncommitted publication", "fact_id": "origin"}, id="finding"),
    pytest.param("PATCH", "goals/g001", {"priority": 7}, id="goal-priority"),
    pytest.param("PATCH", "goals/g001", {"description": "New criterion"}, id="goal-description"),
    pytest.param("PATCH", "steps/{step_id}", {"priority": 7}, id="step-priority"),
    pytest.param("PATCH", "steps/{step_id}", {"goal_id": "g001"}, id="step-goal"),
    pytest.param("POST", "decide/heartbeat", {"worker": "inert-decider"}, id="decide-compat-renew"),
    pytest.param("POST", "reason/heartbeat", {"worker": "inert-decider"}, id="reason-compat-renew"),
])
@pytest.mark.parametrize("actor", ["host", "session"])
@pytest.mark.parametrize("reason", _REFUSALS)
def test_review_refuses_legacy_fresh_authority_for_host_and_session(client, clock, method, route, body, actor, reason):
    project_id = _enrolled(client)
    path = f"/projects/{project_id}/{route}"
    if "{step_id}" in route:
        path = path.format(step_id=_step(client, project_id))
    if route.endswith("/heartbeat"):
        claim = client.post(path.removesuffix("/heartbeat") + "/claim", json=body | {"trigger": "manual"})
        assert claim.status_code == 200, claim.text
    _prepare_refusal(clock, reason)
    before, ledger = _authority(project_id), _ledger(project_id)
    with (closing(_operator_client()) if actor == "session" else nullcontext(client)) as authenticated:
        _refused(_Write(method, path, body).send(authenticated), reason)
    assert _authority(project_id) == before
    assert _ledger(project_id) == ledger


@pytest.mark.parametrize("route,module,seam", [
    ("decisions/apply", automation, "record_receipt"),
    ("complete", projects, "record_planning_change"),
    ("goals/g001/complete", goals, "record_planning_change"),
])
def test_review_rechecks_original_root_after_staging_completion(client, clock, monkeypatch, route, module, seam):
    project_id = _enrolled(client)
    if route == "decisions/apply":
        write = _claimed_write(client, project_id, route, completion=True)
    else:
        claim = _claim(client, project_id, "before-completion")
        assert claim.status_code == 200, claim.text
        write = _Write("POST", f"/projects/{project_id}/{route}", _COMPLETE | {"worker": "inert-decider"})
    original = getattr(module, seam)

    def completion_crosses_cutoff(conn, *args, **kwargs):
        result = original(conn, *args, **kwargs)
        assert conn.execute("SELECT status FROM goals WHERE project_id = ? AND id = 'g001'", (project_id,)).fetchone()[0] == "completed"
        clock.now = _DUE
        return result

    monkeypatch.setattr(module, seam, completion_crosses_cutoff)
    before, ledger = _authority(project_id), _ledger(project_id)
    _refused(write.send(client))  # No watchdog: the transaction must roll back the completion before recording the hold.
    assert _authority(project_id) == before
    detected_at, event_seq, basis = _hold_basis(project_id)
    assert (detected_at, event_seq, basis["root_incarnation"]) == (_DUE, ledger.event_seq, "g001")
    assert _ledger(project_id).fresh_claims_since_coverage == ledger.fresh_claims_since_coverage


def test_review_rolls_back_staged_heartbeat_and_receipt_when_cutoff_crosses(client, clock, monkeypatch):
    project_id = _enrolled(client)
    write = _claimed_write(client, project_id, "steps/heartbeat")
    original = steps.record_receipt

    def heartbeat_crosses_cutoff(*args, **kwargs):
        result = original(*args, **kwargs)
        clock.now = _DUE
        return result

    monkeypatch.setattr(steps, "record_receipt", heartbeat_crosses_cutoff)
    before = _authority(project_id)
    _refused(write.send(client))
    assert _ledger(project_id).state == "held"
    assert _authority(project_id) == before


def test_held_project_allows_only_negative_step_patch_and_unused_sub_goal_removal(client, clock):
    project_id = _enrolled(client)
    step_id = _step(client, project_id)
    path = f"/projects/{project_id}"
    child = client.post(f"{path}/goals", json={"description": "Unused", "parent_goal_id": "g001", "creator": "operator"})
    assert child.status_code == 201, child.text
    _watchdog_hold(clock)
    step_path = f"{path}/steps/{step_id}"
    before = _authority(project_id)
    with closing(_operator_client()) as operator:
        assert operator.patch(f"{path}/goals/g001", json={"priority": 0}).status_code == 200
        assert operator.patch(step_path, json={"priority": 0}).status_code == 200
        _refused(operator.patch(step_path, json={"priority": 4, "abandoned": True}))
        assert _authority(project_id) == before
        abandoned = operator.patch(step_path, json={"abandoned": True})
        assert abandoned.status_code == 200 and abandoned.json()["abandoned"] is True, abandoned.text
        deleted = operator.delete(f"{path}/goals/{child.json()['id']}")
        assert deleted.status_code == 204, deleted.text
    assert _ledger(project_id).state == "held"


@pytest.mark.parametrize("reason", _REFUSALS)
@pytest.mark.parametrize("auto_retry", [False, True], ids=["manual", "operator_retry_on_resume"])
def test_review_refuses_fresh_resume_before_build_resume_plan(client, clock, monkeypatch, reason, auto_retry):
    project_id = _enrolled(client)
    if auto_retry:
        claim = _claim(client, project_id, "before-stop", step_id=_step(client, project_id))
        assert claim.status_code == 200, claim.text
    with closing(_operator_client()) as operator:
        stop = _policy_status if auto_retry else _status
        stopped = stop(operator, project_id, "stopped", "stop", 0)
        assert stopped.status_code == 200, stopped.text
        if auto_retry:
            confirm_test_execution_cleanup(client, project_id, claim)
        lifecycle = client.get(f"/projects/{project_id}/lifecycle").json()
        assert lifecycle["can_resume"] is True
        assert lifecycle["auto_retry_candidate_count"] == int(auto_retry)
        _prepare_refusal(clock, reason)
        before, ledger = _authority(project_id), _ledger(project_id)
        assert ledger.state == ("held" if reason == "held" else "observed")

        def unexpected_resume_plan(*args, **kwargs):
            pytest.fail("review must refuse before building the resume plan")

        monkeypatch.setattr(projects, "_build_resume_plan", unexpected_resume_plan)
        _refused(_status(operator, project_id, "active", "fresh-resume", 1), reason)
        assert _authority(project_id) == before
        assert _ledger(project_id) == ledger


def test_held_project_reopen_preserves_completed_goals_and_graph(client, clock):
    project_id = _enrolled(client)
    step_id = _step(client, project_id, goal_id="g001")
    claim = _claim(client, project_id, "before-completion", step_id=step_id)
    assert claim.status_code == 200, claim.text
    completed = client.post(f"/projects/{project_id}/complete", json=_COMPLETE | {"worker": "inert-decider"})
    assert completed.status_code == 200 and completed.json()["status"] == "completed", completed.text
    confirm_test_execution_cleanup(client, project_id, claim)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        count = conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id = ? AND reconciliation_required = 1", (project_id,),
        ).fetchone()[0]
        assert count == 1
        assert record_review_hold(
            conn, project_id=project_id, reason="reconciliation_required", detected_at=clock.now,
            basis=ReconciliationBasis(observed_quarantined_steps=count, sample_complete=True),
        ) == "recorded"

    before, ledger = _authority(project_id), _ledger(project_id)
    assert ledger.state == "held" and before["goal_sources"]
    with closing(_operator_client()) as operator:
        _refused(operator.post(f"/projects/{project_id}/reopen", json={
            "description": "External feedback would reactivate the completed Goal", "creator": "operator",
        }))
    assert _authority(project_id) == before
    assert _ledger(project_id) == ledger


def _assert_exact_receipt_replay(accepted, replay):
    assert replay.status_code == accepted.status_code and replay.content == accepted.content, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    for name, value in accepted.headers.items():
        if name.startswith("x-rabbit-") and name != "x-rabbit-receipt-replayed":
            assert replay.headers[name] == value


def test_held_project_status_replay_preserves_receipt_and_authority_checks(client, clock):
    project_id = _enrolled(client)
    claim = _claim(client, project_id, "before-stop", step_id=_step(client, project_id))
    assert claim.status_code == 200, claim.text
    with closing(_operator_client()) as operator:
        stopped = _policy_status(operator, project_id, "stopped", "stop", 0)
        assert stopped.status_code == 200, stopped.text
        confirm_test_execution_cleanup(client, project_id, claim)
        resumed = _status(operator, project_id, "active", "resume", 1)
        assert resumed.status_code == 200 and resumed.json()["project_epoch"] == 2, resumed.text
        restopped = _status(operator, project_id, "stopped", "restop", 2)
        assert restopped.status_code == 200 and restopped.json()["project_epoch"] == 3, restopped.text
        _watchdog_hold(clock)
        before, ledger = _authority(project_id), _ledger(project_id)

        _assert_exact_receipt_replay(stopped, _policy_status(operator, project_id, "stopped", "stop", 0))
        _assert_exact_receipt_replay(resumed, _status(operator, project_id, "active", "resume", 1))
        conflict = _status(operator, project_id, "active", "resume", 3)
        assert conflict.status_code == 409 and conflict.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
        assert _authority(project_id) == before

        with db.get_conn() as conn:
            conn.execute("UPDATE events SET payload_json = '{}' WHERE project_id = ? AND type = 'project.resumed'", (project_id,))
        damaged = _authority(project_id)
        replay = _status(operator, project_id, "active", "resume", 1)
        assert replay.status_code == 409 and replay.json()["detail"] == "Project status receipt is invalid"
        assert _authority(project_id) == damaged
        assert _ledger(project_id) == ledger


def test_ungoverned_resume_preserves_zero_knowledge_decision_trigger_gap(client):
    project_id = _project(client)
    claim = _claim(client, project_id, "initial-decision")
    assert claim.status_code == 200, claim.text
    limited = _apply(client, project_id, claim, {"no_op": {
        "kind": "terminal_limitation", "code": "operator_input_required", "description": "Inert limitation",
    }})
    assert limited.status_code == 200, limited.text
    confirm_test_execution_cleanup(client, project_id, claim)
    stopped = _stop(client, project_id)
    assert stopped.status_code == 200, stopped.text
    before = _authority(project_id)

    resumed = _status(client, project_id, "active", "resume-at-zero", 1)
    assert resumed.status_code == 200, resumed.text
    detail = client.get(f"/projects/{project_id}")
    assert detail.headers["X-Rabbit-Scheduling-Decision-Trigger"] == "none"
    after = _authority(project_id)
    assert after["steps"] == before["steps"] == []
    assert after["facts"] == before["facts"]
    with db.get_conn() as conn:
        revisions = conn.execute(
            "SELECT knowledge_revision, acknowledged_knowledge_revision FROM projects WHERE id = ?", (project_id,),
        ).fetchone()
        assert tuple(revisions) == (0, 0)
        events = conn.execute(
            "SELECT type FROM events WHERE project_id = ? AND event_seq > ? ORDER BY event_seq",
            (project_id, int(stopped.headers["X-Rabbit-Event-Seq"])),
        ).fetchall()
        assert [event[0] for event in events] == ["project.resumed"]


def test_held_project_stop_keeps_cancellation_cleanup_and_terminal_trace_lanes(client, clock):
    project_id = _enrolled(client)
    step_id = _step(client, project_id)
    claim = _claim(client, project_id, "execute-before-stop", step_id=step_id)
    assert claim.status_code == 200, claim.text
    execution_id = claim.headers["X-Rabbit-Execution-Id"]
    execution_path = f"/projects/{project_id}/executions/{execution_id}"
    before = _authority(project_id)
    _watchdog_hold(clock)
    assert _authority(project_id) == before  # The hold does not perform or prove Stop.
    hold = _hold_basis(project_id)

    with closing(TestClient(client.app)) as unauthenticated:
        assert _stop(unauthenticated, project_id).status_code == 401
    assert _authority(project_id) == before
    with closing(_operator_client()) as operator:
        stopped = _stop(operator, project_id)
        assert stopped.status_code == 200 and stopped.json()["status"] == "stopped", stopped.text
        assert stopped.json()["project_epoch"] == 1
        after_stop = _authority(project_id)
        _assert_exact_receipt_replay(stopped, _stop(operator, project_id))
    with db.get_conn() as conn:
        execution = conn.execute("SELECT status, reason, cleanup_confirmed FROM executions WHERE execution_id = ?", (execution_id,)).fetchone()
        assert tuple(execution) == ("cancelled", "project_stopped", 0)
        assert conn.execute("SELECT 1 FROM events WHERE project_id = ? AND type = 'project.stopped'", (project_id,)).fetchone() is not None

    cleanup = _Write("POST", f"{execution_path}/events", {
        "runtime_seq": 2, "type": "cleanup_confirmed", "payload": {
            "supervisor_id": "linux-subreaper-v1", "processes_remaining": 0, "reaped": True,
            "pipes_drained": True, "note": "fixture: owned process tree observed empty",
        },
    }, _identity(claim, "cleanup"))
    unproved = cleanup.send(client, "early-cleanup")
    assert unproved.status_code == 409 and unproved.json()["detail"] == "Runtime lifecycle event conflict"
    assert _authority(project_id) == after_stop

    runtime = _Write("POST", f"{execution_path}/events", {
        "runtime_seq": 1, "type": "runtime_terminal",
        "payload": {"outcome": "cancelled", "exit_code": None, "reason": "fixture stop observed"},
    }, _identity(claim, "terminal"))
    terminal = runtime.send(client, "terminal")
    assert terminal.status_code == 200 and terminal.json()["cleanup_confirmed"] is False, terminal.text
    trace_bytes = _trace_bytes(execution_id, "execute")
    trace = _put_trace(client, project_id, execution_id, trace_bytes)
    assert trace.status_code == 201, trace.text
    assert _put_trace(client, project_id, execution_id, trace_bytes).headers["X-Rabbit-Trace-Replayed"] == "true"

    confirmed = cleanup.send(client, "cleanup")
    assert confirmed.status_code == 200 and confirmed.json()["cleanup_confirmed"] is True, confirmed.text
    after_cleanup = _authority(project_id)
    _assert_exact_receipt_replay(terminal, runtime.send(client, "terminal"))
    _assert_exact_receipt_replay(confirmed, cleanup.send(client, "cleanup"))
    assert _authority(project_id) == after_cleanup
    assert _hold_basis(project_id) == hold


@pytest.mark.parametrize("kind", ["decisions", "decide"])
def test_held_project_still_expires_decision_leases(client, clock, monkeypatch, kind):
    project_id = _enrolled(client)
    if kind == "decisions":
        claim = _claim(client, project_id, "before-expiry")
        assert claim.status_code == 200, claim.text
        _watchdog_hold(clock)
        monkeypatch.setattr(automation, "utcnow", lambda: claim.headers["X-Rabbit-Lease-Expires-At"])
        state = client.get(f"/projects/{project_id}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/state", headers=_identity(claim, "state"))
        assert state.status_code == 200 and state.json()["status"] == "expired", state.text
        assert state.json()["cleanup_resolution"] == "unresolved"
    else:
        claim = client.post(f"/projects/{project_id}/decide/claim", json={"worker": "inert-decider", "trigger": "manual"})
        assert claim.status_code == 200, claim.text
        _watchdog_hold(clock)
        monkeypatch.setattr(services, "utcnow", lambda: "2099-01-01T00:00:00Z")
        detail = client.get(f"/projects/{project_id}")
        assert detail.status_code == 200, detail.text
        with db.get_conn() as conn:
            stored = conn.execute(
                "SELECT decide_worker, decide_last_heartbeat_at FROM projects WHERE id = ?", (project_id,),
            ).fetchone()
        assert tuple(stored) == (None, None)
    assert _ledger(project_id).state == "held"


def test_held_stopped_project_allows_hints_and_session_evidence_corrections(client, clock):
    project_id = _enrolled(client)
    published = _claimed_write(client, project_id, "steps/facts").send(client, "old-observation")
    assert published.status_code == 200, published.text
    fact_id = published.json()["id"]
    path = f"/projects/{project_id}"
    evidence = f"{path}/evidence/commands"
    with closing(_operator_client()) as operator:
        bound = _Write("POST", evidence, {
            "command": "bind", "expected_project_epoch": 0, "reason": "Record fixture association",
            "fact_id": fact_id, "expected_assertion_event_seq": None, "new_scope_label": "fixture condition",
        }).send(operator, "bind")
        assert bound.status_code == 200, bound.text
        _watchdog_hold(clock)
        hold = _hold_basis(project_id)
        stopped = _stop(operator, project_id)
        assert stopped.status_code == 200, stopped.text

        hint = _Write("POST", f"{path}/hints", {"content": "Review the fixture evidence", "creator": "operator"})
        noted = hint.send(operator, "hint")
        assert noted.status_code == 201, noted.text
        replay = hint.send(operator, "hint")
        assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true" and replay.content == noted.content
        corrected = _Write("POST", evidence, {
            "command": "retract", "expected_project_epoch": 1, "reason": "Correct fixture association", "fact_id": fact_id,
            "expected_assertion_event_seq": bound.json()["assertion_event_seq"],
        }).send(operator, "retract")
        assert corrected.status_code == 200 and corrected.json()["previous_ref"] == bound.json()["condition_ref"], corrected.text
        superseded = _Write("POST", evidence, {
            "command": "supersedes", "expected_project_epoch": 1, "reason": "Retain the original fixture evidence",
            "replaced_fact_id": fact_id, "replacement_fact_id": "origin", "evidence_ref": {"kind": "fact", "fact_id": "origin"},
        }).send(operator, "supersedes")
        assert superseded.status_code == 200, superseded.text
    assert _hold_basis(project_id) == hold
    ledger = _ledger(project_id)
    assert ledger.state == "held" and ledger.fresh_claims_since_coverage == 1 and not ledger.verifications
