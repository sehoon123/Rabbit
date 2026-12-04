from contextlib import contextmanager
import json
import sqlite3

import pytest
from fastapi.testclient import TestClient

from cairn.server import db, project_review_admission, services
from cairn.server.app import app
from cairn.server.project_review import (
    CriterionAttestation,
    ElapsedProgressTrip,
    ReconciliationBasis,
    charge_fresh_claim,
    effective_criterion_progress,
    evaluate_progress_trip,
    read_review_ledger,
    record_review_hold,
    verify_criterion,
)
from cairn.server.project_review_report import REVIEW_REPORT_MAX_BYTES, REVIEW_REPORT_SAMPLE_LIMIT
from cairn.server.routers import project_review as review_router
from conftest import configure_authenticated_test_client
from test_execution_reconciliation import _operator_client
from test_project_review_admission import (
    _START,
    _DUE,
    _authority,
    _claim,
    _enroll,
    _ledger,
    _project,
    _refused,
    _step,
    _stop,
)

_DETECTED = "2026-01-01T04:02:00Z"
_REVIEWED = "2026-01-01T05:00:00Z"


@pytest.fixture
def clients(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "operator-review.db")
    context = tmp_path / "context"
    context.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context))
    monkeypatch.setattr(review_router, "utcnow", lambda: _REVIEWED)
    # The watchdog and runtime service do not run in these fixture clients.
    internal = TestClient(app, headers=configure_authenticated_test_client(monkeypatch))
    operator = _operator_client()
    try:
        yield internal, operator
    finally:
        internal.close()
        operator.close()


def _review_path(project_id):
    return f"/projects/{project_id}/review/v1"


def _command(client, project_id, key, revision, kind, **payload):
    return client.post(_review_path(project_id) + "/commands", headers={"Idempotency-Key": key}, json={
        "kind": kind, "expected_review_revision": revision, **payload,
    })


def _code(response, code):
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == code


def _checked_command(client, project_id, key, revision, kind, *, changed=None, state=None, **payload):
    command = lambda expected, **data: _command(client, project_id, key, expected, kind, **data)
    _code(command(revision - 1, **payload), "PROJECT_REVIEW_REVISION_CONFLICT")
    done = command(revision, **payload)
    assert done.status_code == 200, done.text
    assert done.json() == {
        "review_revision": revision + 1,
        "kind": kind,
        "state": state or ("closed" if kind == "review_closed" else "under_review"),
        "recorded_at": _REVIEWED,
    }
    assert done.headers["X-Rabbit-Receipt-Replayed"] == "false"
    replay = command(revision, **payload)
    assert replay.content == done.content
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    _code(command(revision if changed else revision + 1, **(payload | (changed or {}))), "IDEMPOTENCY_CONFLICT")
    assert _ledger(project_id).review_revision == revision + 1
    return done


def _latch(project_id, *, quarantine_count=None):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        ledger = read_review_ledger(conn, project_id=project_id)
        root = conn.execute(
            "SELECT id FROM goals WHERE project_id = ? AND parent_goal_id IS NULL AND status = 'active' ORDER BY id LIMIT 1",
            (project_id,),
        ).fetchone()[0]
        basis = evaluate_progress_trip(conn, ledger, unresolved_roots=[root], now=_DETECTED)
        record_review_hold(conn, project_id=project_id, reason="no_verified_progress", detected_at=_DETECTED, basis=basis)
        if quarantine_count is not None:
            record_review_hold(
                conn, project_id=project_id, reason="reconciliation_required", detected_at=_DETECTED,
                basis=ReconciliationBasis(quarantine_count, False),
            )
    return _ledger(project_id).review_revision


def test_project_review_report_is_bounded_at_k_zero_without_loading_graph_or_history(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    quarantine_ids = [f"s-q{i:03d}" for i in range(67)]
    counter_order = list(reversed(range(1, 21)))
    with db.get_conn() as conn:
        # Already serviced, but no knowledge and no further Decision trigger.
        conn.execute("UPDATE projects SET decide_generation = 1 WHERE id = ?", (project_id,))
        conn.executemany(
            "INSERT INTO goals (id, project_id, description, status, parent_goal_id, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            [(f"g-r{i:03d}", project_id, "root " + "large " * 4000, "completed" if i % 4 == 0 else "active", None, _START)
             for i in counter_order] + [("g-sub", project_id, "subgoal", "active", "g001", _START)],
        )
        conn.executemany(
            "INSERT INTO steps (id, project_id, description, creator, created_at, goal_id, reconciliation_required) "
            "VALUES (?, ?, 'Sample Step', 'fixture', ?, ?, ?)",
            [(step_id, project_id, _START, None, 1) for step_id in reversed(quarantine_ids)] + [
                ("s-goal", project_id, _START, "g-r004", 0),
                ("s-invalid", project_id, _START, "missing", 0),
                ("s-ready", project_id, _START, None, 0),
            ],
        )
    assert _latch(project_id, quarantine_count=len(quarantine_ids)) == 2
    before = _authority(project_id)

    @contextmanager
    def only_compact_reads():
        with db.get_conn() as conn:
            conn.set_authorizer(lambda action, table, column, *_: (
                sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and (
                    table in {"events", "receipts", "artifacts"}
                    or table == "facts" and column not in {"id", "project_id", "producer_step_id", "test_result"}
                )
                else sqlite3.SQLITE_OK
            ))
            yield conn

    def forbidden(*args, **kwargs):
        pytest.fail("compact report must not load graph detail or replay the review ledger")

    monkeypatch.setattr(review_router, "get_conn", only_compact_reads)
    monkeypatch.setattr(services, "build_project_detail", forbidden)
    monkeypatch.setattr("cairn.server.project_review.read_review_ledger", forbidden)
    response = operator.get(_review_path(project_id))
    assert response.status_code == 200, response.text
    assert response.headers["Cache-Control"] == "no-store"
    assert len(response.content) < REVIEW_REPORT_MAX_BYTES
    report = response.json()
    assert set(report) == {
        "api_version", "project_id", "project_epoch", "project_status", "event_seq", "state", "review_revision",
        "last_evaluated_utc", "coverage_started_utc", "coverage_start_event_seq", "fresh_claims_since_coverage",
        "policy", "fresh_claim_limit", "elapsed_limit_seconds", "observed_at", "holds", "root_progress",
        "step_blockers", "inconclusive_conclusions", "lifecycle_blockers", "storage", "audit",
    }
    assert report["storage"] == {"status": "unconfigured", "measurement": None}
    assert report["inconclusive_conclusions"] == {
        "items": [], "total": 0, "limit": REVIEW_REPORT_SAMPLE_LIMIT, "partial": False,
    }
    assert report["audit"] == {
        "capture_method": "POST", "capture_path": _review_path(project_id) + "/audit",
        "page_path_template": _review_path(project_id) + "/audit/{work_class}",
        "work_classes": ["open_work", "quarantines", "unsuperseded_errors", "criterion_verifications", "inconclusive_conclusions"],
    }
    assert (report["state"], report["review_revision"], report["observed_at"]) == ("held", 2, _REVIEWED)
    assert report["coverage_started_utc"] == _START
    assert report["fresh_claim_limit"] == 12 and report["fresh_claims_since_coverage"] == 0
    assert report["elapsed_limit_seconds"] == 14400
    elapsed, reconciliation = report["holds"]
    assert [elapsed["reason"], reconciliation["reason"]] == ["no_verified_progress", "reconciliation_required"]
    assert (elapsed["due_at"], elapsed["detected_at"], elapsed["operator_visible_at"]) == (_DUE, _DETECTED, _REVIEWED)
    assert elapsed["basis"] == {
        "policy": "project-review:v1", "trigger": "elapsed_limit", "root_incarnation": "g-r001",
        "anchor_kind": "observation_age", "anchor_at": _START, "due_at": _DUE,
        "coverage_started_utc": _START, "coverage_start_event_seq": report["coverage_start_event_seq"],
    }
    assert reconciliation["due_at"] is None
    assert reconciliation["basis"]["observed_count"] == 67
    roots = report["root_progress"]
    assert (roots["total"], roots["unresolved_total"], roots["limit"], roots["partial"]) == (21, 16, 16, True)
    assert roots["items"] == [
        {"root_incarnation": root, "status": status, "last_verified_progress_at": None,
         "seconds_since_verified_progress": None, "observation_age_seconds": 18000}
        for root, status in [(f"g-r{i:03d}", "completed" if i % 4 == 0 else "active") for i in range(1, 17)]
    ]
    blocked = report["step_blockers"]
    assert (blocked["total"], blocked["limit"], blocked["partial"]) == (69, REVIEW_REPORT_SAMPLE_LIMIT, True)
    assert blocked["dispatcher_reconciliation_sample_complete"] is False
    assert blocked["counts"] == {
        "reconciliation_required": 67, "retired_by_goal": 1, "invalid_step_goal_reference": 1, "retired_no_retry": 0,
    }
    assert [item["step_id"] for item in blocked["items"]] == ["s-goal", "s-invalid", *quarantine_ids[:14]]
    assert report["lifecycle_blockers"] == ["reconciliation_required"]
    assert operator.get(_review_path(project_id)).content == response.content
    assert _authority(project_id) == before
    with db.get_conn() as conn:
        assert conn.execute("SELECT knowledge_revision FROM projects WHERE id = ?", (project_id,)).fetchone()[0] == 0
    monkeypatch.setattr(review_router, "utcnow", lambda: _START)
    backward = operator.get(_review_path(project_id)).json()
    assert backward["observed_at"] is None
    assert backward["holds"][0]["operator_visible_at"] is None
    assert backward["root_progress"]["items"][0]["observation_age_seconds"] is None


def test_project_review_report_distinguishes_claim_budget_from_elapsed_stagnation(clients):
    internal, operator = clients
    project_id = _project(internal)
    cap_at = "2026-01-01T00:02:00Z"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        for _ in range(12):
            charge_fresh_claim(conn, project_id=project_id, recorded_at=cap_at, claim_kind="decide",
                               receipt_disposition="fresh")
        basis = evaluate_progress_trip(
            conn, read_review_ledger(conn, project_id=project_id), unresolved_roots=["g001"], now=cap_at,
        )
        record_review_hold(conn, project_id=project_id, reason="no_verified_progress", detected_at=cap_at, basis=basis)
    assert _stop(internal, project_id).status_code == 200
    _checked_command(operator, project_id, "start", 13, "review_started")
    _checked_command(operator, project_id, "close", 14, "review_closed", disposition="Claim budget exhausted.")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert record_review_hold(conn, project_id=project_id, reason="no_verified_progress", detected_at=cap_at,
                                  basis=basis) == "already_held"
    response = operator.get(_review_path(project_id))
    assert response.status_code == 200, response.text
    report = response.json()
    assert report["state"] == "closed" and report["review_revision"] == 15
    assert report["fresh_claims_since_coverage"] == report["fresh_claim_limit"] == 12
    hold, = report["holds"]
    assert hold["review_revision"] == 13 and hold["operator_visible_at"] == _REVIEWED
    assert hold["due_at"] == hold["detected_at"] == cap_at
    assert hold["basis"]["trigger"] == "claim_limit" and hold["basis"]["charged_count"] == 12
    assert "root_incarnation" not in hold["basis"]
    lifecycle = operator.get(f"/projects/{project_id}/lifecycle").json()
    assert lifecycle["resume_blockers"] == [] and lifecycle["can_resume"] is False
    assert lifecycle["autonomous_work_available"] is False and lifecycle["progress_state"] == "attention_required"


def test_project_review_start_and_close_at_k_zero_keep_all_fresh_admission_fenced(clients):
    internal, operator = clients
    project_id = _project(internal)
    step_id = _step(internal, project_id)
    assert _latch(project_id) == 1
    authority_before = _authority(project_id)

    def fresh_denial(phase):
        _refused(_claim(internal, project_id, f"decide-{phase}"))
        _refused(_claim(internal, project_id, f"execute-{phase}", step_id=step_id))
        assert operator.get(_review_path(project_id)).json()["state"] == phase

    fresh_denial("held")
    response = _command(operator, project_id, "early-close", 1, "review_closed", disposition="Not started")
    _code(response, "PROJECT_REVIEW_COMMAND_REFUSED")
    start = _checked_command(operator, project_id, "start", 1, "review_started")
    fresh_denial("under_review")
    _code(_command(operator, project_id, "active-retire", 2, "work_disposition", step_id=step_id,
                   disposition="retired_no_retry"), "PROJECT_REVIEW_COMMAND_REFUSED")
    _checked_command(operator, project_id, "close", 2, "review_closed", disposition="Closed without a retry.",
                     changed={"disposition": "A different closing statement."})
    fresh_denial("closed")
    _code(_command(operator, project_id, "restart", 3, "review_started"), "PROJECT_REVIEW_COMMAND_REFUSED")
    replay = _command(operator, project_id, "start", 1, "review_started")
    assert replay.content == start.content
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _ledger(project_id).hold_reasons == {"no_verified_progress"}
    assert _authority(project_id) == authority_before


def _evidence_command(operator, project_id, key, command, **payload):
    result = operator.post(f"/projects/{project_id}/evidence/commands", headers={"Idempotency-Key": key}, json={
        "command": command, "expected_project_epoch": 0, "reason": "Independent fixture evidence", **payload,
    })
    assert result.status_code == 200, result.text
    return result.json()


def _bind_evidence(operator, project_id, fact_id, at, monkeypatch):
    with monkeypatch.context() as clock:
        clock.setattr(services, "utcnow", lambda: at)
        return _evidence_command(operator, project_id, f"bind-{fact_id}", "bind", fact_id=fact_id,
                                 expected_assertion_event_seq=None, new_scope_label=fact_id)["event_seq"]


def test_project_review_verify_refuses_retracted_binding_even_after_same_condition_rebound(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    evidence_at = "2026-01-01T01:00:00Z"
    monkeypatch.setattr(services, "utcnow", lambda: evidence_at)
    bound = _evidence_command(operator, project_id, "bind", "bind", fact_id="origin",
                              expected_assertion_event_seq=None, new_scope_label="original")
    start = _checked_command(operator, project_id, "start", _latch(project_id), "review_started")
    revision = start.json()["review_revision"]
    criterion = {"root_incarnation": "g001", "criterion_id": "policy-check", "criterion_statement": "Policy matches fixture."}

    def refuse_original_binding():
        before = _ledger(project_id)
        refused = _command(operator, project_id, "verify", revision, "criterion_verified",
                           **criterion, evidence_event_seq=bound["event_seq"])
        _code(refused, "PROJECT_REVIEW_COMMAND_REFUSED")
        assert not before.verifications and _ledger(project_id) == before

    retracted = _evidence_command(operator, project_id, "retract", "retract", fact_id="origin",
                                  expected_assertion_event_seq=bound["event_seq"])
    refuse_original_binding()
    rebound = _evidence_command(operator, project_id, "rebind", "bind", fact_id="origin",
                                expected_assertion_event_seq=retracted["event_seq"], condition_ref=bound["condition_ref"])
    refuse_original_binding()
    _checked_command(operator, project_id, "verify", revision, "criterion_verified",
                     **criterion, evidence_event_seq=rebound["event_seq"])
    verified, = _ledger(project_id).verifications
    assert (verified.basis_ref, verified.evidence_at) == (rebound["event_seq"], evidence_at)


def test_project_review_generation_stale_binding_is_not_current_for_verification_or_progress(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    evidence_at = "2026-01-01T02:00:00Z"
    monkeypatch.setattr(services, "utcnow", lambda: evidence_at)
    bound = _evidence_command(operator, project_id, "bind", "bind", fact_id="origin",
                              expected_assertion_event_seq=None, new_scope_label="original")
    _checked_command(operator, project_id, "start", _latch(project_id), "review_started")
    criterion = {"root_incarnation": "g001", "criterion_id": "existing", "criterion_statement": "Fixture matches policy.",
                 "evidence_event_seq": bound["event_seq"]}
    verified = _checked_command(operator, project_id, "verify", 2, "criterion_verified", **criterion)

    def trip():
        with db.get_conn() as conn:
            conn.execute("BEGIN")
            return evaluate_progress_trip(
                conn, read_review_ledger(conn, project_id=project_id), unresolved_roots=["g001"], now=_REVIEWED,
            )

    assert trip() is None
    assert operator.get(_review_path(project_id)).json()["root_progress"]["items"][0]["last_verified_progress_at"] == evidence_at
    _evidence_command(operator, project_id, "advance", "advance", scope_id=bound["condition_ref"]["scope_id"],
                      expected_generation=1)
    before = _ledger(project_id)
    _code(_command(operator, project_id, "fresh-credit", 3, "criterion_verified", **(criterion | {
        "criterion_id": "fresh",
    })), "PROJECT_REVIEW_COMMAND_REFUSED")
    assert trip() == ElapsedProgressTrip(_DUE, _REVIEWED, "g001", _START, "observation_age")
    assert operator.get(_review_path(project_id)).json()["root_progress"]["items"][0]["last_verified_progress_at"] is None
    assert _ledger(project_id) == before and len(before.verifications) == 1 and not before.revoked_revisions
    assert _command(operator, project_id, "verify", 2, "criterion_verified", **criterion).content == verified.content


@pytest.mark.parametrize("relation", ["supersedes", "confirm_conflict"])
def test_project_review_fact_relation_invalidates_binding_credit_at_its_event_cut(clients, monkeypatch, relation):
    internal, operator = clients
    project_id = _project(internal)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('other', ?, 'Other fixture')", (project_id,))
    earlier, later = "2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z"
    other = _bind_evidence(operator, project_id, "other", earlier, monkeypatch)
    origin = _bind_evidence(operator, project_id, "origin", later, monkeypatch)
    _checked_command(operator, project_id, "start", _latch(project_id), "review_started")
    criterion = {"root_incarnation": "g001", "criterion_id": "original", "criterion_statement": "Fixture matches policy.",
                 "evidence_event_seq": origin}
    _checked_command(operator, project_id, "other-check", 2, "criterion_verified",
                     **(criterion | {"criterion_id": "other", "evidence_event_seq": other}))
    receipt = _checked_command(operator, project_id, "verify", 3, "criterion_verified", **criterion)
    recorded = _ledger(project_id)

    def progress():
        response = operator.get(_review_path(project_id))
        assert response.status_code == 200, response.text
        root, = response.json()["root_progress"]["items"]
        return root["last_verified_progress_at"]

    assert progress() == later
    monkeypatch.setattr(services, "utcnow", lambda: _REVIEWED)
    support = {"kind": "fact", "fact_id": "other"}
    if relation == "supersedes":
        fields = {"replaced_fact_id": "origin", "replacement_fact_id": "other"}
        statuses, expected_progress = {"origin": "superseded", "other": "usable"}, earlier
    else:
        fields = {"fact_ids": ["origin", "other"]}
        candidate = _evidence_command(operator, project_id, "candidate", "conflict_candidate", evidence_ref=support, **fields)
        assert progress() == later  # A candidate is not a confirmed conflict.
        fields["candidate_event_seq"] = candidate["event_seq"]
        statuses, expected_progress = {"origin": "conflicted", "other": "conflicted"}, None
    _evidence_command(operator, project_id, "relation", relation, evidence_ref=support, **fields)
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        assessments = services.build_project_detail(conn, project_id).evidence.fact_assessments
        assert {row.fact_id: row.status for row in assessments} == statuses
        assert effective_criterion_progress(conn, project_id=project_id, through_event_seq=recorded.event_seq,
                                            criteria=recorded.verifications) == {"g001": later}
    assert progress() == expected_progress
    fresh = _command(operator, project_id, "fresh", 4, "criterion_verified", **(criterion | {"criterion_id": "fresh"}))
    _code(fresh, "PROJECT_REVIEW_COMMAND_REFUSED")
    ledger = _ledger(project_id)
    assert ledger.review_revision == recorded.review_revision and ledger.verifications == recorded.verifications
    assert not ledger.revoked_revisions
    replay = _command(operator, project_id, "verify", 3, "criterion_verified", **criterion)
    assert replay.content == receipt.content and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


@pytest.mark.parametrize("retract_before_hold", [True, False], ids=["effective-credit", "historical-basis"])
def test_project_review_elapsed_hold_validates_its_evidence_cut(clients, monkeypatch, retract_before_hold):
    internal, operator = clients
    project_id = _project(internal)
    evidence_at = "2026-01-01T01:00:00Z"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
    bind_seq = _bind_evidence(operator, project_id, "origin", evidence_at, monkeypatch)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        # As in the offline positive control, no shipped operator route gives observed-state credit.
        assert verify_criterion(
            conn, project_id=project_id, actor_id="reviewer:fixture", recorded_at=evidence_at,
            attestation=CriterionAttestation(project_id, "g001", "fixture", evidence_at,
                                             "authenticated_event", bind_seq, "current"),
        ) == "recorded"

    def retract():
        _evidence_command(operator, project_id, "retract", "retract", fact_id="origin", expected_assertion_event_seq=bind_seq)

    if retract_before_hold:
        monkeypatch.setattr(services, "utcnow", lambda: _DETECTED)
        retract()
    detected = _DETECTED if retract_before_hold else _REVIEWED
    monkeypatch.setattr(project_review_admission, "utcnow", lambda: detected)
    _refused(_claim(internal, project_id, "due"))
    if not retract_before_hold:
        monkeypatch.setattr(services, "utcnow", lambda: _REVIEWED)
        retract()
    ledger = _ledger(project_id)
    assert (ledger.state, ledger.review_revision, ledger.fresh_claims_since_coverage) == ("held", 2, 0)
    assert not ledger.revoked_revisions
    _refused(_claim(internal, project_id, "still-held"))
    report = operator.get(_review_path(project_id)).json()
    hold, = report["holds"]
    assert (hold["basis"]["anchor_kind"], hold["basis"]["anchor_at"]) == (
        ("observation_age", _START) if retract_before_hold else ("verified_progress", evidence_at)
    )
    assert report["root_progress"]["items"][0]["last_verified_progress_at"] is None


@pytest.mark.parametrize("binding_only_at_recording", [True, False], ids=["v21", "current"])
def test_project_review_elapsed_hold_keeps_recorded_fact_relation_basis(clients, monkeypatch, binding_only_at_recording):
    internal, operator = clients
    project_id = _project(internal)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('other', ?, 'Other fixture')", (project_id,))
    earlier, later = "2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z"

    def attest(fact, at):
        seq = _bind_evidence(operator, project_id, fact, at, monkeypatch)
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            assert verify_criterion(
                conn, project_id=project_id, actor_id="reviewer:fixture", recorded_at=at,
                attestation=CriterionAttestation(project_id, "g001", fact, at, "authenticated_event", seq, "current"),
            ) == "recorded"
        return seq

    attest("origin", earlier)
    other = attest("other", later)
    monkeypatch.setattr(services, "utcnow", lambda: _REVIEWED)
    _evidence_command(operator, project_id, "retract", "retract", fact_id="other", expected_assertion_event_seq=other)
    _evidence_command(operator, project_id, "replace", "supersedes", replaced_fact_id="origin", replacement_fact_id="other",
                      evidence_ref={"kind": "fact", "fact_id": "other"})
    with monkeypatch.context() as recording, db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        if binding_only_at_recording:
            # Seed V21's persisted basis: the newer binding was retracted, but the older Fact still counted.
            basis = ElapsedProgressTrip(_REVIEWED, _REVIEWED, "g001", earlier, "verified_progress")
            recording.setattr("cairn.server.project_review.evaluate_progress_trip", lambda *args, **kwargs: basis)
        else:
            basis = ElapsedProgressTrip(_DUE, _REVIEWED, "g001", _START, "observation_age")
        assert record_review_hold(conn, project_id=project_id, reason="no_verified_progress", detected_at=_REVIEWED,
                                  basis=basis) == "recorded"
    _checked_command(operator, project_id, "start", 3, "review_started")
    report = operator.get(_review_path(project_id)).json()
    assert report["holds"][0]["basis"]["anchor_at"] == basis.anchor_at
    assert report["root_progress"]["items"][0]["last_verified_progress_at"] is None


def test_project_review_verify_and_revoke_use_p2_evidence_time_and_actor_receipts(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    root = "g001"
    first_time, second_time = "2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z"
    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('f001', ?, 'another fixture')", (project_id,))
    first_event = _bind_evidence(operator, project_id, "origin", first_time, monkeypatch)
    second_event = _bind_evidence(operator, project_id, "f001", second_time, monkeypatch)
    revision = _latch(project_id)
    before = _authority(project_id)
    _checked_command(operator, project_id, "start", revision, "review_started")
    revision += 1
    first = {"root_incarnation": root, "criterion_id": "policy-check", "criterion_statement": "Fixture matches the café policy.",
             "evidence_event_seq": first_event}
    second = {**first, "criterion_id": "artifact-check", "criterion_statement": "Stored fixture has both expected flags.",
              "evidence_event_seq": second_event}
    assert _command(operator, project_id, "missing-evidence", revision, "criterion_verified", **(first | {
        "evidence_event_seq": second_event + 100,
    })).status_code == 404
    assert _command(operator, project_id, "self-time", revision, "criterion_verified", **first, evidence_at=_REVIEWED).status_code == 422
    _code(_command(operator, project_id, "other-root", revision, "criterion_verified", **(first | {
        "root_incarnation": "absent-root",
    })), "PROJECT_REVIEW_COMMAND_REFUSED")
    first_response = _checked_command(operator, project_id, "verify-1", revision, "criterion_verified", **first,
                                      changed={"criterion_statement": "A different claim."})
    first_revision = revision + 1
    revision = first_revision
    for key, event, reason in [("same-evidence", first_event, "already_recorded"), ("still-valid", second_event, "already_satisfied")]:
        response = _command(operator, project_id, key, revision, "criterion_verified", **(first | {"evidence_event_seq": event}))
        _code(response, "PROJECT_REVIEW_CRITERION_UNCHANGED")
        assert response.json()["detail"]["reason"] == reason
    second_response = _checked_command(operator, project_id, "verify-2", revision, "criterion_verified", **second,
                                       changed={"evidence_event_seq": first_event})
    second_revision = revision + 1
    revision = second_revision

    def progress():
        return operator.get(_review_path(project_id)).json()["root_progress"]["items"][0]

    assert progress() == {"root_incarnation": root, "status": "active", "last_verified_progress_at": second_time,
                          "seconds_since_verified_progress": 10800, "observation_age_seconds": 18000}
    assert _authority(project_id) == before
    monkeypatch.setattr(services, "utcnow", lambda: _REVIEWED)
    _evidence_command(operator, project_id, "retract-2", "retract", fact_id="f001", expected_assertion_event_seq=second_event)
    before = _authority(project_id)
    assert (_ledger(project_id).review_revision, _ledger(project_id).revoked_revisions) == (revision, frozenset())
    assert progress()["last_verified_progress_at"] == first_time
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        assert evaluate_progress_trip(
            conn, read_review_ledger(conn, project_id=project_id), unresolved_roots=[root], now=_REVIEWED,
        ) == ElapsedProgressTrip(_REVIEWED, _REVIEWED, root, first_time, "verified_progress")
    # A receipt still describes its original commit; citing that event for a fresh criterion is different.
    replay = _command(operator, project_id, "verify-2", second_revision - 1, "criterion_verified", **second)
    assert replay.content == second_response.content and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    _code(_command(operator, project_id, "fresh-citation", revision, "criterion_verified",
                   **(second | {"criterion_id": "new-check"})), "PROJECT_REVIEW_COMMAND_REFUSED")
    revoked = _checked_command(operator, project_id, "false-positive-2", revision, "criterion_revoked",
                               verified_revision=second_revision, changed={"verified_revision": first_revision})
    revision += 1
    assert progress()["last_verified_progress_at"] == first_time
    _checked_command(operator, project_id, "false-positive-1", revision, "criterion_revoked", verified_revision=first_revision,
                     changed={"verified_revision": second_revision})
    revision += 1
    assert progress()["last_verified_progress_at"] is None
    assert progress()["seconds_since_verified_progress"] is None
    _code(_command(operator, project_id, "same-after-revoke", revision, "criterion_verified", **first),
          "PROJECT_REVIEW_CRITERION_UNCHANGED")
    _checked_command(operator, project_id, "close", revision, "review_closed", disposition="Both assertions withdrawn.")
    assert _command(operator, project_id, "verify-1", first_revision - 1, "criterion_verified", **first).content == first_response.content
    assert _command(operator, project_id, "false-positive-2", second_revision, "criterion_revoked",
                    verified_revision=second_revision).content == revoked.content
    assert _authority(project_id) == before
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT actor_id, recorded_at, details_json, submission_key_sha256, request_hash FROM project_review_records "
            "WHERE project_id = ? AND review_revision = ?", (project_id, first_revision),
        ).fetchone()
        assert row["actor_id"].startswith("user:") and row["recorded_at"] == _REVIEWED
        assert row["submission_key_sha256"] != "verify-1" and len(row["request_hash"]) == 64
        assert json.loads(row["details_json"]) == {
            "root_incarnation": root, "criterion_id": first["criterion_id"], "criterion_statement": first["criterion_statement"],
            "evidence_at": first_time, "basis_kind": "authenticated_event", "basis_ref": first_event,
        }


def test_project_review_closed_revocation_requires_exact_retraction_and_does_not_rearm(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    step_id = _step(internal, project_id)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('other', ?, 'Other evidence')", (project_id,))
    bind_seq = _bind_evidence(operator, project_id, "origin", "2026-01-01T02:00:00Z", monkeypatch)
    other_seq = _bind_evidence(operator, project_id, "other", "2026-01-01T02:00:00Z", monkeypatch)
    _checked_command(operator, project_id, "start", _latch(project_id), "review_started")
    criterion = {"root_incarnation": "g001", "criterion_id": "policy", "criterion_statement": "Fixture matches policy.",
                 "evidence_event_seq": bind_seq}
    verification = _checked_command(operator, project_id, "verify", 2, "criterion_verified", **criterion)
    closure = {"disposition": "Closed without granting work."}
    closed = _checked_command(operator, project_id, "close", 3, "review_closed", **closure)
    correction = {"verified_revision": 3}
    monkeypatch.setattr(services, "utcnow", lambda: _REVIEWED)
    unrelated = _evidence_command(operator, project_id, "other-retract", "retract", fact_id="other",
                                  expected_assertion_event_seq=other_seq)
    _code(_command(operator, project_id, "no-retraction", 4, "criterion_revoked", **correction),
          "PROJECT_REVIEW_COMMAND_REFUSED")
    assert _command(operator, project_id, "forged", 4, "criterion_revoked", **correction,
                    retraction_event_seq=unrelated["event_seq"]).status_code == 422
    retraction = _evidence_command(operator, project_id, "retract", "retract", fact_id="origin",
                                   expected_assertion_event_seq=bind_seq)
    _evidence_command(operator, project_id, "rebind", "bind", fact_id="origin",
                      expected_assertion_event_seq=retraction["event_seq"], new_scope_label="Replacement")
    assert _command(internal, project_id, "machine-correction", 4, "criterion_revoked", **correction).status_code == 403
    with TestClient(app) as anonymous:
        assert _command(anonymous, project_id, "anon-correction", 4, "criterion_revoked", **correction).status_code == 401
    before = _authority(project_id)
    ledger = _ledger(project_id)
    report = operator.get(_review_path(project_id)).json()
    _checked_command(operator, project_id, "correct", 4, "criterion_revoked", state="closed", **correction,
                     changed={"verified_revision": 2})
    assert _command(operator, project_id, "verify", 2, "criterion_verified", **criterion).content == verification.content
    assert _command(operator, project_id, "close", 3, "review_closed", **closure).content == closed.content
    _code(_command(operator, project_id, "repeat-correction", 5, "criterion_revoked", **correction),
          "PROJECT_REVIEW_CRITERION_UNCHANGED")
    _code(_command(operator, project_id, "reopen", 5, "review_started"), "PROJECT_REVIEW_COMMAND_REFUSED")
    _refused(_claim(internal, project_id, "closed-decide"))
    _refused(_claim(internal, project_id, "closed-execute", step_id=step_id))
    fresh = operator.get(_review_path(project_id)).json()
    assert fresh["holds"] == report["holds"] and fresh["root_progress"] == report["root_progress"]
    assert _authority(project_id) == before
    corrected = _ledger(project_id)
    assert (corrected.state, corrected.review_revision, corrected.revoked_revisions) == ("closed", 5, {3})
    assert corrected.verifications == ledger.verifications
    assert corrected.fresh_claims_since_coverage == ledger.fresh_claims_since_coverage
    with db.get_conn() as conn:
        row = conn.execute("SELECT kind, details_json FROM project_review_records WHERE project_id = ? AND review_revision = 5",
                           (project_id,)).fetchone()
        assert row["kind"] == "criterion_revoked" and json.loads(row["details_json"]) == (
            correction | {"retraction_event_seq": retraction["event_seq"]}
        )


def test_project_review_dispositions_never_change_steps_or_clear_cleanup(clients):
    internal, operator = clients
    project_id = _project(internal)
    first, same, retire, quarantine, concluded, abandoned, worker = [_step(internal, project_id) for _ in range(7)]
    assert _claim(internal, project_id, "interrupted", step_id=quarantine).status_code == 200
    assert _stop(internal, project_id).status_code == 200
    with db.get_conn() as conn:
        conn.execute("UPDATE steps SET concluded_at = ?, to_fact_id = 'origin' WHERE project_id = ? AND id = ?",
                     (_START, project_id, concluded))
        conn.execute("UPDATE steps SET abandoned = 1 WHERE project_id = ? AND id = ?", (project_id, abandoned))
        conn.execute("UPDATE steps SET worker = 'legacy-worker' WHERE project_id = ? AND id = ?", (project_id, worker))
    assert _latch(project_id) == 1
    before = _authority(project_id)
    assert "cleanup_unconfirmed" in operator.get(_review_path(project_id)).json()["lifecycle_blockers"]
    _checked_command(operator, project_id, "start", 1, "review_started")
    _checked_command(operator, project_id, "insufficient", 2, "work_disposition", step_id=first,
                     disposition="insufficient_evidence", changed={"disposition": "retired_no_retry"})
    for invalid_step in ["absent", quarantine, concluded, abandoned, worker]:
        response = _command(operator, project_id, f"bad-retire-{invalid_step}", 3, "work_disposition",
                            step_id=invalid_step, disposition="retired_no_retry")
        _code(response, "PROJECT_REVIEW_COMMAND_REFUSED")
    for reference, subject in [(2, same), (3, first), (9, same), (None, same)]:
        response = _command(operator, project_id, f"bad-duplicate-{reference}-{subject}", 3, "work_disposition",
                            step_id=subject, disposition="same_reviewed_request_as", reviewed_revision=reference)
        _code(response, "PROJECT_REVIEW_COMMAND_REFUSED")
    _checked_command(operator, project_id, "same-request", 3, "work_disposition", step_id=same,
                     disposition="same_reviewed_request_as", reviewed_revision=3, changed={"step_id": retire})
    retired = _checked_command(operator, project_id, "retire", 4, "work_disposition", step_id=retire,
                               disposition="retired_no_retry", changed={"step_id": same})
    _code(_command(operator, project_id, "unretire", 5, "work_disposition", step_id=retire,
                   disposition="insufficient_evidence"), "PROJECT_REVIEW_COMMAND_REFUSED")
    _checked_command(operator, project_id, "close", 5, "review_closed", disposition="Ordinary work retired; investigate cleanup.")
    assert _command(operator, project_id, "retire", 4, "work_disposition", step_id=retire,
                    disposition="retired_no_retry").content == retired.content
    report = operator.get(_review_path(project_id)).json()
    assert report["state"] == "closed"
    assert report["step_blockers"]["counts"]["retired_no_retry"] == 1
    assert report["step_blockers"]["partial"] is False
    assert {"reconciliation_required", "cleanup_unconfirmed"} <= set(report["lifecycle_blockers"])
    assert [item["blocker"] for item in report["step_blockers"]["items"]] == ["retired_no_retry", "reconciliation_required"]
    _refused(operator.put(f"/projects/{project_id}/status", headers={
        "Idempotency-Key": "resume", "X-Rabbit-Expected-Project-Epoch": "1",
    }, json={"status": "active"}))
    assert _authority(project_id) == before
    assert [(item.step_id, item.disposition) for item in _ledger(project_id).reviewed_steps] == [
        (first, "insufficient_evidence"), (same, "same_reviewed_request_as"), (retire, "retired_no_retry"),
    ]


def test_project_review_routes_require_an_operator_and_governed_membership(clients):
    internal, operator = clients
    project_id = _project(internal)
    path = _review_path(project_id)
    assert operator.get(path).status_code == 404
    assert _command(operator, project_id, "start", 0, "review_started").status_code == 404
    assert _claim(internal, project_id, "legacy-control").status_code == 200
    assert _latch(project_id) == 1
    with TestClient(app) as anonymous:
        assert anonymous.get(path).status_code == 401
        assert _command(anonymous, project_id, "start", 1, "review_started").status_code == 401
    assert internal.get(path).status_code == 403
    assert _command(internal, project_id, "start", 1, "review_started").status_code == 403
    ambiguous = operator.post(path + "/commands", headers={"Idempotency-Key": "ambiguous", "Content-Type": "application/json"},
                              content='{"kind":"review_closed","kind":"review_started","expected_review_revision":1}')
    assert ambiguous.status_code == 422
    oversized = operator.post(path + "/commands", headers={"Idempotency-Key": "oversized", "Content-Type": "application/json"},
                              content=b" " * 8193)
    assert oversized.status_code == 413
    assert _ledger(project_id).review_revision == 1


def test_project_review_append_failure_rolls_back_receipt_and_head(clients):
    internal, operator = clients
    project_id = _project(internal)
    assert _latch(project_id) == 1
    with db.get_conn() as conn:
        conn.execute("CREATE TRIGGER skip_review_start BEFORE UPDATE ON project_review "
                     "WHEN NEW.state = 'under_review' BEGIN SELECT RAISE(IGNORE); END")
    _code(_command(operator, project_id, "start", 1, "review_started"), "PROJECT_REVIEW_COMMAND_REFUSED")
    assert _ledger(project_id).review_revision == 1
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM project_review_records WHERE project_id = ?", (project_id,)).fetchone()[0] == 1
        conn.execute("DROP TRIGGER skip_review_start")
    _checked_command(operator, project_id, "start", 1, "review_started")
