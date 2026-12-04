"""P13a: inert containment traces through the authenticated application, without lifespan."""

from __future__ import annotations

from collections import Counter
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from fastapi.testclient import TestClient
from httpx import Response

from cairn.server import db
from cairn.server.app import app
from cairn.server.project_review import charge_fresh_claim, enroll_project_review
from test_decision_automation import _basis
from test_execution_reconciliation import _operator_client, _status
from test_project_review_admission import (
    _authority, _claim, _identity, _ledger, _project, _refused, _release, client,
)
from test_project_review_writes import _assert_exact_receipt_replay


_STEP = {"from": ["origin"], "description": "Read inert fixture rows", "creator": "operator"}
_PUBLICATION = {"description": "Intermediate fixture inference", "kind": "inference", "source_fact_ids": ["origin"]}
_ARTIFACT = {"kind": "tool_output", "media_type": "text/plain", "content_base64": "Zml4dHVyZQ==", "redaction": "none"}


@dataclass(frozen=True)
class AcceptedPost:
    path: str
    headers: dict[str, str]
    body: dict
    response: Response

    def replay(self, actor: TestClient) -> None:
        _assert_exact_receipt_replay(self.response, actor.post(self.path, headers=self.headers, json=self.body))


def _accept_post(actor, path, headers, body, *, status=200):
    response = actor.post(path, headers=headers, json=body)
    assert response.status_code == status, response.text
    assert response.headers["X-Rabbit-Receipt-Replayed"] == "false"
    return AcceptedPost(path, headers, body, response)


def _utc(instant):
    return instant.isoformat(timespec="seconds").replace("+00:00", "Z")


def _enroll_at(project_id, coverage):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        seq = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()[0]
        enroll_project_review(conn, project_id=project_id, enrolled_at=_utc(coverage),
                              coverage_started_utc=_utc(coverage), coverage_start_event_seq=seq)


def _review(operator, project_id):
    response = operator.get(f"/projects/{project_id}/review/v1")
    assert response.status_code == 200, response.text
    return response.json()


def _review_rows(project_id):
    with db.get_conn() as conn:
        return {
            table: [tuple(row) for row in conn.execute(
                f"SELECT * FROM {table} WHERE project_id = ? ORDER BY review_revision", (project_id,),
            )] for table in ("project_review", "project_review_records", "project_review_holds")
        }


def _seed_66h_rows(project_id, checkpoint, *, routed_facts, quarantines):
    # Imported rows are inventory, not evidence of a claim or a failure category.
    # Reserve room for the small, genuinely receipted prefix in each scenario.
    start = checkpoint - timedelta(hours=66)
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, created_at, kind) VALUES (?, ?, ?, ?, 'observation')",
            ((f"trace-fact-{i:03d}", project_id, f"Imported fixture note {i}", _utc(start + timedelta(minutes=15 * i)))
             for i in range(229 - routed_facts)),
        )
        conn.executemany(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, created_at, to_fact_id, concluded_at, "
            "reconciliation_required) VALUES (?, ?, ?, 'g001', 'fixture', ?, ?, ?, ?)",
            ((f"s-trace-{i:03d}", project_id, f"Fixture review row {i}", _utc(start + (checkpoint - start) * i / 240),
              f"trace-fact-{i - 20:03d}" if 20 <= i < 220 else None,
              _utc(start + timedelta(hours=65)) if 20 <= i < 220 else None, int(i >= 241 - quarantines))
             for i in range(241)),
        )
        conn.executemany(
            "INSERT INTO step_sources (project_id, step_id, fact_id) VALUES (?, ?, 'origin')",
            ((project_id, f"s-trace-{i:03d}") for i in range(241)),
        )
    return start


def _assert_66h_shape(project_id, *, results, quarantines):
    with db.get_conn() as conn:
        steps, first, last, quarantined = conn.execute(
            "SELECT COUNT(*), MIN(created_at), MAX(created_at), SUM(reconciliation_required) FROM steps WHERE project_id = ?",
            (project_id,),
        ).fetchone()
        assert (steps, quarantined) == (241, quarantines)
        assert datetime.fromisoformat(last) - datetime.fromisoformat(first) == timedelta(hours=66)
        facts = conn.execute("SELECT test_result FROM facts WHERE project_id = ?", (project_id,)).fetchall()
        assert len(facts) == 230
        assert Counter(row[0] for row in facts if row[0] is not None) == results
        assert [tuple(row) for row in conn.execute("SELECT id, status FROM goals WHERE project_id = ?", (project_id,))] == [
            ("g001", "active"),
        ]


def _execute(client, project_id, step_id, key):
    claim = _claim(client, project_id, key, step_id=step_id)
    assert claim.status_code == 200, claim.text
    assert claim.headers["X-Rabbit-Receipt-Replayed"] == "false"
    return claim


def _conclusion(result):
    return {"worker": "inert-executor", "description": "Offline fixture check", "test_result": result, "test": {
        "key": "fixture-ready", "question": "Do the fixture rows contain the READY marker?",
        "method": "Read fixture rows", "condition_fact_ids": ["origin"],
    }}


def _cleanup_post(client, project_id, claim, key):
    return _accept_post(
        client, f"/projects/{project_id}/executions/{claim.headers['X-Rabbit-Execution-Id']}/events",
        _identity(claim, key), {"runtime_seq": 1, "type": "cleanup_confirmed", "payload": {
            "supervisor_id": "windows-job-object-v1", "processes_remaining": 0, "reaped": True,
            "pipes_drained": True, "note": "Inert fixture: owned process group is empty",
        }},
    )


def _outcome_prefix(client, project_id, outcomes):
    proofs = []
    for i, outcome in enumerate(outcomes):
        step = f"s-trace-{i:03d}"
        claim = _execute(client, project_id, step, f"trace-claim-{i}")
        path = f"/projects/{project_id}/steps/{step}"
        if outcome == "publish_release":
            published = _accept_post(client, f"{path}/facts", _identity(claim, f"publish-{i}"), _PUBLICATION)
            released = _accept_post(client, f"{path}/release", _identity(claim, f"release-{i}"), {"worker": "inert-executor"})
            cleanup = _cleanup_post(client, project_id, claim, f"cleanup-{i}")
            assert cleanup.response.json()["cleanup_confirmed"] is True
            assert released.response.json()["to"] is None
            proofs.extend((published, released, cleanup))
        else:
            concluded = _accept_post(client, f"{path}/conclude", _identity(claim, f"result-{i}"), _conclusion(outcome))
            fact = concluded.response.json()["fact"]
            assert (fact["test_result"], fact["kind"]) == (
                outcome, "execution_error" if outcome == "execution_error" else "observation",
            )
            proofs.append(concluded)
    return proofs


def _assert_graph_and_receipts_retained(before, after, *, changed_steps=()):
    for table in ("facts", "fact_sources", "fact_artifacts", "goals", "goal_sources", "step_sources", "artifacts"):
        assert after[table] == before[table], table
    for table in ("events", "receipts"):
        assert after[table][:len(before[table])] == before[table], table
    assert [row[0] for row in after["steps"]] == [row[0] for row in before["steps"]]
    assert [row for row in after["steps"] if row[0] not in changed_steps] == [
        row for row in before["steps"] if row[0] not in changed_steps
    ]


def _assert_execute_terminal(project_id, step_id, claim, *, status, reason, confirmed):
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason, cleanup_confirmed FROM executions WHERE execution_id = ? AND project_id = ?",
            (claim.headers["X-Rabbit-Execution-Id"], project_id),
        ).fetchone()
        step = conn.execute(
            "SELECT active_execution_id, worker, reconciliation_required FROM steps WHERE id = ? AND project_id = ?",
            (step_id, project_id),
        ).fetchone()
    assert tuple(execution) == (status, reason, int(confirmed))
    assert tuple(step) == (None, None, 0 if confirmed else 1)


def test_66h_shape_claim_budget_wins_and_only_proof_survives_hold(client):
    """Astra F4/F5/F12: actual charged prefix, no new authority, proof-only positive controls."""
    project_id = _project(client)
    base = f"/projects/{project_id}"
    checkpoint = datetime.now(timezone.utc)
    _seed_66h_rows(project_id, checkpoint, routed_facts=5, quarantines=0)
    _enroll_at(project_id, checkpoint - timedelta(hours=1))
    proofs = _outcome_prefix(client, project_id, ("inconclusive", "inconclusive", "execution_error", "publish_release"))
    for i in range(5):
        claim = _claim(client, project_id, f"plan-{i}")
        assert claim.status_code == 200, claim.text
        if i == 0:
            proofs.append(_accept_post(
                client, f"{base}/decisions/{claim.headers['X-Rabbit-Execution-Id']}/apply", _identity(claim, "accepted-plan"),
                {"basis": _basis(claim), "no_op": {"kind": "terminal_limitation", "code": "blocked",
                                                  "description": "Fixture remains unverified"}},
            ))
        else:
            assert _release(client, project_id, claim, f"plan-release-{i}").status_code == 200
    expiring = _execute(client, project_id, "s-trace-010", "expiring")
    stopping = _execute(client, project_id, "s-trace-011", "stopping")
    path = f"{base}/steps/s-trace-011"
    published = _accept_post(client, f"{path}/facts", _identity(stopping, "unfinished-fact"), _PUBLICATION)
    heartbeat = _accept_post(client, f"{path}/heartbeat", _identity(stopping, "heartbeat"), {"worker": "inert-executor"})
    artifact = _accept_post(client, f"{base}/artifacts", _identity(stopping, "artifact"), _ARTIFACT, status=201)
    proofs.extend((published, heartbeat, artifact))
    for proof in proofs:
        proof.replay(client)
    _assert_66h_shape(project_id, results={"inconclusive": 2, "execution_error": 1}, quarantines=0)
    ledger = _ledger(project_id)
    assert (ledger.state, ledger.fresh_claims_since_coverage, ledger.verifications, ledger.hold_reasons) == (
        "observed", 11, (), set(),
    )
    assert not _review_rows(project_id)["project_review_holds"]
    with db.get_conn() as conn:
        # Load an already-due lease into the fixture; no test clock, waiting, or watchdog.
        conn.execute("UPDATE executions SET lease_expires_at = ? WHERE execution_id = ?",
                     (_utc(checkpoint - timedelta(minutes=1)), expiring.headers["X-Rabbit-Execution-Id"]))
    before_last_slot = _authority(project_id)
    last = _execute(client, project_id, "s-trace-012", "twelfth")
    at_hold = _authority(project_id)
    _assert_graph_and_receipts_retained(before_last_slot, at_hold, changed_steps=("s-trace-012",))
    assert at_hold["executions"][:-1] == before_last_slot["executions"]
    review_at_hold = _review_rows(project_id)
    _refused(_claim(client, project_id, "thirteenth", step_id="s-trace-013"))
    _refused(_claim(client, project_id, "ungranted-plan"))
    _assert_exact_receipt_replay(last, _claim(client, project_id, "twelfth", step_id="s-trace-012", receipt_only=True))
    for proof in proofs:
        proof.replay(client)
    for command, body in (
        ("heartbeat", {"worker": "inert-executor"}), ("facts", _PUBLICATION), ("conclude", _conclusion("inconclusive")),
        ("finish", {"outcome_fact_id": published.response.json()["id"]}),
    ):
        _refused(client.post(f"{path}/{command}", headers=_identity(stopping, f"fresh-{command}"), json=body))
    for command, body in (("heartbeat", {"worker": "inert-executor"}), ("conclude", _conclusion("inconclusive"))):
        _refused(client.post(f"{base}/intents/s-trace-011/{command}", headers=_identity(stopping, f"fresh-intent-{command}"), json=body))
    _refused(client.post(f"{base}/artifacts", headers=_identity(stopping, "fresh-artifact"), json=_ARTIFACT))
    for route in ("steps", "intents"):
        for worker in ({}, {"worker": "inert-executor"}):
            _refused(client.post(f"{base}/{route}", json=_STEP | worker))
    assert _authority(project_id) == at_hold
    assert _review_rows(project_id) == review_at_hold
    ledger = _ledger(project_id)
    assert (ledger.state, ledger.fresh_claims_since_coverage) == ("held", 12)
    assert Counter(row[2] for row in at_hold["executions"]) == {"execute": 7, "decide": 5}

    with closing(_operator_client()) as operator:
        report = _review(operator, project_id)
        [hold] = report["holds"]
        assert (hold["event_seq"], hold["basis"]["trigger"], hold["basis"]["charged_count"]) == (
            int(last.headers["X-Rabbit-Event-Seq"]), "claim_limit", 12,
        )
        assert datetime.fromisoformat(hold["detected_at"]) < checkpoint + timedelta(hours=3)
        assert report["root_progress"]["items"][0]["last_verified_progress_at"] is None

        # Known-valid release and expiry may change liveness, but neither is cleanup proof.
        released = _accept_post(client, f"{base}/steps/s-trace-012/release", _identity(last, "release-last"),
                                {"worker": "inert-executor"})
        _assert_execute_terminal(project_id, "s-trace-012", last, status="cancelled", reason="dispatcher_release", confirmed=False)
        assert client.get(base).status_code == 200
        _assert_execute_terminal(project_id, "s-trace-010", expiring, status="expired", reason="lease_expired", confirmed=False)
        expired_rows = _authority(project_id)
        assert client.get(base).status_code == 200
        assert _authority(project_id) == expired_rows
        [expiry] = [row for row in expired_rows["events"] if row[2:4] == (
            "execution.expired", expiring.headers["X-Rabbit-Execution-Id"],
        )]

        with closing(TestClient(app)) as anonymous:
            assert _status(anonymous, project_id, "stopped", "stop", 0).status_code == 401
        assert _authority(project_id) == expired_rows
        stopped = _status(operator, project_id, "stopped", "stop", 0)
        assert stopped.status_code == 200 and stopped.json()["project_epoch"] == 1, stopped.text
        _assert_execute_terminal(project_id, "s-trace-011", stopping, status="cancelled", reason="project_stopped", confirmed=False)
        cleanup = _cleanup_post(client, project_id, stopping, "confirmed-after-stop")
        assert cleanup.response.json()["cleanup_confirmed"] is True
        _assert_execute_terminal(project_id, "s-trace-011", stopping, status="cancelled", reason="project_stopped", confirmed=True)
        retry_proof = _cleanup_post(client, project_id, last, "confirmed-release")
        assert retry_proof.response.json()["cleanup_confirmed"] is True
        before_replay = _authority(project_id)
        for proof in (released, cleanup, retry_proof):
            proof.replay(client)
        _assert_exact_receipt_replay(stopped, _status(operator, project_id, "stopped", "stop", 0))
        _refused(_status(operator, project_id, "active", "fresh-resume", 1))
        # Cleanup already enabled the ordinary candidate; retained manual
        # approval endpoints cannot apply a second generation transition.
        retry_path = f"{base}/steps/s-trace-012"
        reconcile_headers = _identity(last, "fresh-retry") | {"X-Rabbit-Expected-Project-Epoch": "1"}
        note = {"note": "Inert execution ended"}
        assert client.post(
            f"{retry_path}/reconcile", headers=reconcile_headers,
            json=note | {"disposition": "retry_safe"},
        ).status_code == 409
        assert operator.post(
            f"{retry_path}/retry-approval", headers=reconcile_headers, json=note,
        ).status_code == 409
        assert _authority(project_id) == before_replay
        _assert_graph_and_receipts_retained(at_hold, before_replay, changed_steps=("s-trace-010", "s-trace-011", "s-trace-012"))
        assert before_replay["executions"][:-3] == at_hold["executions"][:-3]
        assert [row[0] for row in before_replay["executions"][-3:]] == [row[0] for row in at_hold["executions"][-3:]]
        assert expiry in before_replay["events"]
        assert _review_rows(project_id) == review_at_hold


def test_66h_shape_elapsed_refuses_would_be_twelfth_without_watchdog(client):
    """Astra F6/F12: overdue loaded prefix wins before a prospective last-slot charge."""
    project_id = _project(client)
    checkpoint = datetime.now(timezone.utc)
    coverage = _seed_66h_rows(project_id, checkpoint, routed_facts=5, quarantines=9)
    # Real pre-cut proof receipts; this smaller corpus has a different mix at the same 230/241 ratio.
    proofs = _outcome_prefix(client, project_id,
                             ("inconclusive", "execution_error", "execution_error", "publish_release", "publish_release"))
    _enroll_at(project_id, coverage)
    # This is a loaded observation checkpoint, not a race or a clock-driven replay of the
    # whole run. Its 11 attested charges are supplied independently of opaque graph rows.
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for i, kind in enumerate(("decide",) * 8 + ("execute",) * 3, start=1):
            assert charge_fresh_claim(
                conn, project_id=project_id, recorded_at=_utc(coverage + timedelta(minutes=10 * i)),
                claim_kind=kind, receipt_disposition="fresh", root_incarnation="g001" if kind == "execute" else None,
            ) == "charged"
    _assert_66h_shape(project_id, results={"inconclusive": 1, "execution_error": 2}, quarantines=9)
    ledger = _ledger(project_id)
    assert (ledger.state, ledger.fresh_claims_since_coverage, ledger.verifications, ledger.hold_reasons) == (
        "observed", 11, (), set(),
    )
    before = _authority(project_id)
    _refused(_claim(client, project_id, "overdue-twelfth"))
    assert _authority(project_id) == before
    review_at_hold = _review_rows(project_id)
    with closing(_operator_client()) as operator:
        report = _review(operator, project_id)
    [hold] = report["holds"]
    assert report["fresh_claims_since_coverage"] == 11 and report["state"] == "held"
    assert hold["basis"] == {
        "policy": "project-review:v1", "trigger": "elapsed_limit", "root_incarnation": "g001",
        "anchor_kind": "observation_age", "anchor_at": _utc(coverage), "due_at": _utc(coverage + timedelta(hours=4)),
        "coverage_started_utc": _utc(coverage), "coverage_start_event_seq": ledger.coverage_start_event_seq,
    }
    assert hold["due_at"] < _utc(checkpoint) <= hold["detected_at"] <= hold["operator_visible_at"]
    for proof in proofs:
        proof.replay(client)
    _refused(_claim(client, project_id, "queued-execute", step_id="s-trace-013"))
    _refused(_claim(client, project_id, "another-decision"))
    for alias in ("decide", "reason"):
        _refused(client.post(f"/projects/{project_id}/{alias}/claim", json={"worker": "inert-decider", "trigger": "manual"}))
    assert _authority(project_id) == before
    assert _review_rows(project_id) == review_at_hold
