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
