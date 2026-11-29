from __future__ import annotations

import copy
import hashlib
import json

import pytest
import rfc8785
from fastapi import Depends, FastAPI, Request
from fastapi.testclient import TestClient

from cairn.dispatcher.decision_context import build_decision_context
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server import db, evidence as evidence_module
from cairn.server.commands import canonical_request_hash
from cairn.server.evidence import (
    build_evidence_view,
    model_candidate_envelope_sha256,
    read_evidence_event,
)
from cairn.server.models import (
    Fact,
    ModelConflictCandidateEvidenceEvent,
    ModelConflictCandidateEventPayload,
    ProjectDetail,
)
from cairn.server.routers import evidence as evidence_router


NOW = "2026-01-01T00:00:00Z"
ACTOR = "service:dispatcher"
EXECUTION = "decision-execution"


def _detail(*, evidence=None) -> ProjectDetail:
    value = {
        "project": {
            "id": "p1",
            "title": "model reader",
            "status": "active",
            "project_epoch": 0,
            "bootstrap_enabled": True,
            "created_at": NOW,
            "decide": None,
        },
        "facts": [
            {
                "id": "f1",
                "description": "first",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": NOW,
                "source_fact_ids": [],
                "artifact_ids": ["a1"],
            },
            {
                "id": "f2",
                "description": "second",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": NOW,
                "source_fact_ids": [],
                "artifact_ids": [],
            },
            {
                "id": "f3",
                "description": "derived",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "inference",
                "created_at": NOW,
                "source_fact_ids": ["f1"],
                "artifact_ids": [],
            },
            {
                "id": "f4",
                "description": "fourth",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": NOW,
                "source_fact_ids": [],
                "artifact_ids": [],
            },
        ],
        "steps": [
            {
                "id": "s1",
                "description": "review derived result",
                "from": ["f3"],
                "to": None,
                "goal_id": None,
                "priority": 0,
                "creator": "model",
                "claimed_by": None,
                "created_at": NOW,
                "concluded_at": None,
                "abandoned": False,
            }
        ],
        "goals": [],
        "findings": [],
        "hints": [],
    }
    if evidence is not None:
        value["evidence"] = evidence
    return ProjectDetail.model_validate(value, strict=True)


@pytest.fixture
def reader_db(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "reader.db")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode, "
            "project_epoch, decide_generation, knowledge_revision, planning_revision, "
            "acknowledged_knowledge_revision, event_seq, acknowledged_decision_event_seq) "
            "VALUES ('p1', 'model reader', 'active', 1, ?, 'strict_v1', 0, 1, 0, 0, 0, 0, 0)",
            (NOW,),
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) VALUES (?, 'p1', ?, ?, ?)",
            [("f1", "first", "observation", NOW), ("f2", "second", "observation", NOW),
             ("f3", "derived", "inference", NOW), ("f4", "fourth", "observation", NOW)],
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f3', 'f1')"
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, created_at) "
            "VALUES ('s1', 'p1', 'review derived result', NULL, 'model', ?)",
            (NOW,),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES ('s1', 'p1', 'f3')"
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, kind, media_type, byte_length, sha256, "
            "content, redaction, created_at) VALUES ('a1', 'p1', 'diagnostic', 'text/plain', 1, ?, "
            "X'61', 'none', ?)",
            (hashlib.sha256(b"a").hexdigest(), NOW),
        )
        conn.execute(
            "INSERT INTO fact_artifacts (project_id, fact_id, artifact_id) VALUES ('p1', 'f1', 'a1')"
        )
    return None


@pytest.fixture
def evidence_client(reader_db) -> TestClient:
    def authenticate(request: Request) -> None:
        request.state.auth_kind = "session"
        request.state.actor_id = "user:test"

    test_app = FastAPI()
    test_app.include_router(
        evidence_router.router, dependencies=[Depends(authenticate)]
    )
    with TestClient(test_app) as client:
        yield client


def _install_batch(
    *,
    count: int = 1,
    corrupt: str | None = None,
    knowledge_gap_event: str | None = None,
    later_support: str | None = None,
) -> list[int]:
    snapshot = _detail()
    snapshot_bytes = rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True))
    snapshot_sha = hashlib.sha256(snapshot_bytes).hexdigest()
    basis = {
        "snapshot_sha256": snapshot_sha,
        "knowledge_revision": 0,
        "planning_revision": 0,
        "event_seq": 1,
    }
    request_hash = "a" * 64
    key_hash = "b" * 64
    child_values = []
    parent_event_seq = 3 if knowledge_gap_event is not None else 2
    child_sequences = list(range(parent_event_seq + 1, parent_event_seq + 1 + count))
    post_parent_knowledge_revision = int(
        corrupt == "child_revision" or knowledge_gap_event is not None
    )
    for index, event_seq in enumerate(child_sequences):
        fact_ids = ["f1", "f2"] if index == 0 else ["f2", "f3"]
        if corrupt == "duplicate_pair" and index == 1:
            fact_ids = ["f1", "f2"]
        elif corrupt == "reverse_pairs":
            fact_ids = ["f2", "f3"] if index == 0 else ["f1", "f2"]
        evidence_ref = {"kind": "artifact", "artifact_id": "a1"}
        if later_support is not None:
            evidence_ref = (
                {"kind": "fact", "fact_id": "f1"}
                if index == 0
                else (
                    {"kind": "artifact", "artifact_id": "a1"}
                    if later_support == "artifact"
                    else {"kind": "fact", "fact_id": "f4"}
                )
            )
        payload_value = {
            "command": "conflict_candidate",
            "authority": "model_proposal",
            "fact_ids": fact_ids,
            "evidence_ref": evidence_ref,
            "reason": "frozen descriptions disagree",
            "knowledge_revision": post_parent_knowledge_revision,
            "planning_revision": 0,
            "event_seq": event_seq,
            "project_epoch": 0,
            "generation": 1,
            "input_basis": basis,
            "parent_event_seq": parent_event_seq,
            "model_source": {"driver": "mock", "configured_model_id": None},
            "apply_request_hash": request_hash,
            "apply_key_sha256": key_hash,
        }
        if corrupt == "request":
            payload_value["apply_request_hash"] = "d" * 64
        elif corrupt == "key":
            payload_value["apply_key_sha256"] = "e" * 64
        elif corrupt == "generation":
            payload_value["generation"] = 2
        elif corrupt == "reference":
            payload_value["evidence_ref"] = {"kind": "artifact", "artifact_id": "a-missing"}
        elif corrupt == "model_source" and index == 1:
            payload_value["model_source"] = {
                "driver": "codex", "configured_model_id": "different"
            }
        payload = ModelConflictCandidateEventPayload.model_validate(
            payload_value, strict=True
        )
        digest = model_candidate_envelope_sha256(
            project_id="p1",
            execution_id=EXECUTION,
            event_seq=event_seq,
            actor_id=ACTOR,
            created_at=NOW,
            payload=payload,
        )
        child_values.append((payload, digest))

    manifest = {
        "version": 1,
        "knowledge_revision": post_parent_knowledge_revision,
        "planning_revision": 0,
        "children": [
            {"event_seq": payload.event_seq, "envelope_sha256": digest}
            for payload, digest in child_values
        ],
    }
    if corrupt == "digest":
        manifest["children"][0]["envelope_sha256"] = "0" * 64
    elif corrupt == "kpe":
        manifest["planning_revision"] = 1
    elif corrupt == "reordered":
        manifest["children"].reverse()
    elif corrupt == "sequence":
        manifest["children"][0]["event_seq"] += 1
    parent = {
        "execution_id": "other-execution" if corrupt == "parent" else EXECUTION,
        "outcome": "planned",
        "result_kind": "work_remains",
        "input_basis": (
            {**basis, "snapshot_sha256": "f" * 64}
            if corrupt == "basis"
            else basis
        ),
        "request_hash": request_hash,
        "submission_key_sha256": key_hash,
        "response_sha256": "c" * 64,
        "created_steps": {"total_count": 0, "sample": []},
        "created_goals": {"total_count": 0, "sample": []},
        "model_conflict_batch": manifest,
    }
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) VALUES (?, 'p1', 'decide', NULL, 'decider', ?, 0, 1, 'succeeded', "
            "0, 0, 1, ?, ?, ?, 0, 'decision.applied', 'planned')",
            (
                EXECUTION,
                "service:other" if corrupt == "owner" else ACTOR,
                snapshot_bytes.decode(),
                snapshot_sha,
                NOW,
            ),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 1, 'decision.claimed', ?, ?, ?, '{}')",
            (EXECUTION, ACTOR, NOW),
        )
        if knowledge_gap_event is not None:
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES ('p1', 2, ?, NULL, 'user:operator', ?, '{}')",
                (knowledge_gap_event, NOW),
            )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.applied', ?, ?, ?, ?)",
            (
                parent_event_seq,
                EXECUTION,
                ACTOR,
                NOW,
                json.dumps(parent, separators=(",", ":")),
            ),
        )
        for payload, _ in child_values:
            if corrupt == "missing" and payload.event_seq == child_sequences[-1]:
                continue
            stored_payload = (
                "{"
                if corrupt == "sibling_json" and payload.event_seq == child_sequences[-1]
                else json.dumps(payload.model_dump(mode="json"), separators=(",", ":"))
            )
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES ('p1', ?, 'evidence.relation.model_conflict_candidate', ?, ?, ?, ?)",
                (payload.event_seq, EXECUTION, ACTOR, NOW, stored_payload),
            )
        project_tip = child_sequences[-1]
        if corrupt == "copied":
            copied_payload = child_values[-1][0].model_dump(mode="json")
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES ('p1', ?, 'evidence.relation.model_conflict_candidate', ?, ?, ?, ?)",
                (
                    project_tip + 1,
                    EXECUTION,
                    ACTOR,
                    NOW,
                    json.dumps(copied_payload, separators=(",", ":")),
                ),
            )
            project_tip += 1
        if corrupt == "duplicate_terminal":
            project_tip += 1
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
                "VALUES ('p1', ?, 'decision.applied', ?, ?, ?, '{}')",
                (project_tip, EXECUTION, ACTOR, NOW),
            )
        elif corrupt == "oversize_snapshot":
            conn.execute(
                "UPDATE executions SET input_snapshot_json = CAST(zeroblob(?) AS TEXT) "
                "WHERE execution_id = ?",
                (8 * 1024 * 1024 + 1, EXECUTION),
            )
        elif corrupt == "invalid_utf8_snapshot":
            conn.execute(
                "UPDATE executions SET input_snapshot_json = CAST(X'80' AS TEXT) "
                "WHERE execution_id = ?",
                (EXECUTION,),
            )
        conn.execute(
            "UPDATE projects SET event_seq = ?, knowledge_revision = ? WHERE id = 'p1'",
            (project_tip, post_parent_knowledge_revision),
        )
    return child_sequences


def _append_batch(*, count: int = 2) -> list[int]:
    facts, steps = _project()
    with db.get_conn() as conn:
        current = build_evidence_view(conn, "p1", facts=facts, steps=steps)
        tip = conn.execute(
            "SELECT event_seq FROM projects WHERE id = 'p1'"
        ).fetchone()["event_seq"]
    snapshot = _detail(evidence=current.model_dump(mode="json"))
    snapshot_bytes = rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True))
    snapshot_sha = hashlib.sha256(snapshot_bytes).hexdigest()
    parent_event_seq = tip + 2
    child_sequences = list(range(parent_event_seq + 1, parent_event_seq + 1 + count))
    execution_id = f"decision-execution-{parent_event_seq}"
    basis = {
        "snapshot_sha256": snapshot_sha,
        "knowledge_revision": 0,
        "planning_revision": 0,
        "event_seq": tip,
    }
    request_hash = "c" * 64
    key_hash = "d" * 64
    child_values = []
    for index, event_seq in enumerate(child_sequences):
        payload = ModelConflictCandidateEventPayload.model_validate(
            {
                "command": "conflict_candidate",
                "authority": "model_proposal",
                "fact_ids": ["f1", "f4"] if index == 0 else ["f2", "f4"],
                "evidence_ref": {"kind": "fact", "fact_id": "f3"},
                "reason": "later frozen descriptions disagree",
                "knowledge_revision": 0,
                "planning_revision": 0,
                "event_seq": event_seq,
                "project_epoch": 0,
                "generation": 2,
                "input_basis": basis,
                "parent_event_seq": parent_event_seq,
                "model_source": {"driver": "mock", "configured_model_id": None},
                "apply_request_hash": request_hash,
                "apply_key_sha256": key_hash,
            },
            strict=True,
        )
        child_values.append(
            (
                payload,
                model_candidate_envelope_sha256(
                    project_id="p1", execution_id=execution_id,
                    event_seq=event_seq, actor_id=ACTOR, created_at=NOW,
                    payload=payload,
                ),
            )
        )
    parent = {
        "execution_id": execution_id,
        "outcome": "planned",
        "result_kind": "work_remains",
        "input_basis": basis,
        "request_hash": request_hash,
        "submission_key_sha256": key_hash,
        "response_sha256": "e" * 64,
        "created_steps": {"total_count": 0, "sample": []},
        "created_goals": {"total_count": 0, "sample": []},
        "model_conflict_batch": {
            "version": 1,
            "knowledge_revision": 0,
            "planning_revision": 0,
            "children": [
                {"event_seq": payload.event_seq, "envelope_sha256": digest}
                for payload, digest in child_values
            ],
        },
    }
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) VALUES (?, 'p1', 'decide', NULL, 'decider', ?, 0, 2, 'succeeded', "
            "0, 0, ?, ?, ?, ?, 0, 'decision.applied', 'planned')",
            (execution_id, ACTOR, tip, snapshot_bytes.decode(), snapshot_sha, NOW),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.claimed', ?, ?, ?, '{}')",
            (tip + 1, execution_id, ACTOR, NOW),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.applied', ?, ?, ?, ?)",
            (parent_event_seq, execution_id, ACTOR, NOW, json.dumps(parent, separators=(",", ":"))),
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'evidence.relation.model_conflict_candidate', ?, ?, ?, ?)",
            [
                (
                    payload.event_seq, execution_id, ACTOR, NOW,
                    json.dumps(payload.model_dump(mode="json"), separators=(",", ":")),
                )
                for payload, _ in child_values
            ],
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'",
            (child_sequences[-1],),
        )
    return child_sequences


def _install_large_operator_prefix_batch(prior_count: int) -> list[int]:
    extra_fact_values = [
        {
            "id": f"prefix-{index:04d}",
            "description": f"prefix fact {index}",
            "producer_step_id": None,
            "producer_execution_id": None,
            "kind": "observation",
            "created_at": NOW,
            "source_fact_ids": [],
            "artifact_ids": [],
        }
        for index in range(prior_count + 1)
    ]
    extra_facts = [Fact.model_validate(value, strict=True) for value in extra_fact_values]
    rows = []
    for event_seq in range(1, prior_count + 1):
        body = {
            "command": "supersedes",
            "expected_project_epoch": 0,
            "reason": f"prefix relation {event_seq}",
            "replaced_fact_id": extra_fact_values[event_seq - 1]["id"],
            "replacement_fact_id": extra_fact_values[-1]["id"],
            "evidence_ref": {"kind": "fact", "fact_id": extra_fact_values[-1]["id"]},
        }
        payload = {
            **body,
            "authority": "operator_correction",
            "request_hash": canonical_request_hash(
                method="POST",
                path="/projects/p1/evidence/commands",
                body=body,
                identity=None,
                expected_planning_revision=None,
                expected_project_epoch=0,
            ),
            "submission_key_sha256": hashlib.sha256(
                f"prefix-key-{event_seq}".encode()
            ).hexdigest(),
            "knowledge_revision": event_seq,
            "planning_revision": event_seq,
            "event_seq": event_seq,
        }
        rows.append(
            (
                "p1",
                event_seq,
                "evidence.relation.supersedes",
                None,
                "user:prefix",
                NOW,
                json.dumps(payload, separators=(",", ":")),
            )
        )

    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, 'p1', ?, 'observation', ?)",
            [(value["id"], value["description"], NOW) for value in extra_fact_values],
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = ?, planning_revision = ?, event_seq = ? "
            "WHERE id = 'p1'",
            (prior_count, prior_count, prior_count),
        )
        facts, steps = _project()
        evidence = build_evidence_view(
            conn, "p1", facts=[*facts, *extra_facts], steps=steps
        )

    snapshot_value = _detail().model_dump(mode="json", by_alias=True)
    snapshot_value["facts"].extend(extra_fact_values)
    snapshot_value["evidence"] = evidence.model_dump(mode="json")
    snapshot = ProjectDetail.model_validate(snapshot_value, strict=True)
    snapshot_bytes = rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True))
    snapshot_sha = hashlib.sha256(snapshot_bytes).hexdigest()
    parent_event_seq = prior_count + 2
    child_sequences = [parent_event_seq + 1, parent_event_seq + 2]
    execution_id = f"large-prefix-execution-{prior_count}"
    basis = {
        "snapshot_sha256": snapshot_sha,
        "knowledge_revision": prior_count,
        "planning_revision": prior_count,
        "event_seq": prior_count,
    }
    request_hash = hashlib.sha256(f"large-request-{prior_count}".encode()).hexdigest()
    key_hash = hashlib.sha256(f"large-key-{prior_count}".encode()).hexdigest()
    child_values = []
    for index, event_seq in enumerate(child_sequences):
        payload = ModelConflictCandidateEventPayload.model_validate(
            {
                "command": "conflict_candidate",
                "authority": "model_proposal",
                "fact_ids": ["f1", "f2"] if index == 0 else ["f2", "f3"],
                "evidence_ref": {"kind": "artifact", "artifact_id": "a1"},
                "reason": "large prefix model candidate",
                "knowledge_revision": prior_count,
                "planning_revision": prior_count,
                "event_seq": event_seq,
                "project_epoch": 0,
                "generation": 1,
                "input_basis": basis,
                "parent_event_seq": parent_event_seq,
                "model_source": {"driver": "mock", "configured_model_id": None},
                "apply_request_hash": request_hash,
                "apply_key_sha256": key_hash,
            },
            strict=True,
        )
        child_values.append(
            (
                payload,
                model_candidate_envelope_sha256(
                    project_id="p1",
                    execution_id=execution_id,
                    event_seq=event_seq,
                    actor_id=ACTOR,
                    created_at=NOW,
                    payload=payload,
                ),
            )
        )
    parent = {
        "execution_id": execution_id,
        "outcome": "planned",
        "result_kind": "work_remains",
        "input_basis": basis,
        "request_hash": request_hash,
        "submission_key_sha256": key_hash,
        "response_sha256": hashlib.sha256(b"large-response").hexdigest(),
        "created_steps": {"total_count": 0, "sample": []},
        "created_goals": {"total_count": 0, "sample": []},
        "model_conflict_batch": {
            "version": 1,
            "knowledge_revision": prior_count,
            "planning_revision": prior_count,
            "children": [
                {"event_seq": payload.event_seq, "envelope_sha256": digest}
                for payload, digest in child_values
            ],
        },
    }
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) VALUES (?, 'p1', 'decide', NULL, 'decider', ?, 0, 1, 'succeeded', "
            "?, ?, ?, ?, ?, ?, 0, 'decision.applied', 'planned')",
            (
                execution_id,
                ACTOR,
                prior_count,
                prior_count,
                prior_count,
                snapshot_bytes.decode(),
                snapshot_sha,
                NOW,
            ),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.claimed', ?, ?, ?, '{}')",
            (prior_count + 1, execution_id, ACTOR, NOW),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.applied', ?, ?, ?, ?)",
            (
                parent_event_seq,
                execution_id,
                ACTOR,
                NOW,
                json.dumps(parent, separators=(",", ":")),
            ),
        )
        conn.executemany(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'evidence.relation.model_conflict_candidate', ?, ?, ?, ?)",
            [
                (
                    payload.event_seq,
                    execution_id,
                    ACTOR,
                    NOW,
                    json.dumps(payload.model_dump(mode="json"), separators=(",", ":")),
                )
                for payload, _ in child_values
            ],
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'",
            (child_sequences[-1],),
        )
    return child_sequences


def _tamper_second_batch_snapshot_relation(field: str) -> None:
    _install_batch()
    [child_event_seq] = _append_batch(count=1)
    parent_event_seq = child_event_seq - 1
    execution_id = f"decision-execution-{parent_event_seq}"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT input_snapshot_json FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
        snapshot_value = json.loads(execution["input_snapshot_json"])
        relation = snapshot_value["evidence"]["relations"][0]
        if field == "evidence_ref":
            relation["evidence_ref"] = {"kind": "fact", "fact_id": "f1"}
        elif field == "reason":
            relation["reason"] = "tampered frozen reason"
        elif field == "audit":
            relation["audit"]["actor_id"] = "service:tampered"
        else:  # pragma: no cover - test helper has a closed call set
            raise AssertionError(field)
        snapshot = ProjectDetail.model_validate(snapshot_value, strict=True)
        snapshot_bytes = rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True))
        snapshot_sha = hashlib.sha256(snapshot_bytes).hexdigest()

        parent_value = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = ?",
            (parent_event_seq,),
        ).fetchone()["payload_json"])
        child_value = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = ?",
            (child_event_seq,),
        ).fetchone()["payload_json"])
        parent_value["input_basis"]["snapshot_sha256"] = snapshot_sha
        child_value["input_basis"]["snapshot_sha256"] = snapshot_sha
        child = ModelConflictCandidateEventPayload.model_validate(child_value, strict=True)
        parent_value["model_conflict_batch"]["children"][0]["envelope_sha256"] = (
            model_candidate_envelope_sha256(
                project_id="p1",
                execution_id=execution_id,
                event_seq=child_event_seq,
                actor_id=ACTOR,
                created_at=NOW,
                payload=child,
            )
        )
        conn.execute(
            "UPDATE executions SET input_snapshot_json = ?, input_snapshot_sha256 = ? "
            "WHERE execution_id = ?",
            (snapshot_bytes.decode(), snapshot_sha, execution_id),
        )
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = 'p1' AND event_seq = ?",
            (json.dumps(parent_value, separators=(",", ":")), parent_event_seq),
        )
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = 'p1' AND event_seq = ?",
            (json.dumps(child.model_dump(mode="json"), separators=(",", ":")), child_event_seq),
        )


def _project() -> tuple[list[Fact], list]:
    detail = _detail()
    return detail.facts, detail.steps


def test_coherent_model_batch_has_typed_get_compact_audit_and_review_propagation(
    reader_db,
) -> None:
    [event_seq] = _install_batch()
    facts, steps = _project()
    with db.get_conn() as conn:
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
        event = read_evidence_event(conn, "p1", event_seq)

    assert isinstance(event, ModelConflictCandidateEvidenceEvent)
    assert event.execution_id == EXECUTION
    assert event.actor_kind == "model"
    assert event.payload.authority == "model_proposal"
    assert view is not None and view.policy == "rabbit:evidence-current-use:v2"
    relation = view.relations[0]
    assert relation.audit.actor_kind == "model"
    assert relation.audit.execution_id == EXECUTION
    compact = relation.model_dump(mode="json")
    assert "apply_request_hash" not in str(compact)
    assert "apply_key_sha256" not in str(compact)
    assessments = {row.fact_id: row for row in view.fact_assessments}
    assert assessments["f1"].status == "needs_review"
    assert assessments["f2"].status == "needs_review"
    assert assessments["f3"].review.reason_code == "conflict_candidate"
    assert assessments["f3"].review.path_fact_ids == ["f1", "f3"]
    assert view.step_reviews[0].step_id == "s1"

    projected = _detail(evidence=view.model_dump(mode="json"))
    snapshot_bytes = rfc8785.dumps(projected.model_dump(mode="json", by_alias=True))
    identity = DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000099",
        project_epoch=0,
        generation=2,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=0,
        planning_revision=0,
        event_seq=event_seq,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    context = build_decision_context(
        snapshot_bytes,
        identity,
        project_id="p1",
        project_created_at=NOW,
    )
    context_json = context.model_dump(mode="json", by_alias=True)
    assert context_json["evidence"]["relations"][0]["audit"]["actor_kind"] == "model"
    assert "apply_request_hash" not in str(context_json)
    assert "apply_key_sha256" not in str(context_json)


@pytest.mark.parametrize("gap_event_type", ["hint.created", "fact.published"])
def test_model_batch_allows_bounded_knowledge_growth_in_pre_parent_event_slot(
    reader_db, gap_event_type: str,
) -> None:
    [event_seq] = _install_batch(knowledge_gap_event=gap_event_type)
    facts, steps = _project()
    with db.get_conn() as conn:
        event = read_evidence_event(conn, "p1", event_seq)
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert event.payload.knowledge_revision == 1
    assert view.relations[0].audit.event_seq == event_seq


def test_model_candidate_envelope_has_independent_canonical_digest_vector() -> None:
    payload = {
        "command": "conflict_candidate",
        "authority": "model_proposal",
        "fact_ids": ["f1", "f2"],
        "evidence_ref": {"kind": "artifact", "artifact_id": "a1"},
        "reason": "frozen descriptions disagree",
        "knowledge_revision": 0,
        "planning_revision": 0,
        "event_seq": 3,
        "project_epoch": 0,
        "generation": 1,
        "input_basis": {
            "snapshot_sha256": "1" * 64,
            "knowledge_revision": 0,
            "planning_revision": 0,
            "event_seq": 1,
        },
        "parent_event_seq": 2,
        "model_source": {"driver": "mock", "configured_model_id": None},
        "apply_request_hash": "a" * 64,
        "apply_key_sha256": "b" * 64,
    }
    assert model_candidate_envelope_sha256(
        project_id="p1",
        execution_id=EXECUTION,
        event_seq=3,
        actor_id=ACTOR,
        created_at=NOW,
        payload=payload,
    ) == "a532111676c8ea8ee9a732d73291c39f31b96706ddd44e23c77fd173aab913e1"


@pytest.mark.parametrize("field", ["evidence_ref", "reason", "audit"])
def test_frozen_relation_fence_requires_exact_typed_history(
    reader_db, field: str
) -> None:
    _tamper_second_batch_snapshot_relation(field)
    facts, steps = _project()
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


def test_operator_confirmation_can_cite_model_child_predecessor(reader_db) -> None:
    [candidate_event_seq] = _install_batch()
    body = {
        "command": "confirm_conflict",
        "expected_project_epoch": 0,
        "reason": "operator reviewed the candidate",
        "fact_ids": ["f1", "f2"],
        "candidate_event_seq": candidate_event_seq,
        "evidence_ref": {"kind": "fact", "fact_id": "f1"},
    }
    request_hash = canonical_request_hash(
        method="POST",
        path="/projects/p1/evidence/commands",
        body=body,
        identity=None,
        expected_planning_revision=None,
        expected_project_epoch=0,
    )
    payload = {
        **body,
        "authority": "operator_confirmation",
        "request_hash": request_hash,
        "submission_key_sha256": "d" * 64,
        "knowledge_revision": 1,
        "planning_revision": 1,
        "event_seq": 4,
    }
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 4, 'evidence.relation.conflict_confirmed', NULL, 'user:u1', ?, ?)",
            (NOW, json.dumps(payload, separators=(",", ":"))),
        )
        conn.execute(
            "UPDATE projects SET knowledge_revision = 1, planning_revision = 1, event_seq = 4 "
            "WHERE id = 'p1'"
        )
    facts, steps = _project()
    with db.get_conn() as conn:
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert [relation.command for relation in view.relations] == [
        "conflict_candidate", "confirm_conflict"
    ]
    assert view.relations[1].candidate_event_seq == candidate_event_seq
    assert {row.fact_id: row.status for row in view.fact_assessments}["f1"] == "conflicted"


def test_http_get_earlier_child_ignores_unrelated_later_bad_parent(
    evidence_client: TestClient,
) -> None:
    [event_seq] = _install_batch()
    before = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert before.status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 4, 'decision.applied', NULL, ?, ?, ?)",
            (ACTOR, NOW, '{"model_conflict_batch":{}}'),
        )
        conn.execute("UPDATE projects SET event_seq = 4 WHERE id = 'p1'")
    after = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert after.status_code == 200
    assert after.json()["event_seq"] == event_seq


def test_get_and_projection_reject_extra_later_child_for_verified_execution(
    evidence_client: TestClient,
) -> None:
    [event_seq] = _install_batch(corrupt="copied")

    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    facts, steps = _project()
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


def test_get_ignores_extra_later_child_for_unrelated_execution(
    evidence_client: TestClient,
) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        source = conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = ?",
            (event_seq,),
        ).fetchone()
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) SELECT 'unrelated-child-execution', project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation + 1, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome FROM executions WHERE execution_id = ?",
            (EXECUTION,),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'evidence.relation.model_conflict_candidate', "
            "'unrelated-child-execution', ?, ?, ?)",
            (event_seq + 1, ACTOR, NOW, source["payload_json"]),
        )
        conn.execute("UPDATE projects SET event_seq = ? WHERE id = 'p1'", (event_seq + 1,))

    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")

    assert response.status_code == 200
    assert response.json()["event_seq"] == event_seq


def _insert_blob_type_alias(event_type: str, *, execution_id: str = EXECUTION) -> None:
    with db.get_conn() as conn:
        event_seq = conn.execute(
            "SELECT event_seq + 1 FROM projects WHERE id = 'p1'"
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
            "created_at, payload_json) VALUES ('p1', ?, ?, ?, ?, ?, '{}')",
            (event_seq, event_type.encode("utf-8"), execution_id, ACTOR, NOW),
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'", (event_seq,)
        )


@pytest.mark.parametrize(
    "event_type",
    ["decision.applied", "evidence.relation.model_conflict_candidate"],
)
def test_get_and_project_reject_parent_execution_blob_event_alias(
    evidence_client: TestClient, event_type: str,
) -> None:
    [event_seq] = _install_batch()
    _insert_blob_type_alias(event_type)

    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    facts, steps = _project()
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize(
    "event_type",
    ["decision.applied", "evidence.relation.model_conflict_candidate"],
)
def test_get_and_project_ignore_blob_event_alias_for_unrelated_execution(
    evidence_client: TestClient, event_type: str,
) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) SELECT 'unrelated-alias-execution', project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation + 1, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome FROM executions WHERE execution_id = ?",
            (EXECUTION,),
        )
    _insert_blob_type_alias(event_type, execution_id="unrelated-alias-execution")

    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")

    assert response.status_code == 200
    assert response.json()["event_seq"] == event_seq
    facts, steps = _project()
    with db.get_conn() as conn:
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert view is not None
    assert [relation.audit.event_seq for relation in view.relations] == [event_seq]


def test_http_get_earlier_child_ignores_unrelated_execution_terminal(
    evidence_client: TestClient,
) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome) SELECT 'unrelated-execution', project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation + 1, status, input_knowledge_revision, input_planning_revision, "
            "input_event_seq, input_snapshot_json, input_snapshot_sha256, finished_at, cleanup_confirmed, "
            "reason, outcome FROM executions WHERE execution_id = ?",
            (EXECUTION,),
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 4, 'decision.applied', 'unrelated-execution', ?, ?, '{}')",
            (ACTOR, NOW),
        )
        conn.execute("UPDATE projects SET event_seq = 4 WHERE id = 'p1'")
    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert response.status_code == 200
    assert response.json()["event_seq"] == event_seq


def test_http_get_rejects_requested_child_with_malformed_committed_sibling(
    evidence_client: TestClient,
) -> None:
    event_seq = _install_batch(count=3, corrupt="sibling_json")[0]
    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize("corrupt", ["duplicate_pair", "reverse_pairs"])
def test_http_get_first_child_validates_whole_batch_pair_sequence(
    evidence_client: TestClient, corrupt: str
) -> None:
    event_seq = _install_batch(count=2, corrupt=corrupt)[0]
    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def test_http_get_missing_committed_child_is_history_conflict(
    evidence_client: TestClient,
) -> None:
    [event_seq] = _install_batch(corrupt="missing")
    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize("later_support", ["artifact", "fact"])
def test_first_child_and_condition_get_validate_live_refs_for_later_sibling(
    evidence_client: TestClient, later_support: str,
) -> None:
    first_event_seq = _install_batch(count=2, later_support=later_support)[0]
    bound = evidence_client.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": f"bind-before-{later_support}-loss"},
        json={
            "command": "bind",
            "expected_project_epoch": 0,
            "reason": "record the current test condition",
            "fact_id": "f1",
            "expected_assertion_event_seq": None,
            "new_scope_label": "reader test condition",
            "condition_ref": None,
        },
    )
    assert bound.status_code == 200
    condition_event_seq = bound.json()["event_seq"]
    assert evidence_client.get(
        f"/projects/p1/evidence/events/{first_event_seq}"
    ).status_code == 200
    assert evidence_client.get(
        f"/projects/p1/evidence/events/{condition_event_seq}"
    ).status_code == 200

    with db.get_conn() as conn:
        if later_support == "artifact":
            conn.execute("DELETE FROM artifacts WHERE project_id = 'p1' AND artifact_id = 'a1'")
        else:
            conn.execute("DELETE FROM facts WHERE project_id = 'p1' AND id = 'f4'")

    for event_seq in (first_event_seq, condition_event_seq):
        response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def test_condition_and_first_child_get_share_relation_ceiling_validation(
    evidence_client: TestClient,
) -> None:
    first_child, last_child = _install_batch(count=2)
    bound = evidence_client.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "condition-after-two-child-batch"},
        json={
            "command": "bind",
            "expected_project_epoch": 0,
            "reason": "condition after the complete model batch",
            "fact_id": "f1",
            "expected_assertion_event_seq": None,
            "new_scope_label": "post-batch condition",
            "condition_ref": None,
        },
    )
    assert bound.status_code == 200
    condition_event_seq = bound.json()["event_seq"]
    for event_seq in (first_child, condition_event_seq):
        assert evidence_client.get(
            f"/projects/p1/evidence/events/{event_seq}"
        ).status_code == 200

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'", (first_child,)
        )
    for event_seq in (first_child, condition_event_seq):
        response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'",
            (condition_event_seq,),
        )
    assert last_child < condition_event_seq
    for event_seq in (first_child, condition_event_seq):
        assert evidence_client.get(
            f"/projects/p1/evidence/events/{event_seq}"
        ).status_code == 200


def test_condition_get_ignores_unrelated_corrupt_batch_after_its_cutoff(
    evidence_client: TestClient,
) -> None:
    _install_batch()
    bound = evidence_client.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "condition-before-unrelated-corruption"},
        json={
            "command": "bind",
            "expected_project_epoch": 0,
            "reason": "condition before unrelated later corruption",
            "fact_id": "f1",
            "expected_assertion_event_seq": None,
            "new_scope_label": "cutoff condition",
            "condition_ref": None,
        },
    )
    assert bound.status_code == 200
    condition_event_seq = bound.json()["event_seq"]
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, 'decision.applied', NULL, ?, ?, ?)",
            (condition_event_seq + 1, ACTOR, NOW, '{"model_conflict_batch":{}}'),
        )
        conn.execute(
            "UPDATE projects SET event_seq = ? WHERE id = 'p1'",
            (condition_event_seq + 1,),
        )
    response = evidence_client.get(
        f"/projects/p1/evidence/events/{condition_event_seq}"
    )
    assert response.status_code == 200
    assert response.json()["event_seq"] == condition_event_seq


def test_later_bad_parent_does_not_poison_earlier_typed_prefix(reader_db) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 4, 'decision.applied', NULL, ?, ?, ?)",
            (ACTOR, NOW, '{"model_conflict_batch":{}}'),
        )
        conn.execute("UPDATE projects SET event_seq = 4 WHERE id = 'p1'")
        event = read_evidence_event(conn, "p1", event_seq)
        facts, steps = _project()
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert isinstance(event, ModelConflictCandidateEvidenceEvent)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


def test_multi_child_batch_is_ordered_and_uses_one_model_commitment(reader_db) -> None:
    sequences = _install_batch(count=2)
    facts, steps = _project()
    with db.get_conn() as conn:
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert [relation.audit.event_seq for relation in view.relations] == sequences
    assert all(relation.audit.parent_event_seq == 2 for relation in view.relations)


@pytest.mark.parametrize(
    ("prior_count", "expected_status"),
    [(1_022, 200), (1_023, 413)],
)
def test_first_child_get_enforces_combined_relation_and_sibling_cap(
    evidence_client: TestClient, prior_count: int, expected_status: int,
) -> None:
    first_child = _install_large_operator_prefix_batch(prior_count)[0]
    if expected_status == 200:
        with db.get_conn() as conn:
            conn.execute(
                "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, "
                "created_at, payload_json) VALUES ('p1', ?, 'evidence.relation.supersedes', "
                "NULL, 'user:later', ?, '{}')",
                (first_child + 2, NOW),
            )
            conn.execute(
                "UPDATE projects SET event_seq = ? WHERE id = 'p1'",
                (first_child + 2,),
            )
    response = evidence_client.get(f"/projects/p1/evidence/events/{first_child}")
    assert response.status_code == expected_status
    if expected_status == 413:
        assert response.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"
    else:
        assert response.json()["event_seq"] == first_child


def test_execution_metadata_query_does_not_bulk_select_snapshot_text(reader_db) -> None:
    [event_seq] = _install_batch()
    traces: list[str] = []
    with db.get_conn() as conn:
        conn.set_trace_callback(traces.append)
        read_evidence_event(conn, "p1", event_seq)
    bulk_execution_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "from executions" in sql.lower()
        and "json_each" in sql.lower()
    ]
    assert bulk_execution_queries
    assert all("input_snapshot_json" not in sql for sql in bulk_execution_queries)
    snapshot_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "input_snapshot_json" in sql.lower()
    ]
    assert snapshot_queries
    assert all("execution_id =" in sql for sql in snapshot_queries)

    event_storage_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "from events" in sql.lower()
        and "payload_json_bytes" in sql.lower()
    ]
    assert event_storage_queries
    assert all(
        "case when payload_json is null then null" in sql
        and "length(cast(payload_json as blob)) <= 16384" in sql
        for sql in event_storage_queries
    )
    assert all(
        "case when reason is null then null" in sql
        and "length(cast(reason as blob)) <= 19" in sql
        and "case when revoked_at is null then null" in sql
        and "length(cast(revoked_at as blob)) <= 20" in sql
        for sql in bulk_execution_queries
    )
    terminal_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "from events" in sql.lower()
        and "execution_id in (select value from json_each" in sql.lower()
        and "decision.incomplete" in sql.lower()
    ]
    assert terminal_queries
    assert all(
        "execution_id is not null" in sql
        and "case when execution_id is null then null" in sql
        and "limit 2" in sql
        for sql in terminal_queries
    )


@pytest.mark.parametrize(
    ("storage", "revoked_sql"),
    [
        ("text", "'2026-01-01T00:00:00Z'"),
        ("blob_alias", "CAST('2026-01-01T00:00:00Z' AS BLOB)"),
        ("oversized_text", "CAST(zeroblob(21) AS TEXT)"),
        ("integer_alias", "1"),
    ],
)
def test_get_and_project_reject_non_null_revoked_model_execution_storage(
    evidence_client: TestClient, storage: str, revoked_sql: str,
) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        conn.execute(
            f"UPDATE executions SET revoked_at = {revoked_sql} WHERE execution_id = ?",
            (EXECUTION,),
        )

    response = evidence_client.get(f"/projects/p1/evidence/events/{event_seq}")

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    facts, steps = _project()
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


def test_oversized_event_and_execution_storage_use_sentinel_and_fail_closed(
    reader_db,
) -> None:
    [event_seq] = _install_batch()
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET reason = CAST(zeroblob(20) AS TEXT) "
            "WHERE execution_id = ?",
            (EXECUTION,),
        )
        stored = conn.execute(
            f"SELECT {evidence_module._EXECUTION_STORAGE_COLUMNS} FROM executions "
            "WHERE execution_id = ?",
            (EXECUTION,),
        ).fetchone()
        assert stored["reason_type"] == "text"
        assert stored["reason_bytes"] == 0
        with pytest.raises(Exception) as execution_caught:
            read_evidence_event(conn, "p1", event_seq)
        conn.execute(
            "UPDATE executions SET reason = 'decision.applied' WHERE execution_id = ?",
            (EXECUTION,),
        )
    assert (
        getattr(execution_caught.value, "detail", {}).get("code")
        == "INVALID_EVIDENCE_HISTORY"
    )

    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = CAST(zeroblob(16385) AS TEXT) "
            "WHERE project_id = 'p1' AND event_seq = ?",
            (event_seq,),
        )
        stored = conn.execute(
            f"SELECT {evidence_module._EVENT_STORAGE_COLUMNS} FROM events "
            "WHERE project_id = 'p1' AND event_seq = ?",
            (event_seq,),
        ).fetchone()
        assert stored["payload_json_type"] == "text"
        assert stored["payload_json_bytes"] == 0
        with pytest.raises(Exception) as event_caught:
            read_evidence_event(conn, "p1", event_seq)
    assert getattr(event_caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize(
    "event_type",
    ["evidence.condition.bound", "evidence.relation.supersedes"],
)
def test_oversized_evidence_event_seq_uses_bounded_read_path_projection(
    reader_db, event_type: str,
) -> None:
    _install_batch()
    traces: list[str] = []
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', ?, ?, NULL, 'user:corrupt', ?, '{}')",
            (b"x" * 17, event_type, NOW),
        )
        conn.set_trace_callback(traces.append)
        facts, steps = _project()
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"
    event_seq_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "from events" in sql.lower()
        and "event_seq_bytes" in sql.lower()
        and event_type in sql
    ]
    assert event_seq_queries
    assert all(
        "case when event_seq is null then null" in sql
        and "length(cast(event_seq as blob)) <= 16" in sql
        and "then cast(event_seq as blob) else 0 end as event_seq_bytes" in sql
        for sql in event_seq_queries
    )


@pytest.mark.parametrize(
    "column", ["knowledge_revision", "planning_revision", "event_seq"]
)
def test_oversized_project_ceiling_uses_bounded_read_path_projection(
    reader_db, column: str,
) -> None:
    [event_seq] = _install_batch()
    traces: list[str] = []
    with db.get_conn() as conn:
        conn.execute(f"UPDATE projects SET {column} = ? WHERE id = 'p1'", (b"x" * 17,))
        conn.set_trace_callback(traces.append)
        with pytest.raises(Exception) as caught:
            read_evidence_event(conn, "p1", event_seq)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"
    project_queries = [
        sql.lower() for sql in traces
        if sql.lstrip().lower().startswith("select")
        and "from projects where id" in sql.lower()
        and "knowledge_revision_bytes" in sql.lower()
    ]
    assert project_queries
    assert all(
        f"case when {name} is null then null" in sql
        and f"length(cast({name} as blob)) <= 16" in sql
        and f"then cast({name} as blob) else 0 end as {name}_bytes" in sql
        for sql in project_queries
        for name in ("project_epoch", "knowledge_revision", "planning_revision")
    )
    assert all(
        "case when event_seq is null then null" in sql
        and "length(cast(event_seq as blob)) <= 19" in sql
        and "then cast(event_seq as blob) else 0 end as event_seq_bytes" in sql
        for sql in project_queries
    )


def test_storage_sentinel_decoder_error_is_origin_neutral() -> None:
    with pytest.raises(
        evidence_module._EvidenceStorageDecodingError,
        match="invalid stored text column: reason",
    ):
        evidence_module._stored_text(
            {"reason_type": "text", "reason_bytes": 0}, "reason"
        )


def test_multiple_batches_prefix_reads_decode_each_model_row_once(
    reader_db, monkeypatch
) -> None:
    first_batch = _install_batch(count=2)
    second_batch = _append_batch(count=2)
    child_decodes = 0
    parent_decodes = 0
    original_child_decoder = evidence_module._decode_model_event
    original_parent_decoder = evidence_module._decode_model_parent_storage

    def count_child(*args, **kwargs):
        nonlocal child_decodes
        child_decodes += 1
        return original_child_decoder(*args, **kwargs)

    def count_parent(*args, **kwargs):
        nonlocal parent_decodes
        parent_decodes += 1
        return original_parent_decoder(*args, **kwargs)

    monkeypatch.setattr(evidence_module, "_decode_model_event", count_child)
    monkeypatch.setattr(evidence_module, "_decode_model_parent_storage", count_parent)
    traces: list[str] = []
    with db.get_conn() as conn:
        conn.set_trace_callback(traces.append)
        first = read_evidence_event(conn, "p1", first_batch[0])
    assert first.event_seq == first_batch[0]
    assert child_decodes == len(first_batch)
    assert parent_decodes == 1
    first_model_selects = [
        sql for sql in traces
        if sql.lstrip().upper().startswith("SELECT")
        and not (
            sql.lstrip().upper().startswith("SELECT 1 FROM EVENTS")
            and "EXECUTION_ID IS NOT NULL" in sql.upper()
        )
        and "evidence.relation.model_conflict_candidate" in sql
    ]
    assert len(first_model_selects) == 4

    child_decodes = 0
    parent_decodes = 0
    traces.clear()
    with db.get_conn() as conn:
        conn.set_trace_callback(traces.append)
        second = read_evidence_event(conn, "p1", second_batch[0])
    assert second.event_seq == second_batch[0]
    assert child_decodes == len(first_batch) + len(second_batch)
    assert parent_decodes == 2
    second_model_selects = [
        sql for sql in traces
        if sql.lstrip().upper().startswith("SELECT")
        and not (
            sql.lstrip().upper().startswith("SELECT 1 FROM EVENTS")
            and "EXECUTION_ID IS NOT NULL" in sql.upper()
        )
        and "evidence.relation.model_conflict_candidate" in sql
    ]
    assert len(second_model_selects) == 5

    child_decodes = 0
    parent_decodes = 0
    traces.clear()
    facts, steps = _project()
    with db.get_conn() as conn:
        conn.set_trace_callback(traces.append)
        view = build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert len(view.relations) == len(first_batch) + len(second_batch)
    assert child_decodes == len(first_batch) + len(second_batch)
    assert parent_decodes == 2
    projection_model_selects = [
        sql for sql in traces
        if sql.lstrip().upper().startswith("SELECT")
        and not (
            sql.lstrip().upper().startswith("SELECT 1 FROM EVENTS")
            and "EXECUTION_ID IS NOT NULL" in sql.upper()
        )
        and "evidence.relation.model_conflict_candidate" in sql
    ]
    assert len(projection_model_selects) == 4


@pytest.mark.parametrize(
    "corrupt",
    [
        "digest", "missing", "request", "key", "generation", "reference", "kpe",
        "owner", "parent", "basis", "model_source", "reordered", "sequence", "copied",
        "sibling_json", "duplicate_pair", "reverse_pairs", "duplicate_terminal",
        "oversize_snapshot", "invalid_utf8_snapshot", "child_revision",
    ],
)
def test_corrupt_or_incomplete_marked_batch_fails_closed_as_relation_history(
    reader_db, corrupt: str
) -> None:
    _install_batch(
        count=2 if corrupt in {
            "model_source", "reordered", "sibling_json", "duplicate_pair", "reverse_pairs"
        } else 1,
        corrupt=corrupt,
    )
    facts, steps = _project()
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            build_evidence_view(conn, "p1", facts=facts, steps=steps)
    assert getattr(caught.value, "detail", {}).get("code") == "INVALID_EVIDENCE_HISTORY"
