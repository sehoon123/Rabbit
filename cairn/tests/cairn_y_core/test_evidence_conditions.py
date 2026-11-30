from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
import pytest
import rfc8785

from cairn.server import db
from cairn.server import evidence as evidence_service
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.app import app as production_app
from cairn.server.automation import _parse_stored_snapshot, build_decision_snapshot
from cairn.server.commands import canonical_json_bytes, canonical_request_hash
from cairn.server.middleware.auth import require_auth
from cairn.server.models import (
    AdvanceConditionTransition,
    BindConditionTransition,
    EvidenceFactAssessment,
    EvidenceViewV2,
    Fact,
    MAX_EVIDENCE_CONDITION_HISTORY_BYTES,
    MAX_EVIDENCE_CONDITION_TRANSITIONS,
    MAX_EVIDENCE_RELATION_EVENTS,
    PlanDeltaRequest,
    ProjectDetail,
    RetractConditionTransition,
    _condition_assessment,
    _reduce_condition_history,
)
from cairn.server.routers import evidence as evidence_router
from cairn.server.routers import projects as projects_router
from cairn.server.routers.auth import SESSION_COOKIE_NAME
from cairn.server.services import build_project_detail
from cairn.dispatcher.decision_context import (
    build_decision_context,
    format_decision_context_yaml,
)
from cairn.dispatcher.protocol.client import DecisionIdentity


def _format_decision_context(detail: ProjectDetail) -> str:
    snapshot_bytes = detail.model_dump_json(by_alias=True).encode()
    identity = DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000002",
        project_epoch=detail.project.project_epoch,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=0,
        planning_revision=0,
        event_seq=0,
        snapshot_sha256=hashlib.sha256(snapshot_bytes).hexdigest(),
    )
    return format_decision_context_yaml(build_decision_context(
        snapshot_bytes,
        identity,
        project_id=detail.project.id,
        project_created_at=detail.project.created_at,
    ))


@pytest.fixture
def evidence_api(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "evidence.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    now = "2026-01-01T00:00:00Z"
    expires = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO users (id, username, username_lower, password_hash, created_at) "
            "VALUES ('u1', 'operator', 'operator', 'unused', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO sessions (token, user_id, created_at, expires_at) "
            "VALUES ('operator-session', 'u1', ?, ?)",
            (now, expires),
        )
        conn.executemany(
            "INSERT INTO projects (id, title, status, bootstrap_enabled, created_at, protocol_mode, "
            "project_epoch, decide_generation, knowledge_revision, planning_revision, "
            "acknowledged_knowledge_revision, event_seq, acknowledged_decision_event_seq) "
            "VALUES (?, ?, 'active', 1, ?, 'strict_v1', 0, 0, 0, 0, 0, 0, 0)",
            [("p1", "one", now), ("p2", "two", now)],
        )
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) VALUES (?, ?, ?, 'observation', ?)",
            [
                ("f1", "p1", "first", now),
                ("f2", "p1", "second", now),
                ("f1", "p2", "other project", now),
            ],
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g1', 'p1', 'goal', 'active', 0, ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO steps (id, project_id, description, goal_id, creator, created_at) "
            "VALUES ('s1', 'p1', 'step', 'g1', 'model', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES ('s1', 'p1', 'f1')"
        )
        conn.execute(
            "INSERT INTO executions (execution_id, project_id, kind, step_id, worker, owner_actor, "
            "project_epoch, generation, status, cleanup_confirmed) "
            "VALUES ('exec-history', 'p1', 'execute', 's1', 'worker', 'service:dispatcher', "
            "0, 0, 'succeeded', 0)"
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, kind, media_type, byte_length, sha256, "
            "content, redaction, created_at) VALUES ('a1', 'p1', 'diagnostic', 'text/plain', 4, "
            "'9f64a747e1b97f131fabb6b447296c9b6f0201e79fb3c5356e6c77e89b6a806a', X'01020304', "
            "'none', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO fact_artifacts (project_id, fact_id, artifact_id) VALUES ('p1', 'f1', 'a1')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', 'f2', 'f1')"
        )

    test_app = FastAPI()
    test_app.include_router(evidence_router.router, dependencies=[Depends(require_auth)])
    operator = TestClient(test_app, base_url="https://testserver")
    operator.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    internal = TestClient(
        test_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    )
    anonymous = TestClient(test_app, base_url="https://testserver")
    try:
        yield operator, internal, anonymous
    finally:
        operator.close()
        internal.close()
        anonymous.close()


def _bind(
    client: TestClient,
    *,
    project: str = "p1",
    fact: str = "f1",
    key: str = "bind",
    expected_assertion_event_seq=None,
    label: str | None = "configuration one",
    ref: dict | None = None,
    epoch: int = 0,
    reason: str = "operator recorded the observation condition",
):
    body = {
        "command": "bind",
        "expected_project_epoch": epoch,
        "reason": reason,
        "fact_id": fact,
        "expected_assertion_event_seq": expected_assertion_event_seq,
        "new_scope_label": label,
        "condition_ref": ref,
    }
    return client.post(
        f"/projects/{project}/evidence/commands",
        headers={"Idempotency-Key": key},
        json=body,
    )


def _advance(client: TestClient, scope_id: str, generation: int, *, key="advance", project="p1"):
    return client.post(
        f"/projects/{project}/evidence/commands",
        headers={"Idempotency-Key": key},
        json={
            "command": "advance",
            "expected_project_epoch": 0,
            "reason": "the configuration changed",
            "scope_id": scope_id,
            "expected_generation": generation,
        },
    )


def _retract(client: TestClient, event_seq: int, *, key="retract", fact="f1"):
    return client.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": key},
        json={
            "command": "retract",
            "expected_project_epoch": 0,
            "reason": "the prior association was incorrect",
            "fact_id": fact,
            "expected_assertion_event_seq": event_seq,
        },
    )


def _relation(
    client: TestClient,
    command: str,
    *,
    key: str,
    project: str = "p1",
    facts: tuple[str, str] = ("f1", "f2"),
    support: dict | None = None,
    candidate_event_seq: int | None = None,
    epoch: int = 0,
):
    body: dict = {
        "command": command,
        "expected_project_epoch": epoch,
        "reason": f"operator {command}",
        "evidence_ref": support or {"kind": "fact", "fact_id": "f1"},
    }
    if command in {"conflict_candidate", "confirm_conflict"}:
        body["fact_ids"] = list(facts)
        if command == "confirm_conflict":
            body["candidate_event_seq"] = candidate_event_seq
    else:
        body["replaced_fact_id"], body["replacement_fact_id"] = facts
    return client.post(
        f"/projects/{project}/evidence/commands",
        headers={"Idempotency-Key": key},
        json=body,
    )


def _rewrite_relation_payload(conn, event_seq: int, **changes) -> dict:
    payload = json.loads(conn.execute(
        "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = ?",
        (event_seq,),
    ).fetchone()[0])
    payload.update(changes)
    request_body = {
        key: payload[key]
        for key in (
            "command", "expected_project_epoch", "reason", "evidence_ref",
            "fact_ids", "candidate_event_seq", "replaced_fact_id", "replacement_fact_id",
        )
        if key in payload
    }
    payload["request_hash"] = canonical_request_hash(
        method="POST",
        path="/projects/p1/evidence/commands",
        body=request_body,
        identity=None,
        expected_planning_revision=None,
        expected_project_epoch=payload["expected_project_epoch"],
    )
    conn.execute(
        "UPDATE events SET payload_json = ? WHERE project_id = 'p1' AND event_seq = ?",
        (json.dumps(payload, separators=(",", ":"), sort_keys=True), event_seq),
    )
    return payload


def _rewrite_receipt_metadata(conn, submission_key: str, **changes) -> None:
    stored = conn.execute(
        "SELECT response_meta_json FROM receipts WHERE scope_key = 'project:p1' "
        "AND actor_id = 'user:u1' AND submission_key = ?",
        (submission_key,),
    ).fetchone()[0]
    metadata = json.loads(stored)
    metadata.update(changes)
    conn.execute(
        "UPDATE receipts SET response_meta_json = ? WHERE scope_key = 'project:p1' "
        "AND actor_id = 'user:u1' AND submission_key = ?",
        (json.dumps(metadata, separators=(",", ":"), sort_keys=True), submission_key),
    )


def _counts_and_revisions(project="p1"):
    with db.get_conn() as conn:
        revisions = tuple(
            conn.execute(
                "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = ?",
                (project,),
            ).fetchone()
        )
        counts = tuple(
            conn.execute(f"SELECT COUNT(*) FROM {table} WHERE project_id = ?", (project,)).fetchone()[0]
            for table in (
                "events",
                "receipts",
                "evidence_condition_versions",
                "fact_condition_assertions",
            )
        )
    return revisions, counts


def _resolve_openapi_ref(document: dict, reference: str) -> dict:
    assert reference.startswith("#/")
    value = document
    for member in reference[2:].split("/"):
        value = value[member]
    return value


def _history_ref(scope: str = "0", generation: int = 1) -> dict:
    return {"scope_id": f"ecs_{scope * 32}", "generation": generation}


def _history_creation(*, event_seq: int = 1, fact_id: str = "f1", scope: str = "0"):
    return BindConditionTransition(
        command="bind",
        event_seq=event_seq,
        fact_id=fact_id,
        condition_ref=_history_ref(scope),
        creates_scope=True,
        expected_assertion_event_seq=None,
    )


def test_condition_history_reducer_rejects_missing_assertion_predecessor() -> None:
    events = [
        _history_creation(),
        BindConditionTransition(
            command="bind",
            event_seq=2,
            fact_id="f1",
            condition_ref=_history_ref("1"),
            creates_scope=True,
            expected_assertion_event_seq=None,
        ),
    ]
    with pytest.raises(ValueError, match="assertion predecessor"):
        _reduce_condition_history(events, fact_ids={"f1"})


def test_condition_history_reducer_rejects_duplicate_scope_creation_owner() -> None:
    events = [
        _history_creation(),
        BindConditionTransition(
            command="bind",
            event_seq=2,
            fact_id="f2",
            condition_ref=_history_ref(),
            creates_scope=True,
            expected_assertion_event_seq=None,
        ),
    ]
    with pytest.raises(ValueError, match="created exactly once"):
        _reduce_condition_history(events, fact_ids={"f1", "f2"})


def test_condition_history_reducer_rejects_skipped_advance() -> None:
    with pytest.raises(ValueError, match="contiguous next generation"):
        _reduce_condition_history(
            [
                _history_creation(),
                AdvanceConditionTransition(
                    command="advance",
                    event_seq=2,
                    condition_ref=_history_ref(generation=3),
                ),
            ],
            fact_ids={"f1"},
        )


def test_condition_history_reducer_rejects_noop_bind() -> None:
    with pytest.raises(ValueError, match="must change"):
        _reduce_condition_history(
            [
                _history_creation(),
                BindConditionTransition(
                    command="bind",
                    event_seq=2,
                    fact_id="f1",
                    condition_ref=_history_ref(),
                    creates_scope=False,
                    expected_assertion_event_seq=1,
                ),
            ],
            fact_ids={"f1"},
        )


def test_condition_history_reducer_rejects_double_retract() -> None:
    with pytest.raises(ValueError, match="exact prior live bind"):
        _reduce_condition_history(
            [
                _history_creation(),
                RetractConditionTransition(
                    command="retract",
                    event_seq=2,
                    fact_id="f1",
                    expected_assertion_event_seq=1,
                ),
                RetractConditionTransition(
                    command="retract",
                    event_seq=3,
                    fact_id="f1",
                    expected_assertion_event_seq=2,
                ),
            ],
            fact_ids={"f1"},
        )


def test_condition_history_reducer_accepts_older_version_bind() -> None:
    state = _reduce_condition_history(
        [
            _history_creation(),
            AdvanceConditionTransition(
                command="advance",
                event_seq=2,
                condition_ref=_history_ref(generation=2),
            ),
            BindConditionTransition(
                command="bind",
                event_seq=3,
                fact_id="f2",
                condition_ref=_history_ref(),
                creates_scope=False,
                expected_assertion_event_seq=None,
            ),
        ],
        fact_ids={"f1", "f2"},
    )
    assessment = _condition_assessment(state, "f2")
    assert assessment.reason == "bound_generation_stale"
    assert assessment.bound_ref.generation == 1
    assert assessment.current_ref.generation == 2


def test_condition_history_reducer_accepts_sparse_huge_event_sequences() -> None:
    maximum = 2**53 - 1
    state = _reduce_condition_history(
        [
            _history_creation(),
            AdvanceConditionTransition(
                command="advance",
                event_seq=maximum,
                condition_ref=_history_ref(generation=2),
            ),
        ],
        fact_ids={"f1"},
    )
    assert state.heads_by_scope[_history_ref()["scope_id"]].event_seq == maximum


def test_relation_v2_e1_e10_history_round_trips_and_rejects_explicit_mutations(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'third', 'observation', '2026-01-01T00:00:00Z')"
        )

    scope_b = _bind(operator, fact="f3", key="e1-create-b")
    scope_a = _bind(operator, fact="f1", key="e2-create-a")
    assert scope_b.status_code == scope_a.status_code == 200
    ref_b = scope_b.json()["condition_ref"]
    ref_a = scope_a.json()["condition_ref"]
    assert _advance(operator, ref_a["scope_id"], 1, key="e3-advance-a").status_code == 200
    assert _advance(operator, ref_b["scope_id"], 1, key="e4-advance-b").status_code == 200
    assert _bind(
        operator,
        fact="f2",
        key="e5-bind-older-a1",
        label=None,
        ref=ref_a,
    ).status_code == 200
    assert _bind(
        operator,
        fact="f3",
        key="e6-rebind-b2",
        expected_assertion_event_seq=1,
        label=None,
        ref={"scope_id": ref_b["scope_id"], "generation": 2},
    ).status_code == 200
    assert _advance(operator, ref_a["scope_id"], 2, key="e7-advance-a").status_code == 200
    assert _retract(operator, 6, key="e8-retract-f3", fact="f3").status_code == 200
    assert _bind(
        operator,
        fact="f1",
        key="e9-rebind-a3",
        expected_assertion_event_seq=2,
        label=None,
        ref={"scope_id": ref_a["scope_id"], "generation": 3},
    ).status_code == 200
    relation = _relation(operator, "conflict_candidate", key="e10-first-relation")
    assert relation.status_code == 200, relation.text
    assert relation.json()["event_seq"] == 10

    with db.get_conn() as conn:
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        detail = build_project_detail(conn, "p1")
        normal_bytes = canonical_json_bytes(
            detail.model_dump(mode="json", by_alias=True)
        )
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reversed_detail = build_project_detail(conn, "p1")
        reversed_bytes = canonical_json_bytes(
            reversed_detail.model_dump(mode="json", by_alias=True)
        )
    assert reversed_bytes == normal_bytes
    wire = detail.evidence.model_dump(mode="json")
    assert [row["event_seq"] for row in wire["condition_history"]] == list(range(1, 10))
    EvidenceViewV2.model_validate(wire, strict=True)

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    ) as client:
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "e1-e10-claim"},
            json={"worker": "planner", "trigger": "evidence"},
        )
        assert claim.status_code == 200, claim.text
        claim_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot = client.get(
            f"/projects/p1/decisions/{claim_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=claim_headers,
        )
    assert snapshot.status_code == 200
    parsed_snapshot = ProjectDetail.model_validate_json(snapshot.content, strict=True)
    assert parsed_snapshot.evidence == detail.evidence
    assert canonical_json_bytes(
        parsed_snapshot.model_dump(mode="json", by_alias=True)
    ) == snapshot.content == normal_bytes

    forward_generation_bind = copy.deepcopy(wire)
    forward_generation_bind["condition_history"][4]["condition_ref"][
        "generation"
    ] = 3
    with pytest.raises(ValueError, match="version does not exist yet"):
        EvidenceViewV2.model_validate(forward_generation_bind, strict=True)

    condition_relation_collision = copy.deepcopy(wire)
    condition_relation_collision["relations"][0]["audit"]["event_seq"] = 6
    with pytest.raises(ValueError, match="collides with a condition transition"):
        EvidenceViewV2.model_validate(condition_relation_collision, strict=True)


def test_session_operator_only_and_no_body_actor_authority(evidence_api) -> None:
    operator, internal, anonymous = evidence_api
    document = production_app.openapi()
    request_schema = document["paths"][
        "/projects/{project_id}/evidence/commands"
    ]["post"]["requestBody"]["content"]["application/json"]["schema"]
    assert request_schema["discriminator"]["propertyName"] == "command"
    assert len(request_schema["oneOf"]) == 6
    assert "relations" not in PlanDeltaRequest.model_fields
    pending = [request_schema]
    resolved: set[str] = set()
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            reference = value.get("$ref")
            if reference is not None and reference not in resolved:
                resolved.add(reference)
                pending.append(_resolve_openapi_ref(document, reference))
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    for reference in request_schema["discriminator"]["mapping"].values():
        assert _resolve_openapi_ref(document, reference)
    assert any(reference.endswith("/ConditionRef") for reference in resolved)
    assert not inspect.iscoroutinefunction(evidence_router.submit_evidence_command)
    assert _bind(anonymous).status_code == 401
    assert _bind(internal).status_code == 403
    forged = _bind(operator, key="forged")
    assert forged.status_code == 200
    body = {
        "command": "advance",
        "expected_project_epoch": 0,
        "reason": "changed",
        "scope_id": forged.json()["condition_ref"]["scope_id"],
        "expected_generation": 1,
        "actor_id": "service:dispatcher",
    }
    assert operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "body-actor"},
        json=body,
    ).status_code == 422
    with db.get_conn() as conn:
        actor = conn.execute(
            "SELECT actor_id FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0]
    assert actor == "user:u1"


def test_relation_commands_canonicalize_replay_validate_and_project_v2(evidence_api) -> None:
    operator, internal, anonymous = evidence_api
    before = _counts_and_revisions()
    assert _relation(anonymous, "conflict_candidate", key="anonymous").status_code == 401
    assert _relation(internal, "conflict_candidate", key="internal").status_code == 403

    candidate = _relation(
        operator,
        "conflict_candidate",
        key="candidate",
        facts=("f2", "f1"),
        support={"kind": "artifact", "artifact_id": "a1"},
    )
    assert candidate.status_code == 200, candidate.text
    assert candidate.json()["fact_ids"] == ["f1", "f2"]
    replay = _relation(
        operator,
        "conflict_candidate",
        key="candidate",
        facts=("f1", "f2"),
        support={"kind": "artifact", "artifact_id": "a1"},
    )
    assert replay.status_code == 200
    assert replay.json() == candidate.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    confirmed = _relation(
        operator,
        "confirm_conflict",
        key="confirm",
        candidate_event_seq=candidate.json()["event_seq"],
    )
    assert confirmed.status_code == 200, confirmed.text
    superseded = _relation(operator, "supersedes", key="supersede")
    assert superseded.status_code == 200, superseded.text
    late_replay = _relation(
        operator,
        "conflict_candidate",
        key="candidate",
        facts=("f2", "f1"),
        support={"kind": "artifact", "artifact_id": "a1"},
    )
    assert late_replay.status_code == 200
    assert late_replay.json() == candidate.json()
    assert late_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _counts_and_revisions() == ((3, 3, 3), (3, 3, 0, 0))
    assert before == ((0, 0, 0), (0, 0, 0, 0))

    duplicate = _relation(operator, "supersedes", key="supersede-fresh")
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["code"] == "RELATION_EXISTS"
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET project_epoch = 1 WHERE id = 'p1'")
        detail = build_project_detail(conn, "p1")
    evidence = detail.model_dump(mode="json")["evidence"]
    assert evidence["policy"] == "rabbit:evidence-current-use:v2"
    assert [row["command"] for row in evidence["relations"]] == [
        "conflict_candidate", "confirm_conflict", "supersedes"
    ]
    assessments = {row["fact_id"]: row for row in evidence["fact_assessments"]}
    assert assessments["f1"]["status"] == "superseded"
    assert assessments["f1"]["reason_codes"] == [
        "superseded", "confirmed_conflict", "conflict_candidate", "condition_never_bound"
    ]
    assert assessments["f2"]["status"] == "conflicted"


def test_diagnostic_trace_cannot_authorize_operator_evidence_relation(evidence_api) -> None:
    operator, _, _ = evidence_api
    content = b"diagnostic-only"
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO artifacts "
            "(artifact_id, project_id, kind, media_type, byte_length, sha256, content, "
            "redaction, created_at) VALUES (?, 'p1', 'diagnostic', ?, ?, ?, ?, "
            "'credentials_removed', '2026-01-01T00:00:00Z')",
            (
                "art_trace_diagnostic",
                EXECUTION_TRACE_MEDIA_TYPE,
                len(content),
                hashlib.sha256(content).hexdigest(),
                content,
            ),
        )
    before = _counts_and_revisions()

    response = _relation(
        operator,
        "conflict_candidate",
        key="diagnostic-trace-support",
        support={"kind": "artifact", "artifact_id": "art_trace_diagnostic"},
    )

    assert response.status_code == 404
    assert _counts_and_revisions() == before


def test_relation_v2_parser_rejects_condition_head_order_linkage_and_missing_replacement(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, fact="f1", key="head-one").status_code == 200
    assert _bind(operator, fact="f2", key="head-two").status_code == 200
    assert _relation(operator, "supersedes", key="parser-edge").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    reversed_heads = dict(view)
    reversed_heads["condition_heads"] = list(reversed(view["condition_heads"]))
    with pytest.raises(ValueError, match="condition heads must be unique and sorted"):
        EvidenceViewV2.model_validate(reversed_heads, strict=True)

    duplicate_heads = dict(view)
    duplicate_heads["condition_heads"] = [
        view["condition_heads"][0], view["condition_heads"][0]
    ]
    with pytest.raises(ValueError, match="condition heads must be unique and sorted"):
        EvidenceViewV2.model_validate(duplicate_heads, strict=True)

    f2_assessment = next(
        row for row in view["fact_assessments"] if row["fact_id"] == "f2"
    )
    f2_scope = f2_assessment["current_ref"]["scope_id"]
    missing_head = copy.deepcopy(view)
    missing_head["condition_heads"] = [
        row
        for row in missing_head["condition_heads"]
        if row["condition_ref"]["scope_id"] != f2_scope
    ]
    with pytest.raises(ValueError, match="condition heads do not match condition history"):
        EvidenceViewV2.model_validate(missing_head, strict=True)

    mismatched_head = copy.deepcopy(view)
    f2_head = next(
        row
        for row in mismatched_head["condition_heads"]
        if row["condition_ref"]["scope_id"] == f2_scope
    )
    f2_head["condition_ref"]["generation"] += 1
    f2_head["version_event"]["event_type"] = "evidence.condition.advanced"
    with pytest.raises(ValueError, match="condition head does not match condition history"):
        EvidenceViewV2.model_validate(mismatched_head, strict=True)

    missing_replacement = dict(view)
    missing_replacement["fact_assessments"] = [
        row for row in view["fact_assessments"] if row["fact_id"] != "f2"
    ]
    with pytest.raises(ValueError, match="unknown Fact"):
        EvidenceViewV2.model_validate(missing_replacement, strict=True)

    shared_head_assertion_events = {
        row["version_event"]["event_seq"] for row in view["condition_heads"]
    } & {
        row["assertion_event"]["event_seq"]
        for row in view["fact_assessments"]
        if row["assertion_event"] is not None
    }
    assert len(shared_head_assertion_events) == 2
    EvidenceViewV2.model_validate(view, strict=True)

    swapped_bind_origins = copy.deepcopy(view)
    bound_assessments = [
        row
        for row in swapped_bind_origins["fact_assessments"]
        if row["assertion_event"] is not None
    ]
    bound_assessments[0]["assertion_event"], bound_assessments[1]["assertion_event"] = (
        bound_assessments[1]["assertion_event"],
        bound_assessments[0]["assertion_event"],
    )
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(swapped_bind_origins, strict=True)

    duplicate_head_event = copy.deepcopy(view)
    duplicate_head_event["condition_heads"][1]["version_event"]["event_seq"] = (
        duplicate_head_event["condition_heads"][0]["version_event"]["event_seq"]
    )
    with pytest.raises(ValueError, match="condition head does not match condition history"):
        EvidenceViewV2.model_validate(duplicate_head_event, strict=True)

    duplicate_assertion_event = copy.deepcopy(view)
    assertion_rows = [
        row
        for row in duplicate_assertion_event["fact_assessments"]
        if row["assertion_event"] is not None
    ]
    assertion_rows[1]["assertion_event"]["event_seq"] = assertion_rows[0][
        "assertion_event"
    ]["event_seq"]
    with pytest.raises(ValueError, match="condition assessment does not match condition history"):
        EvidenceViewV2.model_validate(duplicate_assertion_event, strict=True)

    colliding_relation_event = copy.deepcopy(view)
    colliding_relation_event["relations"][0]["audit"]["event_seq"] = view[
        "condition_heads"
    ][0]["version_event"]["event_seq"]
    with pytest.raises(ValueError, match="relation audit collides with a condition transition"):
        EvidenceViewV2.model_validate(colliding_relation_event, strict=True)


@pytest.mark.parametrize(
    ("scope_label", "message"),
    [
        (" ", "scope label must not be blank"),
        ("é" * 129, "scope label exceeds 256 UTF-8 bytes"),
    ],
)
def test_relation_v2_parser_rejects_invalid_condition_head_scope_label(
    evidence_api, scope_label, message,
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="head-label-bind").status_code == 200
    assert _relation(operator, "supersedes", key="head-label-relation").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    invalid = copy.deepcopy(view)
    invalid["condition_heads"][0]["scope_label"] = scope_label
    with pytest.raises(ValueError, match=message):
        EvidenceViewV2.model_validate(invalid, strict=True)


def test_relation_v2_parser_accepts_condition_head_scope_label_at_utf8_byte_limit(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="head-label-limit-bind").status_code == 200
    assert _relation(
        operator, "supersedes", key="head-label-limit-relation"
    ).status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    view["condition_heads"][0]["scope_label"] = "é" * 128
    parsed = EvidenceViewV2.model_validate(view, strict=True)
    assert parsed.condition_heads[0].scope_label == "é" * 128


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("actor_id", "worker:planner", "actor_id must use the user: prefix"),
        ("created_at", "", "created_at must be a canonical UTC timestamp"),
        (
            "created_at",
            "2026-01-01T00:00:00+00:00",
            "created_at must be a canonical UTC timestamp",
        ),
        ("actor_id", "user:" + "é" * 126, "actor_id exceeds 256 UTF-8 bytes"),
    ],
)
def test_relation_v2_parser_rejects_invalid_shared_condition_audit(
    evidence_api, field, value, message,
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key=f"shared-audit-{field}-{len(value)}").status_code == 200
    assert _relation(
        operator,
        "supersedes",
        key=f"shared-audit-relation-{field}-{len(value)}",
    ).status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessment = next(
        row for row in view["fact_assessments"] if row["fact_id"] == "f1"
    )
    head = next(
        row
        for row in view["condition_heads"]
        if row["condition_ref"] == assessment["bound_ref"]
    )
    assert head["version_event"] == assessment["assertion_event"]
    EvidenceViewV2.model_validate(view, strict=True)

    invalid = copy.deepcopy(view)
    invalid_assessment = next(
        row for row in invalid["fact_assessments"] if row["fact_id"] == "f1"
    )
    invalid_head = next(
        row
        for row in invalid["condition_heads"]
        if row["condition_ref"] == invalid_assessment["bound_ref"]
    )
    invalid_head["version_event"][field] = value
    invalid_assessment["assertion_event"][field] = value
    with pytest.raises(ValueError, match=message):
        EvidenceViewV2.model_validate(invalid, strict=True)


def test_relation_v2_exact_current_binding_cannot_predate_head_creation(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="origin-order-bind").status_code == 200
    assert _relation(operator, "supersedes", key="origin-order-relation").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessment = next(
        row for row in view["fact_assessments"] if row["fact_id"] == "f1"
    )
    head = next(
        row
        for row in view["condition_heads"]
        if row["condition_ref"] == assessment["current_ref"]
    )
    assert head["version_event"]["event_seq"] == assessment["assertion_event"]["event_seq"]
    EvidenceViewV2.model_validate(view, strict=True)

    earlier_head = copy.deepcopy(view)
    earlier_assessment = next(
        row for row in earlier_head["fact_assessments"] if row["fact_id"] == "f1"
    )
    earlier_assessment["reason_codes"][-1] = "condition_retracted"
    earlier_assessment["assertion_event"]["event_seq"] = 98
    earlier_assessment["assertion_event"]["event_type"] = "evidence.condition.retracted"
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(earlier_head, strict=True)

    stale = copy.deepcopy(view)
    stale_assessment = next(
        row for row in stale["fact_assessments"] if row["fact_id"] == "f1"
    )
    stale_head = stale["condition_heads"][0]
    stale_head["condition_ref"]["generation"] = 2
    stale_head["version_event"]["event_seq"] = 99
    stale_head["version_event"]["event_type"] = "evidence.condition.advanced"
    stale_assessment["current_ref"]["generation"] = 2
    stale_assessment["reason_codes"][-1] = "bound_generation_stale"
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(stale, strict=True)

    impossible = copy.deepcopy(view)
    impossible["condition_heads"][0]["version_event"]["event_seq"] = 99
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(impossible, strict=True)


def test_relation_v2_parser_requires_fact_support_assessment_but_not_artifact_membership(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    assert _relation(operator, "conflict_candidate", key="support-parser").status_code == 200
    with db.get_conn() as conn:
        detail = build_project_detail(conn, "p1").model_dump(mode="json", by_alias=True)
    view = detail["evidence"]

    missing_fact = copy.deepcopy(view)
    missing_fact["relations"][0]["evidence_ref"] = {
        "kind": "fact", "fact_id": "missing"
    }
    with pytest.raises(ValueError, match="Fact support is missing"):
        EvidenceViewV2.model_validate(missing_fact, strict=True)

    phantom_endpoint_detail = copy.deepcopy(detail)
    phantom_endpoint_detail["facts"] = [
        fact for fact in phantom_endpoint_detail["facts"] if fact["id"] != "f2"
    ]
    with pytest.raises(ValueError, match="endpoint is missing from ProjectDetail facts"):
        ProjectDetail.model_validate(phantom_endpoint_detail, strict=True)

    phantom_support_view = copy.deepcopy(view)
    phantom_support_view["relations"][0]["evidence_ref"] = {
        "kind": "fact", "fact_id": "phantom-support"
    }
    phantom_support_view["fact_assessments"].append({
        "fact_id": "phantom-support",
        "status": "condition_unrecorded",
        "reason_codes": ["condition_never_bound"],
        "bound_ref": None,
        "current_ref": None,
        "assertion_event": None,
        "review": None,
    })
    phantom_support_view["fact_assessments"].sort(key=lambda row: row["fact_id"])
    EvidenceViewV2.model_validate(phantom_support_view, strict=True)
    phantom_support_detail = copy.deepcopy(detail)
    phantom_support_detail["evidence"] = phantom_support_view
    with pytest.raises(ValueError, match="Fact support is missing from ProjectDetail facts"):
        ProjectDetail.model_validate(phantom_support_detail, strict=True)

    artifact_supported = copy.deepcopy(view)
    artifact_supported["relations"][0]["evidence_ref"] = {
        "kind": "artifact", "artifact_id": "a1"
    }
    EvidenceViewV2.model_validate(artifact_supported, strict=True)
    artifact_supported_detail = copy.deepcopy(detail)
    artifact_supported_detail["evidence"] = artifact_supported
    ProjectDetail.model_validate(artifact_supported_detail, strict=True)


@pytest.mark.parametrize(
    "corruption",
    ["missing-never-bound-assessment", "missing-never-bound-graph-fact"],
)
def test_relation_v2_project_detail_requires_exact_fact_assessment_set(
    evidence_api, corruption,
) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'unrelated', 'observation', '2026-01-01T00:00:00Z')"
        )
    assert _relation(
        operator,
        "conflict_candidate",
        key=f"exact-assessment-set-{corruption}",
    ).status_code == 200
    with db.get_conn() as conn:
        detail = build_project_detail(conn, "p1").model_dump(mode="json", by_alias=True)

    assessment = next(
        row for row in detail["evidence"]["fact_assessments"] if row["fact_id"] == "f3"
    )
    assert assessment["reason_codes"] == ["condition_never_bound"]
    ProjectDetail.model_validate(detail, strict=True)

    if corruption == "missing-never-bound-assessment":
        detail["evidence"]["fact_assessments"] = [
            row
            for row in detail["evidence"]["fact_assessments"]
            if row["fact_id"] != "f3"
        ]
    else:
        detail["facts"] = [fact for fact in detail["facts"] if fact["id"] != "f3"]

    with pytest.raises(ValueError, match="Fact assessments must exactly match ProjectDetail facts"):
        ProjectDetail.model_validate(detail, strict=True)


def test_relation_v2_retraction_generation_order_is_v2_only(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="retraction-order-bind")
    ref = bound.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="retraction-order-advance").status_code == 200
    assert _retract(operator, bound.json()["event_seq"], key="retraction-order-retract").status_code == 200
    assert _relation(operator, "conflict_candidate", key="retraction-order-relation").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessment = next(row for row in view["fact_assessments"] if row["fact_id"] == "f1")
    assert assessment["bound_ref"]["generation"] == 1
    assert assessment["current_ref"]["generation"] == 2
    EvidenceViewV2.model_validate(view, strict=True)

    equal = copy.deepcopy(view)
    next(row for row in equal["fact_assessments"] if row["fact_id"] == "f1")[
        "bound_ref"
    ]["generation"] = 2
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(equal, strict=True)

    newer = copy.deepcopy(view)
    next(row for row in newer["fact_assessments"] if row["fact_id"] == "f1")[
        "bound_ref"
    ]["generation"] = 3
    with pytest.raises(ValueError, match="bound generation exceeds"):
        EvidenceViewV2.model_validate(newer, strict=True)

    EvidenceFactAssessment(
        fact_id="legacy",
        status="condition_unrecorded",
        reason_codes=["condition_retracted"],
        bound_ref={"scope_id": ref["scope_id"], "generation": 3},
        current_ref={"scope_id": ref["scope_id"], "generation": 2},
        assertion_event={
            "event_seq": 1,
            "event_type": "evidence.condition.retracted",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        },
    )


def test_relation_v2_generation_one_creation_can_bind_before_retraction(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="generation-one-retraction-bind")
    ref = bound.json()["condition_ref"]
    assert _bind(
        operator,
        fact="f2",
        key="generation-one-second-fact-bind",
        label=None,
        ref=ref,
    ).status_code == 200
    assert _retract(
        operator,
        bound.json()["event_seq"],
        key="generation-one-retraction-retract",
    ).status_code == 200
    assert _relation(
        operator,
        "conflict_candidate",
        key="generation-one-retraction-relation",
    ).status_code == 200

    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessment = next(row for row in view["fact_assessments"] if row["fact_id"] == "f1")
    assert assessment["bound_ref"]["generation"] == 1
    assert assessment["current_ref"]["generation"] == 1
    EvidenceViewV2.model_validate(view, strict=True)

    mismatched_assertion = copy.deepcopy(view)
    other_assessment = next(
        row
        for row in mismatched_assertion["fact_assessments"]
        if row["fact_id"] == "f2"
    )
    other_assessment["assertion_event"] = copy.deepcopy(
        mismatched_assertion["condition_heads"][0]["version_event"]
    )
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(mismatched_assertion, strict=True)


@pytest.mark.parametrize(
    "relation_first",
    [False, True],
    ids=["first-relation-after-retractions", "relation-before-retractions"],
)
def test_relation_v2_shared_generation_one_retractions_follow_explicit_event_order(
    evidence_api, monkeypatch, relation_first,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    if relation_first:
        relation = _relation(
            operator,
            "conflict_candidate",
            key="shared-generation-relation-first",
        )
        assert relation.status_code == 200, relation.text
        assert relation.json()["event_seq"] == 1

    first = _bind(
        operator,
        fact="f2",
        key="shared-generation-first-bind",
    )
    assert first.status_code == 200, first.text
    ref = first.json()["condition_ref"]
    first_retraction = _retract(
        operator,
        first.json()["event_seq"],
        key="shared-generation-first-retraction",
        fact="f2",
    )
    assert first_retraction.status_code == 200, first_retraction.text
    second = _bind(
        operator,
        fact="f1",
        key="shared-generation-second-bind",
        label=None,
        ref=ref,
    )
    assert second.status_code == 200, second.text
    second_retraction = _retract(
        operator,
        second.json()["event_seq"],
        key="shared-generation-second-retraction",
        fact="f1",
    )
    assert second_retraction.status_code == 200, second_retraction.text

    if relation_first:
        assert [
            first.json()["event_seq"],
            first_retraction.json()["event_seq"],
            second.json()["event_seq"],
            second_retraction.json()["event_seq"],
        ] == [2, 3, 4, 5]
    else:
        assert [
            first.json()["event_seq"],
            first_retraction.json()["event_seq"],
            second.json()["event_seq"],
            second_retraction.json()["event_seq"],
        ] == [1, 2, 3, 4]
        relation = _relation(
            operator,
            "conflict_candidate",
            key="shared-generation-relation-last",
        )
        assert relation.status_code == 200, relation.text
        assert relation.json()["event_seq"] == 5

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": f"shared-generation-claim-{relation_first}"},
            json={"worker": "planner", "trigger": "evidence"},
        )
        assert detail.status_code == claim.status_code == 200
        claim_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot = client.get(
            f"/projects/p1/decisions/{claim_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=claim_headers,
        )
    assert snapshot.status_code == 200
    assert snapshot.json()["evidence"] == detail.json()["evidence"]
    assert snapshot.json()["evidence"]["condition_history"]
    with db.get_conn() as conn:
        model_detail = build_project_detail(conn, "p1")
    decision_yaml = _format_decision_context(model_detail)
    assert "relations:" in decision_yaml
    assert "condition_history" not in decision_yaml
    assessments = detail.json()["evidence"]["fact_assessments"]
    assert [row["fact_id"] for row in assessments] == ["f1", "f2"]
    assert all("condition_retracted" in row["reason_codes"] for row in assessments)


@pytest.mark.parametrize(
    "relation_first",
    [False, True],
    ids=["rebind-before-first-relation", "rebind-on-relation-aware-project"],
)
def test_same_condition_ref_can_rebind_after_retraction(
    evidence_api, relation_first,
) -> None:
    operator, _, _ = evidence_api
    if relation_first:
        relation = _relation(
            operator,
            "conflict_candidate",
            key="same-ref-rebind-relation-first",
        )
        assert relation.status_code == 200, relation.text

    bound = _bind(operator, key="same-ref-rebind-bound")
    assert bound.status_code == 200, bound.text
    condition_ref = bound.json()["condition_ref"]
    retracted = _retract(
        operator,
        bound.json()["assertion_event_seq"],
        key="same-ref-rebind-retracted",
    )
    assert retracted.status_code == 200, retracted.text
    rebound = _bind(
        operator,
        key="same-ref-rebind-rebound",
        expected_assertion_event_seq=retracted.json()["assertion_event_seq"],
        label=None,
        ref=condition_ref,
    )
    assert rebound.status_code == 200, rebound.text
    assert rebound.json()["condition_ref"] == condition_ref

    if not relation_first:
        relation = _relation(
            operator,
            "conflict_candidate",
            key="same-ref-rebind-relation-last",
        )
        assert relation.status_code == 200, relation.text

    condition_event_seqs = [
        bound.json()["event_seq"],
        retracted.json()["event_seq"],
        rebound.json()["event_seq"],
    ]
    if relation_first:
        assert [relation.json()["event_seq"], *condition_event_seqs] == [1, 2, 3, 4]
    else:
        assert [*condition_event_seqs, relation.json()["event_seq"]] == [1, 2, 3, 4]
    assert _counts_and_revisions() == ((4, 4, 4), (4, 4, 1, 3))

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": f"same-ref-rebind-claim-{relation_first}"},
            json={"worker": "planner", "trigger": "evidence"},
        )
        assert detail.status_code == claim.status_code == 200
        claim_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot = client.get(
            f"/projects/p1/decisions/{claim_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=claim_headers,
        )

    assert snapshot.status_code == 200
    parsed_detail = ProjectDetail.model_validate(detail.json(), strict=True)
    parsed_snapshot = ProjectDetail.model_validate_json(snapshot.content, strict=True)
    assert parsed_snapshot.evidence == parsed_detail.evidence
    assert [
        transition.command for transition in parsed_detail.evidence.condition_history
    ] == ["bind", "retract", "bind"]
    assessment = next(
        row
        for row in parsed_detail.evidence.fact_assessments
        if row.fact_id == "f1"
    )
    assert assessment.reason_codes[-1] == "current_generation_match"
    assert assessment.assertion_event.event_seq == rebound.json()["assertion_event_seq"]


def test_relation_v2_higher_generation_history_preserves_transition_collisions(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="predecessor-room-first-bind")
    assert first.status_code == 200, first.text
    ref = first.json()["condition_ref"]
    second = _bind(
        operator,
        fact="f2",
        key="predecessor-room-second-bind",
        label=None,
        ref=ref,
    )
    assert second.status_code == 200, second.text
    assert _advance(
        operator,
        ref["scope_id"],
        1,
        key="predecessor-room-first-advance",
    ).status_code == 200
    assert _advance(
        operator,
        ref["scope_id"],
        2,
        key="predecessor-room-second-advance",
    ).status_code == 200
    relation = _relation(
        operator,
        "conflict_candidate",
        key="predecessor-room-relation",
    )
    assert relation.status_code == 200, relation.text

    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assert view["condition_heads"][0]["condition_ref"]["generation"] == 3
    assert view["condition_heads"][0]["version_event"]["event_seq"] == 4
    assert {
        row["assertion_event"]["event_seq"]
        for row in view["fact_assessments"]
        if row["assertion_event"] is not None
    } == {1, 2}
    EvidenceViewV2.model_validate(view, strict=True)

    occupied_last_predecessor = copy.deepcopy(view)
    occupied_last_predecessor["relations"][0]["audit"]["event_seq"] = 3
    with pytest.raises(ValueError, match="collides with a condition transition"):
        EvidenceViewV2.model_validate(occupied_last_predecessor, strict=True)


def test_relation_v2_visible_creation_requires_later_predecessor_slots(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="visible-creation-order-bind")
    assert bound.status_code == 200, bound.text
    ref = bound.json()["condition_ref"]
    relation = _relation(
        operator,
        "conflict_candidate",
        key="visible-creation-order-relation",
    )
    assert relation.status_code == 200, relation.text
    assert _advance(
        operator,
        ref["scope_id"],
        1,
        key="visible-creation-order-first-advance",
    ).status_code == 200
    head = _advance(
        operator,
        ref["scope_id"],
        2,
        key="visible-creation-order-second-advance",
    )
    assert head.status_code == 200, head.text
    assert head.json()["condition_ref"]["generation"] == 3
    assert [bound.json()["event_seq"], relation.json()["event_seq"], head.json()["event_seq"]] == [
        1,
        2,
        4,
    ]

    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    EvidenceViewV2.model_validate(view, strict=True)
    impossible = copy.deepcopy(view)
    assessment = next(
        row for row in impossible["fact_assessments"] if row["fact_id"] == "f1"
    )
    assessment["assertion_event"]["event_seq"] = 3
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(impossible, strict=True)


def test_relation_v2_late_generation_one_bind_can_be_an_ordinary_bind() -> None:
    view = _candidate_wire_view(1)
    scope_id = f"ecs_{'0' * 32}"
    view["condition_heads"] = [
        {
            "condition_ref": {"scope_id": scope_id, "generation": 3},
            "scope_label": "late visible bind",
            "version_event": {
                "event_seq": 5,
                "event_type": "evidence.condition.advanced",
                "actor_id": "user:test",
                "actor_kind": "operator",
                "created_at": "2026-01-01T00:00:00Z",
            },
        }
    ]
    view["relations"][0]["audit"]["event_seq"] = 4
    assessment = view["fact_assessments"][0]
    assessment.update({
        "bound_ref": {"scope_id": scope_id, "generation": 1},
        "current_ref": {"scope_id": scope_id, "generation": 3},
        "assertion_event": {
            "event_seq": 3,
            "event_type": "evidence.condition.bound",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        },
    })
    assessment["reason_codes"][-1] = "bound_generation_stale"
    creation_assessment = view["fact_assessments"][1]
    creation_assessment.update({
        "bound_ref": {"scope_id": scope_id, "generation": 1},
        "current_ref": {"scope_id": scope_id, "generation": 3},
        "assertion_event": {
            "event_seq": 1,
            "event_type": "evidence.condition.bound",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        },
    })
    creation_assessment["reason_codes"][-1] = "bound_generation_stale"
    view["condition_history"] = [
        {
            "command": "bind",
            "event_seq": 1,
            "fact_id": creation_assessment["fact_id"],
            "condition_ref": {"scope_id": scope_id, "generation": 1},
            "creates_scope": True,
            "expected_assertion_event_seq": None,
        },
        {
            "command": "advance",
            "event_seq": 2,
            "condition_ref": {"scope_id": scope_id, "generation": 2},
        },
        {
            "command": "bind",
            "event_seq": 3,
            "fact_id": assessment["fact_id"],
            "condition_ref": {"scope_id": scope_id, "generation": 1},
            "creates_scope": False,
            "expected_assertion_event_seq": None,
        },
        {
            "command": "advance",
            "event_seq": 5,
            "condition_ref": {"scope_id": scope_id, "generation": 3},
        },
    ]

    EvidenceViewV2.model_validate(view, strict=True)


def test_relation_v2_distinct_scope_head_must_match_explicit_history(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, fact="f1", key="shared-predecessor-first-bind")
    assert first.status_code == 200, first.text
    first_ref = first.json()["condition_ref"]
    first_advance = _advance(
        operator,
        first_ref["scope_id"],
        1,
        key="shared-predecessor-first-advance",
    )
    assert first_advance.status_code == 200, first_advance.text

    second = _bind(operator, fact="f2", key="shared-predecessor-second-bind")
    assert second.status_code == 200, second.text
    second_ref = second.json()["condition_ref"]
    second_advance = _advance(
        operator,
        second_ref["scope_id"],
        1,
        key="shared-predecessor-second-advance",
    )
    assert second_advance.status_code == 200, second_advance.text

    first_rebind = _bind(
        operator,
        fact="f1",
        key="shared-predecessor-first-rebind",
        expected_assertion_event_seq=first.json()["event_seq"],
        label=None,
        ref={"scope_id": first_ref["scope_id"], "generation": 2},
    )
    assert first_rebind.status_code == 200, first_rebind.text
    second_rebind = _bind(
        operator,
        fact="f2",
        key="shared-predecessor-second-rebind",
        expected_assertion_event_seq=second.json()["event_seq"],
        label=None,
        ref={"scope_id": second_ref["scope_id"], "generation": 2},
    )
    assert second_rebind.status_code == 200, second_rebind.text
    relation = _relation(
        operator,
        "conflict_candidate",
        key="shared-predecessor-relation",
    )
    assert relation.status_code == 200, relation.text
    assert [
        first.json()["event_seq"],
        first_advance.json()["event_seq"],
        second.json()["event_seq"],
        second_advance.json()["event_seq"],
        first_rebind.json()["event_seq"],
        second_rebind.json()["event_seq"],
        relation.json()["event_seq"],
    ] == [1, 2, 3, 4, 5, 6, 7]

    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    EvidenceViewV2.model_validate(view, strict=True)
    mismatched_head = copy.deepcopy(view)
    second_head = next(
        row
        for row in mismatched_head["condition_heads"]
        if row["condition_ref"]["scope_id"] == second_ref["scope_id"]
    )
    second_head["version_event"]["event_seq"] = 3
    with pytest.raises(ValueError, match="condition history"):
        EvidenceViewV2.model_validate(mismatched_head, strict=True)


def test_relation_v2_generation_two_rebind_can_precede_retraction(evidence_api) -> None:
    operator, _, _ = evidence_api
    initial = _bind(operator, key="generation-two-retraction-initial-bind")
    ref = initial.json()["condition_ref"]
    assert _advance(
        operator,
        ref["scope_id"],
        1,
        key="generation-two-retraction-advance",
    ).status_code == 200
    rebound = _bind(
        operator,
        key="generation-two-retraction-rebind",
        expected_assertion_event_seq=initial.json()["event_seq"],
        label=None,
        ref={"scope_id": ref["scope_id"], "generation": 2},
    )
    assert rebound.status_code == 200
    assert _retract(
        operator,
        rebound.json()["event_seq"],
        key="generation-two-retraction-retract",
    ).status_code == 200
    assert _relation(
        operator,
        "conflict_candidate",
        key="generation-two-retraction-relation",
    ).status_code == 200

    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessment = next(row for row in view["fact_assessments"] if row["fact_id"] == "f1")
    assert assessment["bound_ref"]["generation"] == 2
    assert assessment["current_ref"]["generation"] == 2
    assert view["condition_heads"][0]["version_event"]["event_seq"] == 2
    assert assessment["assertion_event"]["event_seq"] == 4
    assert view["relations"][0]["audit"]["event_seq"] == 5
    EvidenceViewV2.model_validate(view, strict=True)

    occupied_hidden_bind = copy.deepcopy(view)
    occupied_hidden_bind["relations"][0]["audit"]["event_seq"] = 3
    with pytest.raises(ValueError, match="collides with a condition transition"):
        EvidenceViewV2.model_validate(occupied_hidden_bind, strict=True)

    occupied_creation = copy.deepcopy(view)
    occupied_creation["relations"][0]["audit"]["event_seq"] = 1
    with pytest.raises(ValueError, match="collides with a condition transition"):
        EvidenceViewV2.model_validate(occupied_creation, strict=True)


def _candidate_wire_view(relation_count: int) -> dict:
    fact_ids = [f"f{index:04d}" for index in range(relation_count + 1)]
    return {
        "policy": "rabbit:evidence-current-use:v2",
        "condition_heads": [],
        "condition_history": [],
        "fact_assessments": [
            {
                "fact_id": fact_id,
                "status": "needs_review",
                "reason_codes": ["conflict_candidate", "condition_never_bound"],
                "bound_ref": None,
                "current_ref": None,
                "assertion_event": None,
                "review": {
                    "reason_code": "conflict_candidate",
                    "root_fact_id": fact_id,
                    "path_fact_ids": [fact_id],
                },
            }
            for fact_id in fact_ids
        ],
        "step_reviews": [],
        "relations": [
            {
                "command": "conflict_candidate",
                "fact_ids": [fact_ids[0], fact_ids[index]],
                "evidence_ref": {"kind": "artifact", "artifact_id": "external-support"},
                "reason": "bounded parser fixture",
                "audit": {
                    "event_seq": index,
                    "event_type": "evidence.relation.conflict_candidate",
                    "actor_id": "user:test",
                    "actor_kind": "operator",
                    "authority": "operator_report",
                    "created_at": "2026-01-01T00:00:00Z",
                },
            }
            for index in range(1, relation_count + 1)
        ],
    }


def test_relation_v2_parser_enforces_condition_transition_row_cap() -> None:
    view = _candidate_wire_view(1)
    scope_id = f"ecs_{'0' * 32}"
    view["condition_history"] = [
        {
            "command": "bind",
            "event_seq": 1,
            "fact_id": "f0000",
            "condition_ref": {"scope_id": scope_id, "generation": 1},
            "creates_scope": True,
            "expected_assertion_event_seq": None,
        },
        *[
            {
                "command": "advance",
                "event_seq": generation,
                "condition_ref": {"scope_id": scope_id, "generation": generation},
            }
            for generation in range(2, MAX_EVIDENCE_CONDITION_TRANSITIONS + 1)
        ],
    ]
    view["condition_heads"] = [{
        "condition_ref": {
            "scope_id": scope_id,
            "generation": MAX_EVIDENCE_CONDITION_TRANSITIONS,
        },
        "scope_label": "bounded history",
        "version_event": {
            "event_seq": MAX_EVIDENCE_CONDITION_TRANSITIONS,
            "event_type": "evidence.condition.advanced",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        },
    }]
    assessment = view["fact_assessments"][0]
    assessment.update({
        "bound_ref": {"scope_id": scope_id, "generation": 1},
        "current_ref": {
            "scope_id": scope_id,
            "generation": MAX_EVIDENCE_CONDITION_TRANSITIONS,
        },
        "assertion_event": {
            "event_seq": 1,
            "event_type": "evidence.condition.bound",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        },
    })
    assessment["reason_codes"][-1] = "bound_generation_stale"
    view["relations"][0]["audit"]["event_seq"] = (
        MAX_EVIDENCE_CONDITION_TRANSITIONS + 1
    )
    EvidenceViewV2.model_validate(view, strict=True)

    view["condition_history"].append({
        "command": "advance",
        "event_seq": MAX_EVIDENCE_CONDITION_TRANSITIONS + 2,
        "condition_ref": {
            "scope_id": scope_id,
            "generation": MAX_EVIDENCE_CONDITION_TRANSITIONS + 1,
        },
    })
    with pytest.raises(ValueError, match="at most 4096 items"):
        EvidenceViewV2.model_validate(view, strict=True)


def test_relation_v2_parser_enforces_exact_condition_history_byte_boundary() -> None:
    def boundary_view(target_bytes: int) -> dict:
        view = _candidate_wire_view(1)
        count = 1800
        fact_ids = [f"x{index:04d}" for index in range(count)]

        def make_history() -> list[dict]:
            return [
                {
                    "command": "bind",
                    "event_seq": index + 1,
                    "fact_id": fact_id,
                    "condition_ref": {
                        "scope_id": f"ecs_{index:032x}",
                        "generation": 1,
                    },
                    "creates_scope": True,
                    "expected_assertion_event_seq": None,
                }
                for index, fact_id in enumerate(fact_ids)
            ]

        remaining = target_bytes - len(rfc8785.dumps(make_history()))
        assert remaining > 0
        if remaining % 2:
            fact_ids[0] += "a"
            remaining -= 1
        for index in range(count):
            slash_count = min(256 - len(fact_ids[index]), remaining // 2)
            fact_ids[index] += "\\" * slash_count
            remaining -= slash_count * 2
        assert remaining == 0

        history = make_history()
        assert len(rfc8785.dumps(history)) == target_bytes
        audit_base = {
            "event_type": "evidence.condition.bound",
            "actor_id": "user:test",
            "actor_kind": "operator",
            "created_at": "2026-01-01T00:00:00Z",
        }
        heads = []
        assessments = []
        for index, transition in enumerate(history):
            ref = transition["condition_ref"]
            audit = {"event_seq": index + 1, **audit_base}
            heads.append({
                "condition_ref": ref,
                "scope_label": "escaped-byte witness",
                "version_event": audit,
            })
            assessments.append({
                "fact_id": transition["fact_id"],
                "status": "usable",
                "reason_codes": ["current_generation_match"],
                "bound_ref": ref,
                "current_ref": ref,
                "assertion_event": audit,
                "review": None,
            })
        view["condition_history"] = history
        view["condition_heads"] = heads
        view["fact_assessments"] = sorted(
            assessments, key=lambda row: row["fact_id"]
        )
        relation_fact_ids = [
            view["fact_assessments"][0]["fact_id"],
            view["fact_assessments"][1]["fact_id"],
        ]
        view["relations"][0]["fact_ids"] = relation_fact_ids
        view["relations"][0]["audit"]["event_seq"] = count + 1
        for assessment in view["fact_assessments"]:
            if assessment["fact_id"] not in relation_fact_ids:
                continue
            assessment["status"] = "needs_review"
            assessment["reason_codes"].insert(0, "conflict_candidate")
            assessment["review"] = {
                "reason_code": "conflict_candidate",
                "root_fact_id": assessment["fact_id"],
                "path_fact_ids": [assessment["fact_id"]],
            }
        return view

    accepted = boundary_view(MAX_EVIDENCE_CONDITION_HISTORY_BYTES)
    EvidenceViewV2.model_validate(accepted, strict=True)

    rejected = boundary_view(MAX_EVIDENCE_CONDITION_HISTORY_BYTES + 1)
    with pytest.raises(ValueError, match="exceeds 1 MiB"):
        EvidenceViewV2.model_validate(rejected, strict=True)


def test_first_relation_rolls_back_on_escaped_condition_history_byte_cap(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    fact_id = "escaped-" + "\\" * 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, 'p1', 'escaped Fact ID', 'observation', '2026-01-01T00:00:00Z')",
            (fact_id,),
        )
    bound = _bind(operator, fact=fact_id, key="escaped-history-bind")
    assert bound.status_code == 200
    transition = [{
        "command": "bind",
        "event_seq": bound.json()["event_seq"],
        "fact_id": fact_id,
        "condition_ref": bound.json()["condition_ref"],
        "creates_scope": True,
        "expected_assertion_event_seq": None,
    }]
    encoded_size = len(rfc8785.dumps(transition))
    assert encoded_size > len(fact_id.encode("utf-8"))
    monkeypatch.setattr(
        evidence_service,
        "MAX_EVIDENCE_CONDITION_HISTORY_BYTES",
        encoded_size - 1,
    )
    before = _counts_and_revisions()
    rejected = _relation(
        operator, "conflict_candidate", key="escaped-history-relation"
    )
    assert rejected.status_code == 413
    assert rejected.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"
    assert _counts_and_revisions() == before


def test_first_relation_and_relation_aware_condition_writes_rollback_at_history_cap(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="history-cap-bind")
    assert bound.status_code == 200
    before_first_relation = _counts_and_revisions()
    monkeypatch.setattr(evidence_service, "MAX_EVIDENCE_CONDITION_TRANSITIONS", 0)
    rejected_relation = _relation(
        operator, "conflict_candidate", key="history-cap-first-relation"
    )
    assert rejected_relation.status_code == 413
    assert rejected_relation.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"
    assert _counts_and_revisions() == before_first_relation

    monkeypatch.setattr(evidence_service, "MAX_EVIDENCE_CONDITION_TRANSITIONS", 1)
    accepted_relation = _relation(
        operator, "conflict_candidate", key="history-cap-accepted-relation"
    )
    assert accepted_relation.status_code == 200
    before_condition = _counts_and_revisions()
    rejected_advance = _advance(
        operator,
        bound.json()["condition_ref"]["scope_id"],
        1,
        key="history-cap-rejected-advance",
    )
    assert rejected_advance.status_code == 413
    assert rejected_advance.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"
    assert _counts_and_revisions() == before_condition

    replay = _bind(operator, key="history-cap-bind")
    assert replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _counts_and_revisions() == before_condition


def test_relation_v2_parser_enforces_shared_relation_cap(evidence_api) -> None:
    accepted = _candidate_wire_view(MAX_EVIDENCE_RELATION_EVENTS)
    EvidenceViewV2.model_validate(accepted, strict=True)

    rejected = _candidate_wire_view(MAX_EVIDENCE_RELATION_EVENTS + 1)
    with pytest.raises(ValueError, match="at most 1024 items"):
        EvidenceViewV2.model_validate(rejected, strict=True)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("actor_id", "worker:planner", "actor_id must use the user: prefix"),
        ("created_at", "", "created_at must be a canonical UTC timestamp"),
        (
            "created_at",
            "2026-01-01T00:00:00+00:00",
            "created_at must be a canonical UTC timestamp",
        ),
        ("actor_id", "user:" + "é" * 126, "actor_id exceeds 256 UTF-8 bytes"),
    ],
)
def test_relation_v2_parser_rejects_invalid_relation_audit(
    evidence_api, field, value, message,
) -> None:
    operator, _, _ = evidence_api
    assert _relation(operator, "supersedes", key=f"audit-{field}-{len(value)}").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    invalid = copy.deepcopy(view)
    invalid["relations"][0]["audit"][field] = value
    with pytest.raises(ValueError, match=message):
        EvidenceViewV2.model_validate(invalid, strict=True)


@pytest.mark.parametrize(
    "corruption",
    [
        "wrong-direct-reason",
        "missing-direct-review",
        "unknown-inherited-root",
        "unknown-inherited-path",
        "fabricated-inherited-prefix",
        "fabricated-step-prefix",
        "mismatched-step-cause",
    ],
)
def test_relation_v2_parser_rejects_review_causes_inconsistent_with_relations(
    evidence_api, corruption,
) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'derived', 'inference', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', 'f3', 'f1')"
        )
    assert _relation(operator, "supersedes", key="review-parser").status_code == 200
    with db.get_conn() as conn:
        view = build_project_detail(conn, "p1").evidence.model_dump(mode="json")

    assessments = {
        row["fact_id"]: row for row in view["fact_assessments"]
    }
    assert assessments["f1"]["review"] == {
        "reason_code": "superseded",
        "root_fact_id": "f1",
        "path_fact_ids": ["f1"],
    }
    assert assessments["f3"]["review"]["path_fact_ids"] == ["f1", "f3"]
    assert view["step_reviews"][0]["from_fact_id"] == "f1"

    invalid = copy.deepcopy(view)
    if corruption == "wrong-direct-reason":
        next(
            row for row in invalid["fact_assessments"] if row["fact_id"] == "f1"
        )["review"]["reason_code"] = "confirmed_conflict"
    elif corruption == "missing-direct-review":
        next(
            row for row in invalid["fact_assessments"] if row["fact_id"] == "f1"
        )["review"] = None
    elif corruption == "unknown-inherited-root":
        inherited = next(
            row for row in invalid["fact_assessments"] if row["fact_id"] == "f3"
        )["review"]
        inherited["root_fact_id"] = "missing"
        inherited["path_fact_ids"] = ["missing", "f3"]
    elif corruption == "unknown-inherited-path":
        next(
            row for row in invalid["fact_assessments"] if row["fact_id"] == "f3"
        )["review"]["path_fact_ids"] = ["f1", "missing", "f3"]
    elif corruption == "fabricated-inherited-prefix":
        next(
            row for row in invalid["fact_assessments"] if row["fact_id"] == "f3"
        )["review"]["path_fact_ids"] = ["f1", "f2", "f3"]
    elif corruption == "fabricated-step-prefix":
        invalid["step_reviews"][0]["from_fact_id"] = "f3"
        invalid["step_reviews"][0]["cause"] = {
            "reason_code": "superseded",
            "root_fact_id": "f1",
            "path_fact_ids": ["f1", "f2", "f3"],
        }
    else:
        invalid["step_reviews"][0]["cause"]["reason_code"] = "confirmed_conflict"

    with pytest.raises(ValueError):
        EvidenceViewV2.model_validate(invalid, strict=True)


@pytest.mark.parametrize(
    ("corruption", "message"),
    [
        ("missing-reviewed-fact", "review Fact is missing"),
        ("reviewed-fact-not-inference", "inherited review Fact must be an inference"),
        ("missing-inference-edge", "inherited review edge is missing"),
        ("missing-step", "reviewed Step is missing"),
        ("missing-step-from", "Step review from Fact is missing"),
        ("finished-step", "reviewed Step must be open"),
        ("concluded-step", "reviewed Step must be open"),
        ("abandoned-step", "reviewed Step must be open"),
    ],
)
def test_relation_v2_project_detail_rejects_reviews_inconsistent_with_graph(
    evidence_api, corruption, message,
) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'derived', 'inference', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', 'f3', 'f1')"
        )
    assert _relation(operator, "supersedes", key="detail-review-graph").status_code == 200
    with db.get_conn() as conn:
        detail = build_project_detail(conn, "p1").model_dump(mode="json", by_alias=True)

    ProjectDetail.model_validate(detail, strict=True)
    assessment = next(
        row for row in detail["evidence"]["fact_assessments"] if row["fact_id"] == "f3"
    )
    assert assessment["review"]["path_fact_ids"] == ["f1", "f3"]
    step_review = detail["evidence"]["step_reviews"][0]
    assert step_review["step_id"] == "s1"
    assert step_review["from_fact_id"] == "f1"

    if corruption == "missing-reviewed-fact":
        detail["facts"] = [fact for fact in detail["facts"] if fact["id"] != "f3"]
    elif corruption == "reviewed-fact-not-inference":
        next(fact for fact in detail["facts"] if fact["id"] == "f3")["kind"] = "observation"
    elif corruption == "missing-inference-edge":
        next(fact for fact in detail["facts"] if fact["id"] == "f3")[
            "source_fact_ids"
        ] = []
    elif corruption == "missing-step":
        detail["steps"] = [step for step in detail["steps"] if step["id"] != "s1"]
    elif corruption == "missing-step-from":
        next(step for step in detail["steps"] if step["id"] == "s1")["from"] = []
    elif corruption == "finished-step":
        next(step for step in detail["steps"] if step["id"] == "s1")["to"] = "f2"
    elif corruption == "concluded-step":
        next(step for step in detail["steps"] if step["id"] == "s1")["concluded_at"] = (
            "2026-01-01T00:00:01Z"
        )
    else:
        next(step for step in detail["steps"] if step["id"] == "s1")["abandoned"] = True

    with pytest.raises(ValueError, match=message):
        ProjectDetail.model_validate(detail, strict=True)


def test_relation_v2_project_detail_rejects_missing_reviewed_condition_root_fact(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="missing-reviewed-root-bind")
    assert bound.status_code == 200
    assert _retract(
        operator,
        bound.json()["event_seq"],
        key="missing-reviewed-root-retract",
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'derived', 'inference', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', 'f3', 'f1')"
        )
    assert _relation(
        operator,
        "supersedes",
        key="missing-reviewed-root-relation",
        facts=("f2", "f3"),
        support={"kind": "fact", "fact_id": "f2"},
    ).status_code == 200
    with db.get_conn() as conn:
        detail = build_project_detail(conn, "p1").model_dump(mode="json", by_alias=True)

    ProjectDetail.model_validate(detail, strict=True)
    assessments = {
        row["fact_id"]: row for row in detail["evidence"]["fact_assessments"]
    }
    assert assessments["f1"]["review"]["path_fact_ids"] == ["f1"]
    assert assessments["f3"]["review"]["path_fact_ids"] == ["f1", "f3"]
    assert detail["evidence"]["step_reviews"][0]["from_fact_id"] == "f1"

    detail["facts"] = [fact for fact in detail["facts"] if fact["id"] != "f1"]
    with pytest.raises(ValueError, match="review Fact is missing from ProjectDetail facts"):
        ProjectDetail.model_validate(detail, strict=True)


def test_relation_predecessor_direction_cycle_and_support_scope(evidence_api) -> None:
    operator, _, _ = evidence_api
    missing = _relation(
        operator,
        "conflict_candidate",
        key="missing-support",
        support={"kind": "artifact", "artifact_id": "missing"},
    )
    assert missing.status_code == 404
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('foreign', 'p2', 'foreign', 'observation', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO artifacts (artifact_id, project_id, kind, media_type, byte_length, "
            "sha256, content, redaction, created_at) VALUES "
            "('foreign-artifact', 'p2', 'diagnostic', 'text/plain', 0, ?, X'', 'none', "
            "'2026-01-01T00:00:00Z')",
            (hashlib.sha256(b"").hexdigest(),),
        )
    foreign_endpoint = _relation(
        operator,
        "conflict_candidate",
        key="foreign-endpoint",
        facts=("f1", "foreign"),
    )
    foreign_support = _relation(
        operator,
        "conflict_candidate",
        key="foreign-support",
        support={"kind": "artifact", "artifact_id": "foreign-artifact"},
    )
    assert foreign_endpoint.status_code == foreign_support.status_code == 404
    assert foreign_endpoint.json() == foreign_support.json()
    wrong_predecessor = _relation(
        operator,
        "confirm_conflict",
        key="wrong-predecessor",
        candidate_event_seq=1,
    )
    assert wrong_predecessor.status_code == 409
    assert wrong_predecessor.json()["detail"]["code"] == "RELATION_PREDECESSOR_CONFLICT"

    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'third', 'observation', '2026-01-01T00:00:00Z')"
        )
    assert _relation(operator, "supersedes", key="edge-1").status_code == 200
    conflict = _relation(
        operator, "supersedes", key="edge-2", facts=("f1", "f3")
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"]["code"] == "SUPERSESSION_CONFLICT"
    self_edge = _relation(
        operator, "supersedes", key="self-edge", facts=("f1", "f1")
    )
    assert self_edge.status_code == 422
    cycle = _relation(
        operator, "supersedes", key="cycle", facts=("f2", "f1")
    )
    assert cycle.status_code == 409
    assert cycle.json()["detail"]["code"] == "SUPERSESSION_CYCLE"


def test_missing_receipt_cannot_take_over_condition_key_with_relation_command(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    key = "shared-evidence-key"
    assert _bind(operator, key=key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = ?",
            (key,),
        )
    before = _counts_and_revisions()

    takeover = _relation(operator, "supersedes", key=key)
    assert takeover.status_code == 409
    assert takeover.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == before

    now = "2026-01-01T00:00:00Z"
    expires = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO users (id, username, username_lower, password_hash, created_at) "
            "VALUES ('u2', 'other', 'other', 'unused', ?)",
            (now,),
        )
        conn.execute(
            "INSERT INTO sessions (token, user_id, created_at, expires_at) "
            "VALUES ('other-session', 'u2', ?, ?)",
            (now, expires),
        )
    with TestClient(operator.app, base_url="https://testserver") as other:
        other.cookies.set(SESSION_COOKIE_NAME, "other-session")
        reused = _relation(other, "supersedes", key=key)
    assert reused.status_code == 200, reused.text


def test_successful_relation_post_reuses_one_commitment_scan_for_staged_snapshot(
    evidence_api, monkeypatch
) -> None:
    operator, _, _ = evidence_api
    candidate = _relation(
        operator, "conflict_candidate", key="single-scan-relation"
    )
    assert candidate.status_code == 200
    assert _bind(operator, key="single-scan-bind").status_code == 200

    original = evidence_service._load_evidence_commitments
    calls = 0

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(evidence_service, "_load_evidence_commitments", counted)
    admitted = _relation(
        operator,
        "confirm_conflict",
        key="single-scan-fresh",
        candidate_event_seq=candidate.json()["event_seq"],
    )
    assert admitted.status_code == 200, admitted.text
    assert calls == 1


def test_commitment_scan_accumulates_mutably_and_freezes_once() -> None:
    source = inspect.getsource(evidence_service._load_evidence_commitments)
    assert source.count("frozenset(") == 1
    assert "commitments.add(commitment)" in source
    assert "prefix.extended(" not in source


@pytest.mark.parametrize("fresh_command", ["advance", "relation"])
def test_fresh_evidence_rejects_condition_only_project_tip_mismatch_without_effects(
    evidence_api, fresh_command,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="mismatched-tip-origin")
    assert bound.status_code == 200, bound.text
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET planning_revision = 0 WHERE id = 'p1'"
        )
    before = _counts_and_revisions()

    if fresh_command == "advance":
        ref = bound.json()["condition_ref"]
        rejected = _advance(
            operator, ref["scope_id"], ref["generation"], key="mismatched-tip-advance"
        )
    else:
        rejected = _relation(
            operator, "supersedes", key="mismatched-tip-first-relation"
        )
    assert rejected.status_code == 409, rejected.text
    assert rejected.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == before

    historical = operator.get("/projects/p1/evidence/events/1")
    replay = _bind(operator, key="mismatched-tip-origin")
    assert historical.status_code == replay.status_code == 200
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _counts_and_revisions() == before


def test_fresh_admission_scans_orphaned_condition_key_without_relations(
    evidence_api, monkeypatch
) -> None:
    operator, _, _ = evidence_api
    key = "orphaned-condition-key"
    assert _bind(operator, key=key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = ?",
            (key,),
        )

    original = evidence_service._load_evidence_commitments
    calls = 0

    def counted(*args, **kwargs):
        nonlocal calls
        calls += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(evidence_service, "_load_evidence_commitments", counted)
    rejected = _bind(operator, key=key)
    assert rejected.status_code == 409
    assert rejected.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert calls == 1


def test_missing_receipt_scan_rejects_malformed_candidate_event(evidence_api) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="malformed-key-origin").status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = 'malformed-key-origin'"
        )
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET payload_json = '{\"command\":\"bind\"}' "
            "WHERE project_id = 'p1' AND event_seq = 1"
        )
    before = _counts_and_revisions()

    response = _relation(operator, "supersedes", key="fresh-after-malformed")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == before


def test_relation_dangling_support_invalidates_replay_and_projection(evidence_api) -> None:
    operator, _, _ = evidence_api
    candidate = _relation(
        operator,
        "conflict_candidate",
        key="artifact-candidate",
        support={"kind": "artifact", "artifact_id": "a1"},
    )
    assert candidate.status_code == 200
    with db.get_conn() as conn:
        conn.execute("DELETE FROM artifacts WHERE artifact_id = 'a1'")
    replay = _relation(
        operator,
        "conflict_candidate",
        key="artifact-candidate",
        support={"kind": "artifact", "artifact_id": "a1"},
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    with db.get_conn() as conn, pytest.raises(HTTPException) as projected:
        build_project_detail(conn, "p1")
    assert projected.value.status_code == 409
    assert projected.value.detail["code"] == "INVALID_EVIDENCE_HISTORY"


def test_relation_limit_rejects_without_truncation(evidence_api, monkeypatch) -> None:
    operator, _, _ = evidence_api
    assert _relation(operator, "conflict_candidate", key="first").status_code == 200
    monkeypatch.setattr(evidence_service, "MAX_EVIDENCE_RELATION_EVENTS", 1)
    statements: list[str] = []
    original_get_conn = evidence_service.get_conn

    @contextmanager
    def traced_get_conn():
        with original_get_conn() as conn:
            conn.set_trace_callback(statements.append)
            yield conn

    monkeypatch.setattr(evidence_service, "get_conn", traced_get_conn)
    limited = _relation(operator, "confirm_conflict", key="over-cap")
    assert limited.status_code == 409
    assert limited.json()["detail"]["code"] == "EVIDENCE_RELATION_LIMIT"
    assert any("ORDER BY event_seq LIMIT 2" in statement for statement in statements)
    assert _counts_and_revisions() == ((1, 1, 1), (1, 1, 0, 0))


def test_relation_projection_propagates_advisory_review_only(evidence_api) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES ('f3', 'p1', 'derived', 'inference', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', 'f3', 'f1')"
        )
        conn.execute(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES ('s1', 'p1', 'f3')"
        )
    assert _relation(operator, "conflict_candidate", key="propagate").status_code == 200
    with db.get_conn() as conn:
        detail = build_project_detail(conn, "p1")
        step = conn.execute(
            "SELECT concluded_at, abandoned, reconciliation_required FROM steps "
            "WHERE project_id = 'p1' AND id = 's1'"
        ).fetchone()
    assessments = {
        row.fact_id: row for row in detail.evidence.fact_assessments
    }
    assert assessments["f3"].status == "condition_unrecorded"
    assert assessments["f3"].review.reason_code == "conflict_candidate"
    assert detail.evidence.step_reviews[0].cause.reason_code == "conflict_candidate"
    assert tuple(step) == (None, 0, 0)


@pytest.mark.parametrize(
    ("ceiling", "before"),
    [
        ("event_seq", 0),
        ("knowledge_revision", 0),
        ("planning_revision", 0),
        ("project_epoch", 0),
    ],
)
def test_relation_origin_cannot_exceed_current_project_history(
    evidence_api, monkeypatch, ceiling, before,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    epoch = 1 if ceiling == "project_epoch" else 0
    if epoch:
        with db.get_conn() as conn:
            conn.execute("UPDATE projects SET project_epoch = 1 WHERE id = 'p1'")
    assert _relation(
        operator, "supersedes", key=f"ceiling-{ceiling}", epoch=epoch
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute(f"UPDATE projects SET {ceiling} = ? WHERE id = 'p1'", (before,))
    corrupted = _counts_and_revisions()
    replay = _relation(
        operator, "supersedes", key=f"ceiling-{ceiling}", epoch=epoch
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == corrupted

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": f"ceiling-claim-{ceiling}"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    for response in (detail, claim):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == corrupted


def test_relation_revision_anchor_cannot_reuse_condition_revisions_after_event_gap(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _bind(operator, key="anchor-prefix-bind").status_code == 200
    relation = _relation(operator, "supersedes", key="anchor-prefix-relation")
    assert relation.status_code == 200
    assert relation.json()["event_seq"] == 2

    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        _rewrite_relation_payload(
            conn, 2, knowledge_revision=1, planning_revision=1
        )
        _rewrite_receipt_metadata(
            conn,
            "anchor-prefix-relation",
            knowledge_revision=1,
            planning_revision=1,
        )
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 3, 'fact.published', NULL, 'service:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute("UPDATE projects SET event_seq = 3 WHERE id = 'p1'")

    earlier_event = operator.get("/projects/p1/evidence/events/1")
    earlier_replay = _bind(operator, key="anchor-prefix-bind")
    assert earlier_event.status_code == earlier_replay.status_code == 200
    assert earlier_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    corrupt_event = operator.get("/projects/p1/evidence/events/2")
    assert corrupt_event.status_code == 409
    assert corrupt_event.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    bad_origin_replay = _relation(
        operator, "supersedes", key="anchor-prefix-relation"
    )
    assert bad_origin_replay.status_code == 409
    assert bad_origin_replay.json()["detail"]["code"] == "INVALID_RECEIPT"

    rejected_admission = _relation(
        operator, "conflict_candidate", key="anchor-prefix-fresh", facts=("f2", "f1")
    )
    assert rejected_admission.status_code == 409
    assert rejected_admission.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "anchor-prefix-claim"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    for response in (detail, claim):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def test_relation_prefix_rejects_duplicate_actor_key_commitments(evidence_api) -> None:
    operator, _, _ = evidence_api
    key = "restored-duplicate-origin"
    first = _relation(operator, "conflict_candidate", key=key)
    assert first.status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = ?",
            (key,),
        )
    second = _relation(operator, "supersedes", key="restored-duplicate-copy")
    assert second.status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        payload = _rewrite_relation_payload(
            conn,
            2,
            submission_key_sha256=hashlib.sha256(key.encode("utf-8")).hexdigest(),
        )
        assert payload["request_hash"] != json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0])["request_hash"]
        conn.execute(
            "UPDATE receipts SET submission_key = ? WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = 'restored-duplicate-copy'",
            (key,),
        )

    historical = operator.get("/projects/p1/evidence/events/1")
    assert historical.status_code == 200, historical.text
    duplicate = operator.get("/projects/p1/evidence/events/2")
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    replay = _relation(operator, "supersedes", key=key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_condition_prefix_rejects_later_duplicate_relation_actor_key(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    key = "restored-relation-origin"
    relation = _relation(operator, "conflict_candidate", key=key)
    assert relation.status_code == 200
    bound = _bind(operator, key="restored-condition-copy")
    assert bound.status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = ?",
            (key,),
        )
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        payload = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = 2"
        ).fetchone()[0])
        payload["submission_key_sha256"] = hashlib.sha256(
            key.encode("utf-8")
        ).hexdigest()
        conn.execute(
            "UPDATE events SET payload_json = ? "
            "WHERE project_id = 'p1' AND event_seq = 2",
            (json.dumps(payload, separators=(",", ":"), sort_keys=True),),
        )
        conn.execute(
            "UPDATE receipts SET submission_key = ? WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = 'restored-condition-copy'",
            (key,),
        )

    historical = operator.get("/projects/p1/evidence/events/1")
    assert historical.status_code == 200, historical.text
    duplicate = operator.get("/projects/p1/evidence/events/2")
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    replay = _bind(operator, key=key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_relation_prefix_rejects_condition_actor_key_commitment(evidence_api) -> None:
    operator, _, _ = evidence_api
    key = "restored-condition-origin"
    assert _bind(operator, key=key).status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM receipts WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = ?",
            (key,),
        )
    assert _relation(
        operator, "supersedes", key="restored-condition-relation"
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        _rewrite_relation_payload(
            conn,
            2,
            submission_key_sha256=hashlib.sha256(key.encode("utf-8")).hexdigest(),
        )
        conn.execute(
            "UPDATE receipts SET submission_key = ? WHERE scope_key = 'project:p1' "
            "AND actor_id = 'user:u1' AND submission_key = 'restored-condition-relation'",
            (key,),
        )

    assert operator.get("/projects/p1/evidence/events/1").status_code == 200
    assert operator.get("/projects/p1/evidence/events/2").status_code == 409
    replay = _relation(operator, "supersedes", key=key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize(
    "corruption",
    [
        "repeated_knowledge",
        "decreasing_knowledge",
        "repeated_planning",
        "decreasing_planning",
        "excessive_knowledge_growth",
        "excessive_planning_growth",
        "decreasing_epoch",
        "implausible_first_knowledge",
        "implausible_first_planning",
    ],
)
def test_relation_revisions_follow_event_order_for_full_and_prefix_reads(
    evidence_api, monkeypatch, corruption,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET project_epoch = 1 WHERE id = 'p1'")
    first = _relation(
        operator, "conflict_candidate", key="ordered-first", epoch=1
    )
    assert first.status_code == 200, first.text
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, execution_id, actor_id, created_at, payload_json) "
            "VALUES ('p1', 2, 'fact.published', NULL, 'service:test', "
            "'2026-01-01T00:00:00Z', '{}')"
        )
        conn.execute("UPDATE projects SET event_seq = 2 WHERE id = 'p1'")
    second = _relation(
        operator,
        "confirm_conflict",
        key="ordered-second",
        candidate_event_seq=first.json()["event_seq"],
        epoch=1,
    )
    third = _relation(operator, "supersedes", key="ordered-third", epoch=1)
    assert second.status_code == third.status_code == 200
    assert second.json()["event_seq"] == 3
    with db.get_conn() as conn:
        assert build_project_detail(conn, "p1").evidence.relations[-1].audit.event_seq == 4
    assert _bind(operator, key="ordered-ceiling", epoch=1).status_code == 200

    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        if corruption == "repeated_knowledge":
            _rewrite_relation_payload(conn, 3, knowledge_revision=1)
        elif corruption == "decreasing_knowledge":
            _rewrite_relation_payload(conn, 3, knowledge_revision=3)
            _rewrite_relation_payload(conn, 4, knowledge_revision=2)
            _rewrite_receipt_metadata(conn, "ordered-second", knowledge_revision=3)
            _rewrite_receipt_metadata(conn, "ordered-third", knowledge_revision=2)
        elif corruption == "repeated_planning":
            _rewrite_relation_payload(conn, 3, planning_revision=1)
        elif corruption == "decreasing_planning":
            _rewrite_relation_payload(conn, 3, planning_revision=3)
            _rewrite_relation_payload(conn, 4, planning_revision=2)
            _rewrite_receipt_metadata(conn, "ordered-second", planning_revision=3)
            _rewrite_receipt_metadata(conn, "ordered-third", planning_revision=2)
        elif corruption == "excessive_knowledge_growth":
            _rewrite_relation_payload(conn, 3, knowledge_revision=4)
        elif corruption == "excessive_planning_growth":
            _rewrite_relation_payload(conn, 3, planning_revision=4)
        elif corruption == "decreasing_epoch":
            _rewrite_relation_payload(conn, 3, expected_project_epoch=0)
        elif corruption == "implausible_first_knowledge":
            _rewrite_relation_payload(conn, 1, knowledge_revision=2)
        else:
            _rewrite_relation_payload(conn, 1, planning_revision=2)
    corrupted = _counts_and_revisions()

    earlier_replay = _relation(
        operator, "conflict_candidate", key="ordered-first", epoch=1
    )
    first_is_corrupt = corruption.startswith("implausible_first")
    assert earlier_replay.status_code == (409 if first_is_corrupt else 200), earlier_replay.text
    assert operator.get("/projects/p1/evidence/events/1").status_code == (
        409 if first_is_corrupt else 200
    )
    if not first_is_corrupt:
        assert earlier_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    if corruption in {"decreasing_knowledge", "decreasing_planning"}:
        valid_prefix = operator.get("/projects/p1/evidence/events/3")
        assert valid_prefix.status_code == 200, valid_prefix.text
        bad_replay = _relation(
            operator, "supersedes", key="ordered-third", epoch=1
        )
        assert operator.get("/projects/p1/evidence/events/4").status_code == 409
    else:
        bad_replay = _relation(
            operator,
            "confirm_conflict",
            key="ordered-second",
            candidate_event_seq=first.json()["event_seq"],
            epoch=1,
        )
    assert bad_replay.status_code == 409
    assert bad_replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    fresh = _relation(operator, "supersedes", key="ordered-fresh", facts=("f2", "f1"), epoch=1)
    assert fresh.status_code == 409
    assert fresh.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": f"ordered-claim-{corruption}"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    for response in (detail, claim):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == corrupted


def test_n1_character_bound_inherited_path_survives_detail_and_fresh_claim(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    inherited_fact_id = "é" * 129
    relation = _relation(operator, "conflict_candidate", key="n1-inherited-path")
    assert relation.status_code == 200, relation.text
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, 'p1', 'N1-compatible inference', 'inference', '2026-01-01T00:00:00Z')",
            (inherited_fact_id,),
        )
        conn.execute(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', ?, 'f1')",
            (inherited_fact_id,),
        )

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "n1-inherited-path-fresh-claim"},
            json={"worker": "planner", "trigger": "evidence"},
        )
        assert detail.status_code == claim.status_code == 200
        claim_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot = client.get(
            f"/projects/p1/decisions/{claim_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=claim_headers,
        )
    assert snapshot.status_code == 200
    assert snapshot.json()["evidence"] == detail.json()["evidence"]
    evidence = detail.json()["evidence"]
    assert evidence["relations"][0]["fact_ids"] == ["f1", "f2"]
    assessment = next(
        row for row in evidence["fact_assessments"] if row["fact_id"] == inherited_fact_id
    )
    assert assessment["review"] == {
        "reason_code": "conflict_candidate",
        "root_fact_id": "f1",
        "path_fact_ids": ["f1", inherited_fact_id],
    }


def test_overlong_stored_relation_endpoint_is_invalid_for_detail_and_fresh_claim(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _relation(
        operator, "conflict_candidate", key="overlong-relation-endpoint"
    ).status_code == 200
    overlong_fact_id = "é" * 129
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, 'p1', 'overlong endpoint', 'observation', '2026-01-01T00:00:00Z')",
            (overlong_fact_id,),
        )
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        payload = json.loads(conn.execute(
            "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = 1"
        ).fetchone()[0])
        payload["fact_ids"] = ["f1", overlong_fact_id]
        request_body = {
            "command": payload["command"],
            "expected_project_epoch": payload["expected_project_epoch"],
            "reason": payload["reason"],
            "evidence_ref": payload["evidence_ref"],
            "fact_ids": payload["fact_ids"],
        }
        payload["request_hash"] = canonical_request_hash(
            method="POST",
            path="/projects/p1/evidence/commands",
            body=request_body,
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=payload["expected_project_epoch"],
        )
        conn.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = 'p1' AND event_seq = 1",
            (json.dumps(payload, separators=(",", ":"), sort_keys=True),),
        )
        counters = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq "
            "FROM projects WHERE id = 'p1'"
        ).fetchone())
    assert counters == (
        payload["knowledge_revision"],
        payload["planning_revision"],
        payload["event_seq"],
    ) == (1, 1, 1)
    corrupted = _counts_and_revisions()

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "overlong-endpoint-fresh-claim"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    for response in (detail, claim):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == corrupted


def test_malformed_relation_actor_is_project_local_invalid_history(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _relation(operator, "supersedes", key="overlong-actor").status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_events_update_guard")
        conn.execute(
            "UPDATE events SET actor_id = ? WHERE project_id = 'p1' AND event_seq = 1",
            ("user:" + "a" * 252,),
        )

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        response = client.get("/projects/p1")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def test_relation_staged_snapshot_failure_rolls_back_all_writes(
    evidence_api, monkeypatch
) -> None:
    operator, _, _ = evidence_api
    before = _counts_and_revisions()

    def reject_snapshot(*args, **kwargs):
        raise HTTPException(413, "injected staged snapshot rejection")

    monkeypatch.setattr("cairn.server.automation.build_decision_snapshot", reject_snapshot)
    rejected = _relation(operator, "conflict_candidate", key="rollback")
    assert rejected.status_code == 413
    assert _counts_and_revisions() == before


def test_bind_advance_bind_older_and_retract_append_only_with_kpe_once(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator)
    assert bound.status_code == 200, bound.text
    ref1 = bound.json()["condition_ref"]
    assert ref1["scope_id"].startswith("ecs_") and len(ref1["scope_id"]) == 36
    assert ref1["generation"] == 1
    assert _counts_and_revisions() == ((1, 1, 1), (1, 1, 1, 1))

    advanced = _advance(operator, ref1["scope_id"], 1)
    assert advanced.status_code == 200, advanced.text
    assert advanced.json()["condition_ref"] == {
        "scope_id": ref1["scope_id"],
        "generation": 2,
    }
    assert _counts_and_revisions() == ((2, 2, 2), (2, 2, 2, 1))

    older = _bind(
        operator,
        fact="f2",
        key="older",
        label=None,
        ref=ref1,
    )
    assert older.status_code == 200, older.text
    assert older.json()["condition_ref"] == ref1
    assert older.json()["scope_created"] is False

    retracted = _retract(operator, bound.json()["assertion_event_seq"])
    assert retracted.status_code == 200, retracted.text
    assert retracted.json()["previous_ref"] == ref1
    assert _counts_and_revisions() == ((4, 4, 4), (4, 4, 2, 3))
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT event_seq, scope_id, generation FROM fact_condition_assertions "
            "WHERE project_id = 'p1' AND fact_id = 'f1' ORDER BY event_seq"
        ).fetchall()
    assert [tuple(row) for row in rows] == [(1, ref1["scope_id"], 1), (4, None, None)]


def test_identical_labels_mint_distinct_scopes_instead_of_reviving_one(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, fact="f1", key="same-label-one")
    second = _bind(operator, fact="f2", key="same-label-two")
    assert first.status_code == second.status_code == 200
    assert first.json()["condition_ref"]["generation"] == 1
    assert second.json()["condition_ref"]["generation"] == 1
    assert first.json()["condition_ref"]["scope_id"] != second.json()["condition_ref"]["scope_id"]


def test_typed_event_read_is_narrow_and_project_scoped(evidence_api) -> None:
    operator, internal, _ = evidence_api
    bound = _bind(operator)
    event = operator.get("/projects/p1/evidence/events/1")
    assert event.status_code == 200
    assert event.json()["actor_kind"] == "operator"
    assert event.json()["actor_id"] == "user:u1"
    assert event.json()["payload"]["reason"] == "operator recorded the observation condition"
    assert {
        name: event.json()["payload"][name]
        for name in ("knowledge_revision", "planning_revision", "event_seq")
    } == {"knowledge_revision": 1, "planning_revision": 1, "event_seq": 1}
    assert '"submission_key":' not in event.text
    assert "bind" not in event.json()["payload"]["submission_key_sha256"]
    assert internal.get("/projects/p1/evidence/events/1").status_code == 200
    assert operator.get("/projects/p2/evidence/events/1").status_code == 404
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET event_seq = 2 WHERE id = 'p1'"
        )
        conn.execute(
            "INSERT INTO events VALUES ('p1', 2, 'fact.published', NULL, "
            "CAST(X'80' AS TEXT), '2026-01-01T00:00:00Z', '{}')"
        )
    assert operator.get("/projects/p1/evidence/events/2").status_code == 404
    assert bound.json()["event_seq"] == 1


@pytest.mark.parametrize("replay", [False, True])
def test_event_query_failures_are_not_relabelled_as_receipt_corruption(replay) -> None:
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        with pytest.raises(sqlite3.OperationalError, match="no such table: events"):
            evidence_service._load_event(conn, "p1", 1, replay=replay)


@pytest.mark.parametrize("lookup", ["assertion", "versions"])
def test_fresh_history_query_failures_are_not_relabelled(lookup) -> None:
    with sqlite3.connect(":memory:") as conn:
        conn.row_factory = sqlite3.Row
        with pytest.raises(sqlite3.OperationalError, match="no such table"):
            if lookup == "assertion":
                evidence_service._latest_assertion(conn, "p1", "f1")
            else:
                evidence_service._scope_versions(
                    conn, "p1", "ecs_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                )


@pytest.mark.parametrize("status", ["active", "stopped", "completed"])
def test_operator_correction_allowed_without_status_or_epoch_transition(evidence_api, status) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET status = ? WHERE id = 'p1'", (status,))
    response = _bind(operator, key=f"status-{status}")
    assert response.status_code == 200, response.text
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT status, project_epoch FROM projects WHERE id = 'p1'"
        ).fetchone()
    assert tuple(row) == (status, 0)


def test_stale_cross_project_and_noop_commands_do_not_write(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator)
    ref = bound.json()["condition_ref"]
    before = _counts_and_revisions()

    assert _bind(
        operator,
        key="noop",
        expected_assertion_event_seq=1,
        label=None,
        ref=ref,
    ).status_code == 409
    assert _advance(operator, ref["scope_id"], 2, key="stale-generation").status_code == 409
    assert _retract(operator, 999, key="stale-assertion").status_code == 409
    assert _bind(operator, key="stale-epoch", epoch=1).status_code == 409
    assert _bind(
        operator,
        project="p2",
        key="cross-project",
        label=None,
        ref=ref,
    ).status_code == 404
    assert _counts_and_revisions() == before
    assert _counts_and_revisions("p2") == ((0, 0, 0), (0, 0, 0, 0))


@pytest.mark.parametrize(
    "body",
    [
        {"command": "bind", "expected_project_epoch": True, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 2**53, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": " ", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "  "},
        {"command": "bind", "expected_project_epoch": 0, "reason": "한" * 171, "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x"},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "한" * 86},
        {"command": "bind", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": None, "new_scope_label": "x", "condition_ref": {"scope_id": "ecs_" + "a" * 32, "generation": 1}},
        {"command": "advance", "expected_project_epoch": 0, "reason": "x", "scope_id": "not-a-scope", "expected_generation": 1},
        {"command": "retract", "expected_project_epoch": 0, "reason": "x", "fact_id": "f1", "expected_assertion_event_seq": False},
    ],
)
def test_strict_types_bounds_ijson_and_one_of_rejected(evidence_api, body) -> None:
    operator, _, _ = evidence_api
    response = operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "invalid"},
        json=body,
    )
    assert response.status_code == 422
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


_VALID_RAW_BIND = {
    "command": "bind",
    "expected_project_epoch": 0,
    "reason": "operator recorded the observation condition",
    "fact_id": "f1",
    "expected_assertion_event_seq": None,
    "new_scope_label": "configuration one",
}
_VALID_RAW_BIND_BYTES = json.dumps(_VALID_RAW_BIND, separators=(",", ":")).encode("utf-8")


@pytest.mark.parametrize(
    ("case", "raw_body", "content_type"),
    [
        (
            "duplicate",
            b'{"command":"bind","command":"bind","expected_project_epoch":0,'
            b'"reason":"x","fact_id":"f1","expected_assertion_event_seq":null,'
            b'"new_scope_label":"x"}',
            "application/json",
        ),
        ("malformed", b'{"command":"bind"', "application/json"),
        ("invalid-utf8", b'{"command":"\xff"}', "application/json"),
        (
            "utf16-bom",
            json.dumps(_VALID_RAW_BIND).encode("utf-16"),
            "application/json",
        ),
        (
            "utf32-bom",
            json.dumps(_VALID_RAW_BIND).encode("utf-32"),
            "application/json",
        ),
        ("deep", ("[" * 2000 + "0" + "]" * 2000).encode(), "application/json"),
        (
            "nan",
            b'{"command":"bind","expected_project_epoch":NaN,"reason":"x",'
            b'"fact_id":"f1","expected_assertion_event_seq":null,"new_scope_label":"x"}',
            "application/json",
        ),
        (
            "infinity",
            b'{"command":"advance","expected_project_epoch":0,"reason":"x",'
            b'"scope_id":"ecs_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",'
            b'"expected_generation":Infinity}',
            "application/json",
        ),
        (
            "surrogate",
            b'{"command":"bind","expected_project_epoch":0,"reason":"\\ud800",'
            b'"fact_id":"f1","expected_assertion_event_seq":null,"new_scope_label":"x"}',
            "application/json",
        ),
        ("wrong-media-type", _VALID_RAW_BIND_BYTES, "text/plain"),
    ],
)
def test_invalid_raw_bodies_are_generic_4xx_without_write(
    evidence_api, case, raw_body, content_type
) -> None:
    operator, _, _ = evidence_api
    client = TestClient(
        operator.app,
        base_url="https://testserver",
        raise_server_exceptions=False,
    )
    client.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    try:
        response = client.post(
            "/projects/p1/evidence/commands",
            headers={
                "Idempotency-Key": f"invalid-raw-{case}",
                "Content-Type": content_type,
            },
            content=raw_body,
        )
    finally:
        client.close()
    assert response.status_code == 422
    assert response.json() == {"detail": "Invalid evidence command"}
    assert response.content == b'{"detail":"Invalid evidence command"}'
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_client_disconnect_during_raw_body_read_returns_prior_generic_400(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    route = next(
        item
        for item in operator.app.routes
        if getattr(item, "path", None) == "/projects/{project_id}/evidence/commands"
    )

    async def disconnected_response():
        async def receive():
            return {"type": "http.disconnect"}

        request = Request(
            {
                "type": "http",
                "asgi": {"version": "3.0"},
                "http_version": "1.1",
                "method": "POST",
                "scheme": "https",
                "path": "/projects/p1/evidence/commands",
                "raw_path": b"/projects/p1/evidence/commands",
                "query_string": b"",
                "headers": [(b"content-type", b"application/json")],
                "client": ("testclient", 50000),
                "server": ("testserver", 443),
                "root_path": "",
                "app": operator.app,
            },
            receive,
        )
        return await route.get_route_handler()(request)

    response = asyncio.run(disconnected_response())
    assert response.status_code == 400
    assert response.body == b'{"detail":"There was an error parsing the body"}'
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_json_media_types_and_missing_content_type_match_typed_fastapi_semantics(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    missing_type = operator.post(
        "/projects/p1/evidence/commands",
        headers={"Idempotency-Key": "missing-content-type"},
        content=_VALID_RAW_BIND_BYTES,
    )
    assert missing_type.status_code == 422
    assert missing_type.json() == {"detail": "Invalid evidence command"}
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))

    vendor_json = operator.post(
        "/projects/p1/evidence/commands",
        headers={
            "Idempotency-Key": "vendor-json",
            "Content-Type": "application/vnd.rabbit+json; charset=utf-8",
        },
        content=_VALID_RAW_BIND_BYTES,
    )
    assert vendor_json.status_code == 200, vendor_json.text
    replay = _bind(operator, key="vendor-json")
    assert replay.status_code == 200
    assert replay.json() == vendor_json.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"


def test_evidence_transaction_runs_in_sync_endpoint_threadpool(
    evidence_api, monkeypatch
) -> None:
    operator, _, _ = evidence_api
    original = evidence_router.command_evidence
    command_threads: list[str] = []

    def recording_command(**kwargs):
        command_threads.append(threading.current_thread().name)
        return original(**kwargs)

    monkeypatch.setattr(evidence_router, "command_evidence", recording_command)
    assert _bind(operator, key="threadpool").status_code == 200
    assert command_threads == ["AnyIO worker thread"]


def test_project_revision_bound_rejects_before_any_evidence_write(evidence_api) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET knowledge_revision = ? WHERE id = 'p1'",
            (2**53 - 1,),
        )
    response = _bind(operator, key="revision-bound")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "REVISION_LIMIT"
    assert _counts_and_revisions() == ((2**53 - 1, 0, 0), (0, 0, 0, 0))


@pytest.mark.parametrize("revision_name", ["knowledge_revision", "planning_revision"])
def test_replay_rejects_in_range_revision_metadata_corruption(
    evidence_api, revision_name
) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key=f"corrupt-{revision_name}").status_code == 200
    with db.get_conn() as conn:
        receipt = conn.execute(
            "SELECT response_meta_json FROM receipts WHERE submission_key = ?",
            (f"corrupt-{revision_name}",),
        ).fetchone()[0]
        metadata = json.loads(receipt)
        metadata[revision_name] = 2
        conn.execute(
            "UPDATE receipts SET response_meta_json = ? WHERE submission_key = ?",
            (json.dumps(metadata, separators=(",", ":")), f"corrupt-{revision_name}"),
        )
    replay = _bind(operator, key=f"corrupt-{revision_name}")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == ((1, 1, 1), (1, 1, 1, 1))


def test_exact_replay_after_later_change_and_changed_key_body_conflict(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="stable")
    ref = first.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="later").status_code == 200
    before = _counts_and_revisions()

    replay = _bind(operator, key="stable")
    assert replay.status_code == 200
    assert replay.json() == first.json()
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.headers["X-Rabbit-Knowledge-Revision"] == "1"
    assert replay.headers["X-Rabbit-Planning-Revision"] == "1"
    assert replay.headers["X-Rabbit-Event-Seq"] == "1"
    assert _counts_and_revisions() == before

    changed = _bind(operator, key="stable", reason="changed body")
    assert changed.status_code == 409
    assert changed.json()["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
    assert _counts_and_revisions() == before


def test_historical_bind_retract_and_advance_replay_survive_later_changes(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="history-first")
    ref1 = first.json()["condition_ref"]
    second = _bind(
        operator,
        key="history-second",
        expected_assertion_event_seq=first.json()["event_seq"],
    )
    ref2 = second.json()["condition_ref"]
    third = _retract(operator, second.json()["event_seq"], key="history-retract")
    advanced = _advance(operator, ref1["scope_id"], 1, key="history-advance")
    assert third.status_code == advanced.status_code == 200
    assert _advance(operator, ref1["scope_id"], 2, key="history-later-advance").status_code == 200
    assert _bind(
        operator,
        key="history-later-bind",
        expected_assertion_event_seq=third.json()["event_seq"],
        label=None,
        ref=ref2,
    ).status_code == 200

    replay_bind = _bind(
        operator,
        key="history-second",
        expected_assertion_event_seq=first.json()["event_seq"],
    )
    replay_retract = _retract(operator, second.json()["event_seq"], key="history-retract")
    replay_advance = _advance(operator, ref1["scope_id"], 1, key="history-advance")
    assert replay_bind.json() == second.json()
    assert replay_retract.json() == third.json()
    assert replay_advance.json() == advanced.json()
    assert all(
        response.headers["X-Rabbit-Receipt-Replayed"] == "true"
        for response in (replay_bind, replay_retract, replay_advance)
    )


def test_retract_replay_rejects_missing_historical_assertion_predecessor(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="missing-assertion-first")
    retracted = _retract(
        operator, first.json()["event_seq"], key="missing-assertion-retract"
    )
    assert retracted.status_code == 200
    assert _bind(
        operator,
        key="missing-assertion-later",
        expected_assertion_event_seq=retracted.json()["event_seq"],
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
        conn.execute(
            "DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = ?",
            (first.json()["event_seq"],),
        )
    replay = _retract(
        operator, first.json()["event_seq"], key="missing-assertion-retract"
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_advance_replay_rejects_corrupt_historical_predecessor(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="corrupt-version-first")
    ref = first.json()["condition_ref"]
    advanced = _advance(operator, ref["scope_id"], 1, key="corrupt-version-advance")
    assert advanced.status_code == 200
    assert _advance(operator, ref["scope_id"], 2, key="corrupt-version-later").status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET scope_label = 'corrupt' "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _advance(operator, ref["scope_id"], 1, key="corrupt-version-advance")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_retract_replay_rejects_prior_bind_with_forward_version_reference(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="forward-replay-first")
    ref = first.json()["condition_ref"]
    retracted = _retract(operator, first.json()["event_seq"], key="forward-replay-retract")
    assert retracted.status_code == 200
    assert _bind(
        operator,
        fact="f2",
        key="forward-replay-later",
        label=None,
        ref=ref,
    ).status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET event_seq = 3 "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _retract(
        operator, first.json()["event_seq"], key="forward-replay-retract"
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize(
    "corruption", ["version-label", "assertion-scope", "assertion-generation"]
)
def test_historical_native_storage_corruption_is_controlled(
    evidence_api, corruption
) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key=f"native-history-first-{corruption}")
    ref = first.json()["condition_ref"]
    if corruption == "version-label":
        advanced = _advance(
            operator, ref["scope_id"], 1, key="native-history-advance"
        )
        assert advanced.status_code == 200
        with db.get_conn() as conn:
            conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
            conn.execute(
                "UPDATE evidence_condition_versions SET scope_label = CAST(X'80' AS TEXT) "
                "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
                (ref["scope_id"],),
            )
        replay = _advance(
            operator, ref["scope_id"], 1, key="native-history-advance"
        )
    else:
        retracted = _retract(
            operator,
            first.json()["event_seq"],
            key="native-history-retract",
        )
        assert retracted.status_code == 200
        assert db._db_path is not None
        with sqlite3.connect(db._db_path) as conn:
            conn.execute("PRAGMA ignore_check_constraints=ON")
            conn.execute("DROP TRIGGER fact_condition_assertions_immutable")
            if corruption == "assertion-scope":
                conn.execute(
                    "UPDATE fact_condition_assertions SET scope_id = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND fact_id = 'f1' AND event_seq = 1"
                )
            else:
                conn.execute(
                    "UPDATE fact_condition_assertions SET generation = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND fact_id = 'f1' AND event_seq = 1"
                )
        replay = _retract(
            operator,
            first.json()["event_seq"],
            key="native-history-retract",
        )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


def test_existing_bind_replay_rejects_missing_referenced_version(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, key="missing-version-first")
    ref = first.json()["condition_ref"]
    existing = _bind(
        operator,
        fact="f2",
        key="missing-version-existing",
        label=None,
        ref=ref,
    )
    assert existing.status_code == 200
    assert _advance(operator, ref["scope_id"], 1, key="missing-version-later").status_code == 200
    assert db._db_path is not None
    with sqlite3.connect(db._db_path) as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_delete_guard")
        conn.execute(
            "DELETE FROM evidence_condition_versions "
            "WHERE project_id = 'p1' AND scope_id = ? AND generation = 1",
            (ref["scope_id"],),
        )
    replay = _bind(
        operator,
        fact="f2",
        key="missing-version-existing",
        label=None,
        ref=ref,
    )
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize("corruption", ["receipt", "event", "row"])
def test_corrupt_replay_fails_closed(evidence_api, corruption) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key="corrupt").status_code == 200
    with db.get_conn() as conn:
        if corruption == "receipt":
            conn.execute(
                "UPDATE receipts SET response_meta_json = '{\"event_seq\":1,\"event_seq\":1}' "
                "WHERE submission_key = 'corrupt'"
            )
        elif corruption == "event":
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            conn.execute(
                "UPDATE events SET payload_json = '{\"command\":\"bind\"}' "
                "WHERE project_id = 'p1' AND event_seq = 1"
            )
        else:
            conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
            conn.execute(
                "DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = 1"
            )
    response = _bind(operator, key="corrupt")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_RECEIPT"


@pytest.mark.parametrize(
    "corruption",
    ["missing", "unrelated", "wrong-kind", "native-actor", "native-payload", "deep-payload"],
)
def test_corrupt_stored_event_is_controlled_on_replay(evidence_api, corruption) -> None:
    operator, _, _ = evidence_api
    assert _bind(operator, key=f"stored-event-{corruption}").status_code == 200
    if corruption == "missing":
        assert db._db_path is not None
        with sqlite3.connect(db._db_path) as conn:
            conn.execute("DROP TRIGGER evidence_events_delete_guard")
            conn.execute("DELETE FROM events WHERE project_id = 'p1' AND event_seq = 1")
    else:
        with db.get_conn() as conn:
            conn.execute("DROP TRIGGER evidence_events_update_guard")
            if corruption == "unrelated":
                conn.execute(
                    "UPDATE events SET type = 'fact.published' "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "wrong-kind":
                conn.execute(
                    "UPDATE events SET type = 'evidence.condition.advanced' "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "native-actor":
                conn.execute(
                    "UPDATE events SET actor_id = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            elif corruption == "native-payload":
                conn.execute(
                    "UPDATE events SET payload_json = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1' AND event_seq = 1"
                )
            else:
                conn.execute(
                    "UPDATE events SET payload_json = ? "
                    "WHERE project_id = 'p1' AND event_seq = 1",
                    ("[" * 2000 + "0" + "]" * 2000,),
                )
    corrupted_state = _counts_and_revisions()
    replay = _bind(operator, key=f"stored-event-{corruption}")
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == corrupted_state
    if corruption in {"missing", "unrelated"}:
        assert operator.get("/projects/p1/evidence/events/1").status_code == 404


@pytest.mark.parametrize(
    "corruption", ["deep-json", "native-method", "native-status-code"]
)
def test_corrupt_stored_receipt_is_controlled_on_replay(
    evidence_api, corruption
) -> None:
    operator, _, _ = evidence_api
    key = f"stored-receipt-{corruption}"
    assert _bind(operator, key=key).status_code == 200
    with db.get_conn() as conn:
        if corruption == "deep-json":
            conn.execute(
                "UPDATE receipts SET response_body_json = ? WHERE submission_key = ?",
                ("[" * 2000 + "0" + "]" * 2000, key),
            )
        elif corruption == "native-method":
            conn.execute(
                "UPDATE receipts SET method = CAST(X'80' AS TEXT) WHERE submission_key = ?",
                (key,),
            )
        else:
            conn.execute("PRAGMA ignore_check_constraints=ON")
            conn.execute(
                "UPDATE receipts SET status_code = CAST(X'80' AS TEXT) "
                "WHERE submission_key = ?",
                (key,),
            )
    corrupted_state = _counts_and_revisions()
    replay = _bind(operator, key=key)
    assert replay.status_code == 409
    assert replay.json()["detail"]["code"] == "INVALID_RECEIPT"
    assert _counts_and_revisions() == corrupted_state


def test_event_row_and_receipt_failures_roll_back_everything(evidence_api, monkeypatch) -> None:
    operator, _, _ = evidence_api
    original_event = evidence_service.record_planning_change

    def fail_after_event(*args, **kwargs):
        original_event(*args, **kwargs)
        raise RuntimeError("injected event failure")

    monkeypatch.setattr(evidence_service, "record_planning_change", fail_after_event)
    with pytest.raises(RuntimeError, match="event failure"):
        _bind(operator, key="event-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))
    monkeypatch.setattr(evidence_service, "record_planning_change", original_event)

    with db.get_conn() as conn:
        conn.execute(
            "CREATE TRIGGER reject_assertion BEFORE INSERT ON fact_condition_assertions "
            "BEGIN SELECT RAISE(ABORT, 'injected row failure'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="row failure"):
        _bind(operator, key="row-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER reject_assertion")

    original_receipt = evidence_service.record_receipt

    def fail_after_receipt(*args, **kwargs):
        original_receipt(*args, **kwargs)
        raise RuntimeError("injected receipt failure")

    monkeypatch.setattr(evidence_service, "record_receipt", fail_after_receipt)
    with pytest.raises(RuntimeError, match="receipt failure"):
        _bind(operator, key="receipt-failure")
    assert _counts_and_revisions() == ((0, 0, 0), (0, 0, 0, 0))


def test_fact_artifact_sources_goal_step_and_execution_state_are_untouched(evidence_api) -> None:
    operator, _, _ = evidence_api
    with db.get_conn() as conn:
        tables = (
            "facts", "artifacts", "fact_artifacts", "fact_sources", "goals", "steps",
            "step_sources", "executions",
        )
        before = {
            table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2")]
            for table in tables
        }
    assert _bind(operator).status_code == 200
    with db.get_conn() as conn:
        after = {
            table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY 1, 2")]
            for table in tables
        }
    assert after == before


def test_no_evidence_project_detail_keeps_the_old_canonical_golden() -> None:
    detail = ProjectDetail.model_validate({
        "project": {
            "id": "p1", "title": "fixed", "status": "active", "project_epoch": 0,
            "bootstrap_enabled": True, "created_at": "2026-01-01T00:00:00Z", "decide": None,
        },
        "facts": [{
            "id": "origin", "description": "start", "producer_step_id": None,
            "producer_execution_id": None, "kind": "observation",
            "created_at": "2026-01-01T00:00:00Z", "source_fact_ids": [], "artifact_ids": [],
        }],
        "steps": [], "goals": [], "findings": [], "hints": [],
    })
    # Captured from the production RFC 8785 path at base d74f71b.
    frozen = b'{"facts":[{"artifact_ids":[],"created_at":"2026-01-01T00:00:00Z","description":"start","id":"origin","kind":"observation","producer_execution_id":null,"producer_step_id":null,"source_fact_ids":[]}],"findings":[],"goals":[],"hints":[],"project":{"bootstrap_enabled":true,"created_at":"2026-01-01T00:00:00Z","decide":null,"id":"p1","project_epoch":0,"status":"active","title":"fixed"},"steps":[]}'
    encoded = canonical_json_bytes(detail.model_dump(mode="json", by_alias=True))
    assert encoded == frozen
    assert b'"evidence"' not in encoded
    assert hashlib.sha256(encoded).hexdigest() == "45f4e751fb87200c06932bfc5e7c70a481d334f85dc96bf1b34c10860c524b89"
    recovered = ProjectDetail.model_validate_json(frozen, strict=True)
    assert canonical_json_bytes(recovered.model_dump(mode="json", by_alias=True)) == frozen


def test_frozen_base_snapshot_with_aliased_step_uses_stored_parser() -> None:
    frozen = b'{"facts":[{"artifact_ids":[],"created_at":"2026-01-01T00:00:00Z","description":"start","id":"origin","kind":"observation","producer_execution_id":null,"producer_step_id":null,"source_fact_ids":[]}],"findings":[],"goals":[],"hints":[],"project":{"bootstrap_enabled":true,"created_at":"2026-01-01T00:00:00Z","decide":null,"id":"p1","project_epoch":0,"status":"active","title":"fixed"},"steps":[{"abandoned":false,"concluded_at":null,"created_at":"2026-01-01T00:00:00Z","creator":"model","description":"check","from":["origin"],"goal_id":null,"id":"s001","last_heartbeat_at":null,"priority":0,"to":null,"worker":null}]}'
    digest = "7e2136b773f65cc39c4dc1aa11687a85a6285667cf9d75ca3f2f6d491c2e82f9"
    recovered = _parse_stored_snapshot({
        "input_snapshot_json": frozen.decode(),
        "input_snapshot_sha256": digest,
    })
    assert recovered.steps[0].from_ == ["origin"]
    assert canonical_json_bytes(
        recovered.model_dump(mode="json", by_alias=True)
    ) == frozen


def test_production_app_snapshot_and_create_receipt_wire_remain_compatible(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "snapshot.db")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "snapshot-internal")
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(tmp_path / "contexts"))
    now = "2026-01-01T00:00:00Z"
    monkeypatch.setattr(projects_router, "utcnow", lambda: now)
    expires = (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO users VALUES ('u1', 'operator', 'operator', 'unused', ?, 0)", (now,)
        )
        conn.execute(
            "INSERT INTO sessions VALUES ('operator-session', 'u1', ?, ?)", (now, expires)
        )
    internal = TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "snapshot-internal"},
    )
    operator = TestClient(production_app, base_url="https://testserver")
    operator.cookies.set(SESSION_COOKIE_NAME, "operator-session")
    try:
        create_body = {"title": "snapshot", "origin": "start", "goal": "finish"}
        created = internal.post(
            "/projects", headers={"Idempotency-Key": "create-stable"}, json=create_body
        )
        assert created.status_code == 201, created.text
        frozen_create_receipt = b'{"project":{"id":"proj_001","title":"snapshot","status":"active","project_epoch":0,"bootstrap_enabled":true,"created_at":"2026-01-01T00:00:00Z","decide":null},"facts":[{"id":"origin","description":"start","producer_step_id":null,"producer_execution_id":null,"kind":"observation","created_at":"2026-01-01T00:00:00Z","source_fact_ids":[],"artifact_ids":[]}],"steps":[],"goals":[{"id":"g001","description":"finish","parent_goal_id":null,"status":"active","priority":0,"created_at":"2026-01-01T00:00:00Z","completed_at":null,"completion_description":null,"completed_by":null,"from":[]}],"findings":[],"hints":[]}'
        assert created.content == frozen_create_receipt
        assert hashlib.sha256(created.content).hexdigest() == "363e35cb7f380a907ddeb0f69350e8d51e332281ade78d09bd857a9d33dfc629"
        with db.get_conn() as conn:
            stored_receipt = conn.execute(
                "SELECT response_body_json FROM receipts WHERE scope_key = 'project-create'"
            ).fetchone()[0].encode()
        assert stored_receipt == frozen_create_receipt
        project_id = created.json()["project"]["id"]
        assert "evidence" not in created.json()
        claim = internal.post(
            f"/projects/{project_id}/decisions/claim",
            headers={"Idempotency-Key": "snapshot-claim"},
            json={"worker": "planner", "trigger": "initial"},
        )
        assert claim.status_code == 200, claim.text
        identity_headers = {
            name: claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        snapshot_before = internal.get(
            f"/projects/{project_id}/decisions/{identity_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=identity_headers,
        )
        assert snapshot_before.status_code == 200

        changed = _bind(
            operator,
            project=project_id,
            fact="origin",
            key="snapshot-evidence",
        )
        assert changed.status_code == 200, changed.text
        snapshot_after = internal.get(
            f"/projects/{project_id}/decisions/{identity_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=identity_headers,
        )
        assert snapshot_after.content == snapshot_before.content
        live = internal.get(f"/projects/{project_id}")
        assert live.status_code == 200
        assert live.json()["evidence"]["fact_assessments"][0]["status"] == "usable"

        released = internal.post(
            f"/projects/{project_id}/decisions/{identity_headers['X-Rabbit-Execution-Id']}/release",
            headers=identity_headers | {"Idempotency-Key": "snapshot-release"},
            json={"worker": "planner"},
        )
        assert released.status_code == 200, released.text
        fresh_claim = internal.post(
            f"/projects/{project_id}/decisions/claim",
            headers={"Idempotency-Key": "snapshot-claim-fresh"},
            json={"worker": "planner", "trigger": "evidence_changed"},
        )
        assert fresh_claim.status_code == 200, fresh_claim.text
        fresh_headers = {
            name: fresh_claim.headers[name]
            for name in (
                "X-Rabbit-Execution-Id",
                "X-Rabbit-Project-Epoch",
                "X-Rabbit-Generation",
            )
        }
        fresh_snapshot = internal.get(
            f"/projects/{project_id}/decisions/{fresh_headers['X-Rabbit-Execution-Id']}/snapshot",
            headers=fresh_headers,
        )
        assert fresh_snapshot.status_code == 200
        assert fresh_snapshot.json()["evidence"] == live.json()["evidence"]
        assert fresh_claim.headers["X-Rabbit-Snapshot-SHA256"] == hashlib.sha256(
            fresh_snapshot.content
        ).hexdigest()
        assert fresh_snapshot.content != snapshot_before.content

        summary = next(item for item in internal.get("/projects").json() if item["id"] == project_id)
        assert summary["knowledge_revision"] == 1
        assert summary["decision_event_pending"] is True

        create_replay = internal.post(
            "/projects", headers={"Idempotency-Key": "create-stable"}, json=create_body
        )
        assert create_replay.status_code == 201
        assert create_replay.content == created.content == frozen_create_receipt
        assert create_replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    finally:
        internal.close()
        operator.close()


def test_current_use_projection_propagates_only_through_inferences_deterministically(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    now = "2026-01-01T00:00:00Z"
    fact_kinds = {
        "aux": "observation",
        "f_current": "observation",
        "f_old": "inference",
        "i_a": "inference",
        "i_aux": "inference",
        "i_b": "inference",
        "i_cycle1": "inference",
        "i_cycle2": "inference",
        "i_final": "inference",
        "i_long": "inference",
        "i_target": "inference",
        "i_tie": "inference",
        "o_with_source": "observation",
    }
    edges = [
        ("f_old", "f1"),
        ("i_a", "f1"),
        ("i_aux", "aux"),
        ("i_aux", "f1"),
        ("i_b", "f1"),
        ("i_cycle1", "f1"),
        ("i_cycle1", "i_cycle2"),
        ("i_cycle2", "i_cycle1"),
        ("i_final", "i_a"),
        ("i_final", "i_b"),
        ("i_long", "f1"),
        ("i_target", "f2"),
        ("i_target", "i_long"),
        ("i_tie", "f1"),
        ("i_tie", "f2"),
        ("o_with_source", "f1"),
    ]
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO facts (id, project_id, description, kind, created_at) "
            "VALUES (?, 'p1', ?, ?, ?)",
            [(fact_id, f"original {fact_id}", kind, now) for fact_id, kind in fact_kinds.items()],
        )
        conn.executemany(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) "
            "VALUES ('p1', ?, ?)",
            edges,
        )
        conn.execute("UPDATE steps SET worker = 'claimed-worker' WHERE id = 's1' AND project_id = 'p1'")
        conn.executemany(
            "INSERT INTO steps (id, project_id, to_fact_id, description, goal_id, creator, "
            "worker, created_at, concluded_at, abandoned) VALUES (?, 'p1', ?, ?, 'g1', "
            "'model', NULL, ?, ?, ?)",
            [
                ("s_abandoned", None, "abandoned", now, None, 1),
                ("s_closed", "f_current", "closed", now, now, 0),
                ("s_inference", None, "inference", now, None, 0),
                ("s_unrelated", None, "unrelated", now, None, 0),
            ],
        )
        conn.executemany(
            "INSERT INTO step_sources (step_id, project_id, fact_id) VALUES (?, 'p1', ?)",
            [
                ("s_abandoned", "f1"),
                ("s_closed", "f1"),
                ("s_inference", "i_target"),
                ("s_unrelated", "aux"),
            ],
        )
        original_rows = {
            table: [dict(row) for row in conn.execute(
                f"SELECT * FROM {table} WHERE project_id = 'p1' ORDER BY 1, 2"
            )]
            for table in ("facts", "fact_sources", "artifacts", "fact_artifacts")
        }

    first = _bind(operator, fact="f1", key="projection-f1", label="same label")
    second = _bind(operator, fact="f2", key="projection-f2", label="same label")
    assert first.status_code == second.status_code == 200
    first_ref = first.json()["condition_ref"]
    second_ref = second.json()["condition_ref"]
    assert first_ref["scope_id"] != second_ref["scope_id"]
    assert _advance(operator, first_ref["scope_id"], 1, key="projection-a1").status_code == 200
    assert _advance(operator, second_ref["scope_id"], 1, key="projection-a2").status_code == 200
    assert _retract(
        operator, second.json()["event_seq"], key="projection-r2", fact="f2"
    ).status_code == 200
    assert _bind(
        operator,
        fact="f_old",
        key="projection-old",
        label=None,
        ref=first_ref,
    ).status_code == 200
    assert _bind(
        operator,
        fact="f_current",
        key="projection-current",
        label=None,
        ref={"scope_id": first_ref["scope_id"], "generation": 2},
    ).status_code == 200

    with db.get_conn() as conn:
        before_revisions = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = 'p1'"
        ).fetchone())
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        detail = build_project_detail(conn, "p1")
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reverse_scan_detail = build_project_detail(conn, "p1")
        assert reverse_scan_detail.evidence == detail.evidence
        snapshot, digest, snapshot_detail = build_decision_snapshot(
            conn, conn.execute("SELECT * FROM projects WHERE id = 'p1'").fetchone()
        )
        after_revisions = tuple(conn.execute(
            "SELECT knowledge_revision, planning_revision, event_seq FROM projects WHERE id = 'p1'"
        ).fetchone())
        after_rows = {
            table: [dict(row) for row in conn.execute(
                f"SELECT * FROM {table} WHERE project_id = 'p1' ORDER BY 1, 2"
            )]
            for table in ("facts", "fact_sources", "artifacts", "fact_artifacts")
        }
    assert before_revisions == after_revisions == (7, 7, 7)
    assert after_rows == original_rows
    assert detail.evidence is not None
    assert snapshot_detail.evidence == detail.evidence
    assert hashlib.sha256(snapshot).hexdigest() == digest
    assert json.loads(snapshot)["evidence"] == detail.evidence.model_dump(mode="json")
    decision_yaml = _format_decision_context(detail)
    assert "evidence:" in decision_yaml
    assert "condition_history" not in decision_yaml
    recovered = _parse_stored_snapshot({
        "input_snapshot_json": snapshot.decode(),
        "input_snapshot_sha256": digest,
    })
    assert canonical_json_bytes(
        recovered.model_dump(mode="json", by_alias=True)
    ) == snapshot

    view = detail.evidence
    assert [head.scope_label for head in view.condition_heads] == ["same label", "same label"]
    assert len({head.condition_ref.scope_id for head in view.condition_heads}) == 2
    assessments = {item.fact_id: item for item in view.fact_assessments}
    assert assessments["f_current"].status == "usable"
    assert assessments["f_current"].reason_codes == ["current_generation_match"]
    assert assessments["f1"].status == assessments["f_old"].status == "needs_review"
    assert assessments["f1"].reason_codes == ["bound_generation_stale"]
    assert assessments["f2"].status == "condition_unrecorded"
    assert assessments["f2"].reason_codes == ["condition_retracted"]
    assert assessments["aux"].status == "condition_unrecorded"
    assert assessments["aux"].reason_codes == ["condition_never_bound"]
    assert assessments["aux"].review is None
    assert assessments["o_with_source"].review is None
    assert assessments["i_aux"].review.path_fact_ids == ["f1", "i_aux"]
    assert assessments["i_target"].review.root_fact_id == "f2"
    assert assessments["i_target"].review.path_fact_ids == ["f2", "i_target"]
    assert assessments["i_tie"].review.root_fact_id == "f1"
    assert assessments["i_final"].review.path_fact_ids == ["f1", "i_a", "i_final"]
    assert assessments["i_cycle1"].review.path_fact_ids == ["f1", "i_cycle1"]
    assert assessments["i_cycle2"].review.path_fact_ids == ["f1", "i_cycle1", "i_cycle2"]
    assert assessments["f_old"].review.path_fact_ids == ["f_old"]
    assert {item.step_id for item in view.step_reviews} == {"s1", "s_inference"}
    assert next(item for item in view.step_reviews if item.step_id == "s1").cause.root_fact_id == "f1"

    canonical_view = view.model_dump(mode="json")
    with db.get_conn() as conn:
        assert evidence_service.build_evidence_view(
            conn,
            "p1",
            facts=list(reversed(detail.facts)),
            steps=list(reversed(detail.steps)),
        ).model_dump(mode="json") == canonical_view
        conn.execute("DELETE FROM fact_sources WHERE project_id = 'p1'")
        conn.executemany(
            "INSERT INTO fact_sources (project_id, fact_id, source_fact_id) VALUES ('p1', ?, ?)",
            list(reversed(edges)) + [("f2", "f1")],
        )
        reordered = build_project_detail(conn, "p1")
    assert reordered.evidence.model_dump(mode="json") == canonical_view


def test_malformed_projection_history_returns_controlled_error(evidence_api, monkeypatch) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    bound = _bind(operator, key="projection-malformed")
    assert bound.status_code == 200
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET scope_label = CAST(X'80' AS TEXT) "
            "WHERE project_id = 'p1'"
        )
    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        response = client.get("/projects/p1")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize(
    "corruption",
    ["new_bind", "existing_bind", "advance", "retract", "extra_child", "wrong_child"],
)
def test_projection_reconciles_every_typed_event_child(evidence_api, monkeypatch, corruption) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    first = _bind(operator, key=f"child-{corruption}-bind")
    assert first.status_code == 200
    ref = first.json()["condition_ref"]
    event_seq = first.json()["event_seq"]
    if corruption == "existing_bind":
        result = _bind(
            operator,
            fact="f2",
            key="child-existing-second",
            label=None,
            ref=ref,
        )
        assert result.status_code == 200
        event_seq = result.json()["event_seq"]
    elif corruption in {"advance", "extra_child"}:
        result = _advance(operator, ref["scope_id"], 1, key=f"child-{corruption}-advance")
        assert result.status_code == 200
        event_seq = result.json()["event_seq"]
    elif corruption == "retract":
        result = _retract(operator, event_seq, key="child-retract-second")
        assert result.status_code == 200
        event_seq = result.json()["event_seq"]

    with db.get_conn() as conn:
        if corruption == "new_bind":
            conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
            conn.execute("DROP TRIGGER evidence_condition_versions_delete_guard")
            conn.execute("DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = ?", (event_seq,))
            conn.execute("DELETE FROM evidence_condition_versions WHERE project_id = 'p1' AND event_seq = ?", (event_seq,))
        elif corruption in {"existing_bind", "retract"}:
            conn.execute("DROP TRIGGER fact_condition_assertions_delete_guard")
            conn.execute("DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = ?", (event_seq,))
        elif corruption == "advance":
            conn.execute("DROP TRIGGER evidence_condition_versions_delete_guard")
            conn.execute("DELETE FROM evidence_condition_versions WHERE project_id = 'p1' AND event_seq = ?", (event_seq,))
        elif corruption == "extra_child":
            conn.execute("DROP TRIGGER fact_condition_assertions_insert_guard")
            conn.execute(
                "INSERT INTO fact_condition_assertions "
                "(project_id, fact_id, event_seq, scope_id, generation) "
                "VALUES ('p1', 'f2', ?, NULL, NULL)",
                (event_seq,),
            )
        else:
            conn.execute("DROP TRIGGER fact_condition_assertions_immutable")
            conn.execute(
                "UPDATE fact_condition_assertions SET scope_id = NULL, generation = NULL "
                "WHERE project_id = 'p1' AND event_seq = ?",
                (event_seq,),
            )

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        response = client.get("/projects/p1")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize("corruption", ["label", "generation", "scope"])
def test_fresh_commands_decode_matched_history_strictly(evidence_api, corruption) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key=f"fresh-malformed-{corruption}")
    assert bound.status_code == 200
    ref = bound.json()["condition_ref"]
    raw = sqlite3.connect(db._db_path)
    try:
        if corruption == "label":
            raw.execute("DROP TRIGGER evidence_condition_versions_immutable")
            raw.execute(
                "UPDATE evidence_condition_versions SET scope_label = CAST(X'80' AS TEXT) "
                "WHERE project_id = 'p1' AND scope_id = ?",
                (ref["scope_id"],),
            )
            raw.commit()
            response = _bind(
                operator,
                fact="f2",
                key="fresh-malformed-label-use",
                label=None,
                ref=ref,
            )
        elif corruption == "generation":
            raw.execute("DROP TRIGGER evidence_condition_versions_immutable")
            raw.execute("PRAGMA foreign_keys = OFF")
            raw.execute("PRAGMA ignore_check_constraints = ON")
            raw.execute(
                "UPDATE evidence_condition_versions SET generation = CAST(X'80' AS TEXT) "
                "WHERE project_id = 'p1' AND scope_id = ?",
                (ref["scope_id"],),
            )
            raw.commit()
            response = _advance(
                operator, ref["scope_id"], 1, key="fresh-malformed-generation-use"
            )
        else:
            raw.execute("DROP TRIGGER fact_condition_assertions_immutable")
            raw.execute("PRAGMA foreign_keys = OFF")
            raw.execute("PRAGMA ignore_check_constraints = ON")
            raw.execute(
                "UPDATE fact_condition_assertions SET scope_id = CAST(X'80' AS TEXT) "
                "WHERE project_id = 'p1' AND fact_id = 'f1'",
            )
            raw.commit()
            response = _retract(
                operator,
                bound.json()["event_seq"],
                key="fresh-malformed-scope-use",
            )
    finally:
        raw.close()
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


def test_evidence_policy_is_required_on_input() -> None:
    value = {
        "project": {
            "id": "p1", "title": "p", "status": "active", "project_epoch": 0,
            "bootstrap_enabled": True, "created_at": "2026-01-01T00:00:00Z", "decide": None,
        },
        "facts": [], "steps": [], "goals": [], "findings": [], "hints": [],
        "evidence": {"condition_heads": [], "fact_assessments": [], "step_reviews": []},
    }
    with pytest.raises(Exception):
        ProjectDetail.model_validate(value, strict=True)


def test_graph_and_evidence_are_read_under_route_owned_writer_snapshots(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _bind(operator, key="same-transaction").status_code == 200
    original = evidence_service.build_evidence_view
    attempted: list[str] = []

    def probe(conn, project_id, *, facts, steps, commitment_prefix=None):
        other = sqlite3.connect(db._db_path, timeout=0)
        try:
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                other.execute("UPDATE projects SET title = 'raced' WHERE id = 'p1'")
            attempted.append("blocked")
        finally:
            other.close()
        return original(
            conn,
            project_id,
            facts=facts,
            steps=steps,
            commitment_prefix=commitment_prefix,
        )

    monkeypatch.setattr(evidence_service, "build_evidence_view", probe)
    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
    ) as client:
        detail = client.get("/projects/p1")
        claim = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "same-transaction-claim"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    assert detail.status_code == claim.status_code == 200
    assert attempted == ["blocked", "blocked"]
    assert detail.json()["project"]["title"] == "one"
    assert "evidence" in detail.json()


def test_condition_only_v1_uses_established_projection_and_stable_canonical_bytes(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="reverse-scan")
    assert bound.status_code == 200
    assert _advance(operator, bound.json()["condition_ref"]["scope_id"], 1, key="reverse-scan-a").status_code == 200

    def reject_v2_reducer(*_args, **_kwargs):
        raise AssertionError("condition-only v1 must not invoke the v2 reducer")

    monkeypatch.setattr(evidence_service, "_reduce_condition_history", reject_v2_reducer)
    with db.get_conn() as conn:
        conn.execute("PRAGMA reverse_unordered_selects = OFF")
        normal = build_project_detail(conn, "p1")
        normal_bytes = canonical_json_bytes(
            normal.model_dump(mode="json", by_alias=True)
        )
        conn.execute("PRAGMA reverse_unordered_selects = ON")
        reversed_scan = build_project_detail(conn, "p1")
        reversed_bytes = canonical_json_bytes(
            reversed_scan.model_dump(mode="json", by_alias=True)
        )
    assert normal.evidence.policy == "rabbit:evidence-current-use:v1"
    assert reversed_bytes == normal_bytes


def test_long_inference_chain_rejects_before_path_materialization(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="long-chain")
    ref = bound.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="long-chain-a").status_code == 200
    facts = [Fact(id="f1", description="root", kind="observation")]
    previous = "f1"
    for index in range(1, 10_001):
        fact_id = f"i{index:05d}"
        facts.append(
            Fact(
                id=fact_id,
                description="inference",
                kind="inference",
                source_fact_ids=[previous],
            )
        )
        previous = fact_id
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            evidence_service.build_evidence_view(conn, "p1", facts=facts, steps=[])
    assert caught.value.status_code == 413
    assert caught.value.detail["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"


def test_projection_budget_is_controlled_for_get_and_decision(
    evidence_api, monkeypatch,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _bind(operator, key="small-budget").status_code == 200
    monkeypatch.setattr(evidence_service, "_MAX_EVIDENCE_OUTPUT_ENTRIES", 1)
    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        detail = client.get("/projects/p1")
        decision = client.post(
            "/projects/p1/decisions/claim",
            headers={"Idempotency-Key": "small-budget-decision"},
            json={"worker": "planner", "trigger": "evidence"},
        )
    for response in (detail, decision):
        assert response.status_code == 413
        assert response.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"


def test_generation_predecessor_event_must_be_strictly_earlier(evidence_api, monkeypatch) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    first = _bind(operator, key="backdated-first")
    ref = first.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="backdated-advance").status_code == 200
    third = _bind(operator, fact="f2", key="backdated-third")
    assert third.status_code == 200

    raw = sqlite3.connect(db._db_path)
    try:
        raw.execute("PRAGMA foreign_keys = OFF")
        for trigger in (
            "evidence_condition_versions_immutable",
            "evidence_condition_versions_delete_guard",
            "fact_condition_assertions_immutable",
            "fact_condition_assertions_delete_guard",
            "evidence_events_update_guard",
        ):
            raw.execute(f"DROP TRIGGER {trigger}")
        original_payload = json.loads(
            raw.execute(
                "SELECT payload_json FROM events WHERE project_id = 'p1' AND event_seq = 1"
            ).fetchone()[0]
        )
        original_payload["event_seq"] = 3
        raw.execute("DELETE FROM fact_condition_assertions WHERE project_id = 'p1' AND event_seq = 3")
        raw.execute("DELETE FROM evidence_condition_versions WHERE project_id = 'p1' AND event_seq = 3")
        raw.execute(
            "UPDATE evidence_condition_versions SET event_seq = 3 "
            "WHERE project_id = 'p1' AND event_seq = 1"
        )
        raw.execute(
            "UPDATE fact_condition_assertions SET event_seq = 3 "
            "WHERE project_id = 'p1' AND event_seq = 1"
        )
        raw.execute(
            "UPDATE events SET type = 'test', payload_json = '{}' "
            "WHERE project_id = 'p1' AND event_seq = 1"
        )
        raw.execute(
            "UPDATE events SET payload_json = ? WHERE project_id = 'p1' AND event_seq = 3",
            (json.dumps(original_payload, separators=(",", ":"), sort_keys=True),),
        )
        raw.commit()
    finally:
        raw.close()

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        response = client.get("/projects/p1")
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"


@pytest.mark.parametrize(
    ("failure", "status_code", "code"),
    [
        ("history", 409, "INVALID_EVIDENCE_HISTORY"),
        ("budget", 413, "EVIDENCE_PROJECTION_TOO_LARGE"),
    ],
)
def test_evidence_free_detail_bypasses_only_projection(
    evidence_api, monkeypatch, failure, status_code, code,
) -> None:
    operator, _, _ = evidence_api
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-internal")
    assert _bind(operator, key=f"evidence-free-{failure}").status_code == 200
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO hints (id, project_id, content, creator, created_at) "
            "VALUES ('h1', 'p1', 'refreshed operator guidance', 'operator', "
            "'2026-01-01T00:00:00Z')"
        )

    with TestClient(
        production_app,
        base_url="https://testserver",
        headers={"X-Cairn-Internal-Token": "test-internal"},
        raise_server_exceptions=False,
    ) as client:
        healthy = client.get("/projects/p1")
        healthy_evidence_free = client.get("/projects/p1?include_evidence=false")
        assert healthy.status_code == healthy_evidence_free.status_code == 200
        expected = healthy.json()
        expected.pop("evidence")
        assert healthy_evidence_free.json() == expected

        if failure == "history":
            with db.get_conn() as conn:
                conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
                conn.execute(
                    "UPDATE evidence_condition_versions SET scope_label = CAST(X'80' AS TEXT) "
                    "WHERE project_id = 'p1'"
                )
        else:
            monkeypatch.setattr(evidence_service, "_MAX_EVIDENCE_OUTPUT_ENTRIES", 1)

        ordinary = client.get("/projects/p1")
        evidence_free = client.get("/projects/p1?include_evidence=false")

    assert ordinary.status_code == status_code
    assert ordinary.json()["detail"]["code"] == code
    assert evidence_free.status_code == 200
    body = evidence_free.json()
    assert body == expected
    assert body["project"]["status"] == "active"
    assert body["hints"][0]["content"] == "refreshed operator guidance"
    assert body["goals"][0]["id"] == "g1"
    assert body["steps"][0]["from"] == ["f1"]
    assert next(fact for fact in body["facts"] if fact["id"] == "f2")[
        "source_fact_ids"
    ] == ["f1"]


def test_path_id_budget_rejects_below_entry_limits(evidence_api) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="path-budget")
    ref = bound.json()["condition_ref"]
    assert _advance(operator, ref["scope_id"], 1, key="path-budget-a").status_code == 200
    facts = [Fact(id="f1", description="root", kind="observation")]
    previous = "f1"
    for index in range(1, 257):
        fact_id = f"p{index:03d}"
        facts.append(
            Fact(
                id=fact_id,
                description="inference",
                kind="inference",
                source_fact_ids=[previous],
            )
        )
        previous = fact_id
    assert len(facts) + 1 < evidence_service._MAX_EVIDENCE_OUTPUT_ENTRIES
    assert len(facts) < evidence_service._MAX_EVIDENCE_REVIEW_ENTRIES
    assert sum(range(1, len(facts) + 1)) > evidence_service._MAX_EVIDENCE_PATH_IDS
    with db.get_conn() as conn:
        with pytest.raises(Exception) as caught:
            evidence_service.build_evidence_view(conn, "p1", facts=facts, steps=[])
    assert caught.value.status_code == 413
    assert caught.value.detail["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"


def test_wide_fanout_is_deterministic_under_reversed_input(evidence_api) -> None:
    operator, _, _ = evidence_api
    first = _bind(operator, fact="f1", key="fanout-root-1", label="one")
    second = _bind(operator, fact="f2", key="fanout-root-2", label="two")
    assert first.status_code == second.status_code == 200
    assert _advance(
        operator, first.json()["condition_ref"]["scope_id"], 1, key="fanout-a1"
    ).status_code == 200
    assert _advance(
        operator, second.json()["condition_ref"]["scope_id"], 1, key="fanout-a2"
    ).status_code == 200
    leaves = [
        Fact(
            id=f"wide{index:04d}",
            description="wide",
            kind="inference",
            source_fact_ids=["f2", "f1"],
        )
        for index in range(500)
    ]
    roots = [
        Fact(id="f1", description="one", kind="observation"),
        Fact(id="f2", description="two", kind="observation"),
    ]
    with db.get_conn() as conn:
        forward = evidence_service.build_evidence_view(
            conn, "p1", facts=roots + leaves, steps=[]
        )
        reversed_input = evidence_service.build_evidence_view(
            conn,
            "p1",
            facts=list(reversed(roots + [
                leaf.model_copy(update={"source_fact_ids": list(reversed(leaf.source_fact_ids))})
                for leaf in leaves
            ])),
            steps=[],
        )
    assert reversed_input.model_dump(mode="json") == forward.model_dump(mode="json")
    assessments = {item.fact_id: item for item in forward.fact_assessments}
    assert assessments["wide0499"].review.root_fact_id == "f1"
    assert assessments["wide0499"].review.path_fact_ids == ["f1", "wide0499"]


def test_fresh_bind_and_advance_reject_whitespace_stored_label_without_writes(
    evidence_api,
) -> None:
    operator, _, _ = evidence_api
    bound = _bind(operator, key="blank-label-origin")
    assert bound.status_code == 200
    ref = bound.json()["condition_ref"]
    with db.get_conn() as conn:
        conn.execute("DROP TRIGGER evidence_condition_versions_immutable")
        conn.execute(
            "UPDATE evidence_condition_versions SET scope_label = '   ' "
            "WHERE project_id = 'p1' AND scope_id = ?",
            (ref["scope_id"],),
        )
    before = _counts_and_revisions()
    bind = _bind(
        operator,
        fact="f2",
        key="blank-label-bind",
        label=None,
        ref=ref,
    )
    advance = _advance(
        operator,
        ref["scope_id"],
        1,
        key="blank-label-advance",
    )
    for response in (bind, advance):
        assert response.status_code == 409
        assert response.json()["detail"]["code"] == "INVALID_EVIDENCE_HISTORY"
    assert _counts_and_revisions() == before
