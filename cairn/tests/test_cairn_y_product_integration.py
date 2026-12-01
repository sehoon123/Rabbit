from __future__ import annotations

import json

import pytest
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from cairn.server import db, report_agent_service
from cairn.server.finding_projection import sync_project_findings
from cairn.server.report_agent_service import _apply_enrichments, _load_project_material
from cairn.server.routers import findings, steps


def _host_actor(request: Request) -> None:
    request.state.actor_id = "service:dispatcher"
    request.state.auth_kind = "internal"


def _client(temp_db) -> TestClient:
    app = FastAPI()
    app.include_router(steps.router, dependencies=[Depends(_host_actor)])
    app.include_router(findings.router)
    return TestClient(app)


def _seed_project(*, with_step: bool = True) -> None:
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, created_at) VALUES ('p1', 'Rabbit', 'active', '2026-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES ('origin', 'p1', 'initial context')"
        )
        conn.execute(
            "INSERT INTO goals (id, project_id, description, status, priority, created_at) "
            "VALUES ('g001', 'p1', 'finish the search', 'active', 0, '2026-01-01T00:00:00Z')"
        )
        if with_step:
            conn.execute(
                "INSERT INTO steps (id, project_id, description, goal_id, creator, created_at) "
                "VALUES ('s001', 'p1', 'inspect one branch', 'g001', 'Decide', '2026-01-01T00:00:01Z')"
            )
            conn.execute("INSERT INTO step_sources VALUES ('s001', 'p1', 'origin')")


def test_execute_conclusion_atomically_creates_fact_finding_and_product_projection(temp_db):
    _seed_project()
    client = _client(temp_db)
    claim = client.post(
        "/projects/p1/steps/s001/claim",
        headers={"Idempotency-Key": "product-claim"},
        json={"worker": "worker-1"},
    )
    headers = {
        "Idempotency-Key": "product-conclude",
        "X-Rabbit-Execution-Id": claim.headers["X-Rabbit-Execution-Id"],
        "X-Rabbit-Project-Epoch": claim.headers["X-Rabbit-Project-Epoch"],
        "X-Rabbit-Generation": claim.headers["X-Rabbit-Generation"],
    }
    response = client.post(
        "/projects/p1/steps/s001/conclude",
        headers=headers,
        json={
            "worker": "worker-1",
            "description": "reproducible result",
            "finding": {
                "title": "confirmed issue",
                "description": "structured evidence",
                "severity": "high",
                "kind": "security_vulnerability",
                "data": {"proof": "packet-1"},
            },
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["step"]["to"] == body["fact"]["id"]
    assert body["finding"]["fact_id"] == body["fact"]["id"]

    with db.get_conn() as conn:
        projected = conn.execute(
            "SELECT finding_id, fact_id, title FROM vulnerabilities WHERE project_id='p1'"
        ).fetchone()
        finding = conn.execute(
            "SELECT verification_status FROM findings WHERE project_id='p1'"
        ).fetchone()
    assert finding["verification_status"] == "candidate"
    assert dict(projected) == {
        "finding_id": body["finding"]["id"],
        "fact_id": body["fact"]["id"],
        "title": "confirmed issue",
    }


def test_legacy_projection_status_does_not_establish_verification(temp_db):
    _seed_project(with_step=False)
    response = _client(temp_db).post(
        "/projects/p1/findings",
        json={
            "title": "Synthetic finding",
            "description": "Fixture without independent evidence",
            "severity": "low",
            "kind": "vulnerability",
            "fact_id": "origin",
        },
    )
    assert response.status_code == 201, response.text

    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT status, fact_id, source_intent_id, proof_packets_json "
            "FROM vulnerabilities WHERE project_id = 'p1' AND finding_id = ?",
            (response.json()["id"],),
        ).fetchone()
    assert row is not None
    assert (row["status"], row["fact_id"], row["source_intent_id"]) == ("confirmed", "origin", None)
    assert json.loads(row["proof_packets_json"]) == []


def test_non_reportable_finding_never_enters_product_projection(temp_db):
    _seed_project(with_step=False)
    response = _client(temp_db).post(
        "/projects/p1/findings",
        json={
            "title": "useful observation",
            "description": "not a report item",
            "severity": "info",
            "kind": "observation",
            "fact_id": "origin",
        },
    )
    assert response.status_code == 201
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM vulnerabilities").fetchone()[0] == 0


def test_multiple_native_findings_can_reference_one_fact(temp_db):
    _seed_project(with_step=False)
    client = _client(temp_db)
    for title in ("first", "second"):
        response = client.post(
            "/projects/p1/findings",
            json={
                "title": title,
                "description": f"{title} evidence",
                "severity": "medium",
                "kind": "vulnerability",
                "fact_id": "origin",
            },
        )
        assert response.status_code == 201, response.text
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM vulnerabilities").fetchone()[0] == 2


def test_report_agent_only_enriches_existing_findings_and_projection_is_stable(temp_db):
    _seed_project(with_step=False)
    client = _client(temp_db)
    native = client.post(
        "/projects/p1/findings",
        json={
            "title": "native title",
            "description": "native evidence",
            "severity": "low",
            "kind": "security_vulnerability",
            "fact_id": "origin",
        },
    ).json()

    _apply_enrichments(
        "p1",
        [
            {"finding_id": "invented", "title": "must not exist"},
            {"finding_id": native["id"], "title": "polished title", "proof": "same evidence"},
        ],
    )
    with db.get_conn() as conn:
        sync_project_findings(conn, "p1")
        row = conn.execute(
            "SELECT title, severity FROM vulnerabilities WHERE finding_id = ?",
            (native["id"],),
        ).fetchone()
        finding_count = conn.execute("SELECT COUNT(*) FROM findings").fetchone()[0]
        data = json.loads(
            conn.execute("SELECT data_json FROM findings WHERE id = ?", (native["id"],)).fetchone()[0]
        )
    assert finding_count == 1
    # 보고서 보강은 원본 Finding의 제품 프로젝션을 덮어쓰지 않는다.
    assert dict(row) == {"title": "native title", "severity": "low"}
    assert data["report_enrichment"]["title"] == "polished title"


def test_report_agent_prompts_for_korean_narrative_without_translating_raw_material(monkeypatch):
    material = {
        "project": {"id": "p1", "name": "Rabbit"},
        "facts": [{"id": "f1", "description": "原始证据保持不变"}],
        "steps": [],
        "findings": [
            {
                "id": "finding-1",
                "title": "原始标题",
                "description": "原始描述",
                "severity": "high",
                "data": {},
            }
        ],
        "evidence_artifacts": [],
    }
    captured = {}

    def capture(**kwargs):
        captured.update(kwargs)
        return '{"enrichments":[]}'

    monkeypatch.setattr(report_agent_service, "_request_model_json", capture)

    assert report_agent_service._analyze_with_model(material, object()) == []
    assert "한국어" in captured["system"]
    assert "原始证据保持不变" in captured["user"]
    assert "原始标题" in captured["user"]


def test_legacy_project_rejects_and_skips_report_enrichment(temp_db, monkeypatch):
    _seed_project(with_step=False)
    native = _client(temp_db).post(
        "/projects/p1/findings",
        json={
            "title": "native title",
            "description": "native evidence",
            "severity": "low",
            "kind": "security_vulnerability",
            "fact_id": "origin",
        },
    ).json()
    with db.get_conn() as conn:
        before = conn.execute(
            "SELECT data_json FROM findings WHERE id = ?", (native["id"],)
        ).fetchone()[0]
        conn.execute(
            "UPDATE projects SET protocol_mode = 'legacy', status = 'stopped' WHERE id = 'p1'"
        )

    analyzed: list[str] = []
    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", object)
    monkeypatch.setattr(
        report_agent_service,
        "_analyze_with_model",
        lambda material, _profile: analyzed.append(material["project"]["id"]),
    )
    report_agent_service._sync_changed_projects()
    assert analyzed == []

    with pytest.raises(HTTPException, match="explicit strict_v1 upgrade"):
        _apply_enrichments(
            "p1", [{"finding_id": native["id"], "title": "must not be stored"}]
        )
    with db.get_conn() as conn:
        after = conn.execute(
            "SELECT data_json FROM findings WHERE id = ?", (native["id"],)
        ).fetchone()[0]
    assert after == before


def test_fact_text_alone_is_not_sent_as_a_report_candidate(temp_db):
    _seed_project(with_step=False)
    material = _load_project_material("p1", "Rabbit")
    assert material["facts"]
    assert material["findings"] == []
