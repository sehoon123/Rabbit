from __future__ import annotations

from contextlib import contextmanager
import json
from pathlib import Path
import threading

import pytest
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.prompting import load_prompt
from cairn.server import db, finding_projection, report_agent_service
from cairn.server.finding_projection import sync_project_findings
from cairn.server.report_agent_service import _apply_enrichments
from cairn.server.routers import findings, steps, vulnerabilities


def _host_actor(request: Request) -> None:
    request.state.actor_id = "service:dispatcher"
    request.state.auth_kind = "internal"


def _client(temp_db, *, raise_server_exceptions: bool = True) -> TestClient:
    app = FastAPI()
    app.include_router(steps.router, dependencies=[Depends(_host_actor)])
    app.include_router(findings.router)
    app.include_router(vulnerabilities.router)
    return TestClient(app, raise_server_exceptions=raise_server_exceptions)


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


@pytest.fixture
def report_sweep(monkeypatch):
    monkeypatch.setattr(report_agent_service, "_projection_fingerprints", {})
    monkeypatch.setattr(report_agent_service, "_successful_fingerprints", {})
    monkeypatch.setattr(report_agent_service, "_stop", threading.Event())
    return report_agent_service._sync_changed_projects


def _native_finding(client, *, fact_id: str, title: str) -> str:
    response = client.post(
        "/projects/p1/findings",
        json={"title": title, "description": "Recorded evidence", "severity": "low",
              "kind": "vulnerability", "fact_id": fact_id},
    )
    assert response.status_code == 201, response.text
    return response.json()["id"]


def test_report_agent_only_projects_changed_findings_without_a_model(temp_db, monkeypatch, report_sweep):
    _seed_project(with_step=False)
    client = _client(temp_db)
    changed = _native_finding(client, fact_id="origin", title="Original title")
    unchanged = _native_finding(client, fact_id="origin", title="Stable title")
    trace = []

    @contextmanager
    def traced_connection():
        with db.get_conn() as conn:
            conn.set_trace_callback(trace.append)
            yield conn

    def writes():
        return [statement for statement in trace if statement.strip().upper().startswith((
            "INSERT", "UPDATE", "DELETE", "REPLACE",
        ))]

    monkeypatch.setattr(report_agent_service, "get_conn", traced_connection)
    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", lambda: None)
    report_sweep()  # Even cold, an already-correct projection must not churn.
    report_sweep()
    assert writes() == []

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET title = ?, data_json = ? WHERE project_id = 'p1' AND id = ?",
            ("Changed title", '{"proof":"Updated record"}', changed),
        )
    report_sweep()
    upserts = [statement for statement in writes() if "INSERT INTO vulnerabilities" in statement]
    assert len(upserts) == 1
    assert f"'{changed}'" in upserts[0] and f"'{unchanged}'" not in upserts[0]
    with db.get_conn() as conn:
        row = conn.execute(
            "SELECT title, evidence_json FROM vulnerabilities WHERE project_id = 'p1' AND finding_id = ?",
            (changed,),
        ).fetchone()
        assert (row["title"], json.loads(row["evidence_json"])) == ("Changed title", ["Updated record"])

    trace.clear()
    report_sweep()
    assert writes() == []
    with db.get_conn() as conn:
        conn.execute("DELETE FROM findings WHERE project_id = 'p1' AND id = ?", (changed,))
    report_sweep()
    with db.get_conn() as conn:
        assert conn.execute("SELECT finding_id FROM vulnerabilities").fetchone()[0] == unchanged
        assert conn.execute("SELECT finding_id FROM vulnerability_identity_material").fetchone()[0] == unchanged


def test_legacy_uppercase_finding_severity_projects_both_rows_without_retry(temp_db, monkeypatch, report_sweep):
    _seed_project(with_step=False)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO findings (id, project_id, title, description, severity, kind, fact_id, created_at) "
            "VALUES ('legacy-high', 'p1', 'Legacy record', 'Saved observation', 'HIGH', "
            "'vulnerability', 'origin', '2026-01-01T00:00:01Z')"
        )
    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", lambda: None)
    report_sweep()
    with db.get_conn() as conn:
        [(projected, identity, cohort, native)] = conn.execute(
            "SELECT v.severity, m.severity, m.cohort_id, f.severity "
            "FROM findings f JOIN vulnerabilities v ON v.project_id = f.project_id AND v.finding_id = f.id "
            "JOIN vulnerability_identity_material m ON m.project_id = f.project_id AND m.finding_id = f.id "
            "WHERE f.project_id = 'p1' AND f.id = 'legacy-high'"
        ).fetchall()
    assert (projected, identity, native) == ("high", "high", "HIGH")
    assert cohort.startswith(finding_projection.FINDING_COHORT_PREFIX)
    with monkeypatch.context() as patch:
        patch.setattr(finding_projection, "_sync_finding_projection", lambda *_a, **_kw: pytest.fail("reprojected"))
        report_sweep()

    client = _client(temp_db, raise_server_exceptions=False)
    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"})
    summary = client.get("/api/vulnerabilities/summary")
    assert listed.status_code == summary.status_code == 200, (listed.text, summary.text)
    [finding] = listed.json()
    assert (finding["finding_id"], finding["severity"]) == ("legacy-high", "high")
    assert summary.json() == {"critical": 0, "high": 1, "medium": 0, "low": 0}


def test_report_agent_fingerprints_only_the_finding_and_linked_evidence(temp_db, monkeypatch, report_sweep):
    _seed_project()
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO facts (id, project_id, description) VALUES (?, 'p1', ?)",
            [("result", "Linked outcome"), ("other", "A different Finding's outcome")],
        )
        conn.execute(
            "UPDATE steps SET to_fact_id = 'result', concluded_at = '2026-01-01T00:00:02Z' "
            "WHERE project_id = 'p1' AND id = 's001'"
        )
    client = _client(temp_db)
    first = _native_finding(client, fact_id="result", title="First")
    second = _native_finding(client, fact_id="other", title="Second")
    calls = []

    def fake_model(*, system, user, profile):
        material = json.loads(user.split("\n\n", 1)[1])
        calls.append(material)
        finding = material["findings"][0]
        target = finding["id"]
        return json.dumps({"enrichments": [
            {"finding_id": target, "title": f"Edited {finding['title']}"},
            {"finding_id": second if target == first else first, "title": "Outside scope"},
        ]})

    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", object)
    monkeypatch.setattr(report_agent_service, "_request_model_json", fake_model)
    report_sweep()
    assert {tuple(item["id"] for item in call["findings"]) for call in calls} == {(first,), (second,)}
    material = next(call for call in calls if call["findings"][0]["id"] == first)
    assert [fact["id"] for fact in material["facts"]] == ["origin", "result"]
    assert [step["id"] for step in material["steps"]] == ["s001"]
    assert next(call for call in calls if call["findings"][0]["id"] == second)["steps"] == []
    calls.clear()

    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('new', 'p1', 'Unrelated Fact')")
        conn.execute(
            "INSERT INTO steps (id, project_id, description, creator, to_fact_id, created_at, concluded_at) "
            "VALUES ('s002', 'p1', 'Unrelated Step', 'fixture', 'new', '2026-01-02', '2026-01-03')"
        )
        conn.execute(
            "INSERT INTO report_evidence_artifacts "
            "(id, project_id, fact_id, kind, filename, mime_type, content, sha256, created_at) "
            "VALUES ('image', 'p1', 'new', 'screenshot', 'image.png', 'image/png', X'01', 'fixture-hash', '2026-01-03')"
        )
    report_sweep()
    assert calls == []

    with db.get_conn() as conn:
        conn.execute("UPDATE facts SET description = 'Updated linked outcome' WHERE project_id = 'p1' AND id = 'result'")
        conn.execute("UPDATE report_evidence_artifacts SET fact_id = 'result' WHERE id = 'image'")
    report_sweep()
    assert len(calls) == 1
    assert calls[0]["findings"][0]["id"] == first
    assert "report_enrichment" not in calls[0]["findings"][0]["data"]
    assert calls[0]["evidence_artifacts"][0]["id"] == "image"
    with db.get_conn() as conn:
        titles = [json.loads(row["data_json"])["report_enrichment"]["title"] for row in conn.execute(
            "SELECT data_json FROM findings ORDER BY title"
        )]
        process = conn.execute("SELECT process_json FROM vulnerabilities WHERE finding_id = ?", (first,)).fetchone()
    assert titles == ["Edited First", "Edited Second"]
    assert json.loads(process[0])[-1]["description"] == "Updated linked outcome"


def test_report_agent_reuses_enriched_findings_after_restart(temp_db, monkeypatch, report_sweep):
    _seed_project(with_step=False)
    client = _client(temp_db)
    finding_ids = {
        _native_finding(client, fact_id="origin", title=title) for title in ("First", "Second")
    }
    calls = []

    def analyze(material, _profile):
        finding_id = material["findings"][0]["id"]
        calls.append(finding_id)
        return [{"finding_id": finding_id, "title": "Prepared report entry"}]

    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", object)
    monkeypatch.setattr(report_agent_service, "_analyze_with_model", analyze)
    report_sweep()
    assert len(calls) == 2 and set(calls) == finding_ids
    calls.clear()

    # Restart with no volatile projection or model-call history.
    monkeypatch.setattr(report_agent_service, "_projection_fingerprints", {})
    monkeypatch.setattr(report_agent_service, "_successful_fingerprints", {})
    report_sweep()
    assert calls == []


def test_fact_text_alone_is_not_sent_as_a_report_candidate(temp_db, monkeypatch, report_sweep):
    _seed_project(with_step=False)
    monkeypatch.setattr(report_agent_service, "_resolve_report_composer_profile", object)
    monkeypatch.setattr(report_agent_service, "_request_model_json", lambda **_: pytest.fail("Fact-only model call"))
    report_sweep()


def _finding_write_request(client, entrypoint: str, data: dict) -> tuple[str, dict, dict]:
    finding = {
        "title": "Saved record",
        "description": "Observation from the record",
        "severity": "low",
        "kind": "security_vulnerability",
        "data": data,
    }
    if entrypoint == "create":
        return "/projects/p1/findings", {}, {**finding, "fact_id": "origin"}
    claim = client.post(
        "/projects/p1/steps/s001/claim",
        headers={"Idempotency-Key": "finding-data-claim"},
        json={"worker": "worker-1"},
    )
    assert claim.status_code == 200, claim.text
    headers = {
        key: claim.headers[key] for key in (
            "X-Rabbit-Execution-Id", "X-Rabbit-Project-Epoch", "X-Rabbit-Generation",
        )
    }
    headers["Idempotency-Key"] = "finding-data-conclude"
    return "/projects/p1/steps/s001/conclude", headers, {
        "worker": "worker-1", "description": "Read the saved record", "finding": finding,
    }


@pytest.mark.parametrize("prompt_name", ["execute.md", "execute_conclude.md"])
def test_default_finding_example_projects_one_cohort_and_keeps_both_native_rows(temp_db, prompt_name):
    _seed_project()
    client = _client(temp_db)
    example = next(line for line in load_prompt("default", prompt_name).splitlines() if '"finding":' in line)
    kind, payload = validate_execute_payload(json.loads(example))
    assert kind == "fact" and payload is not None
    finding = payload["finding"]
    first = client.post("/projects/p1/findings", json={**finding, "fact_id": "origin"})
    assert first.status_code == 201, first.text
    path, headers, body = _finding_write_request(client, "conclude", finding["data"])
    second = client.post(path, headers=headers, json={**body, "finding": finding})
    assert second.status_code == 200, second.text

    native = client.get("/projects/p1/findings")
    assert native.status_code == 200, native.text
    assert {row["id"]: row["data"] for row in native.json()} == {
        first.json()["id"]: finding["data"], second.json()["finding"]["id"]: finding["data"],
    }
    report = client.get("/api/vulnerabilities", params={"project_id": "p1"})
    assert report.status_code == 200, report.text
    [cohort] = report.json()
    assert set(cohort["related_fact_ids"]) == {"origin", second.json()["fact"]["id"]}


def _finding_write_state() -> dict[str, list[tuple]]:
    tables = (
        "projects", "steps", "executions", "facts", "findings", "vulnerabilities",
        "vulnerability_identity_material", "events", "receipts",
    )
    with db.get_conn() as conn:
        return {
            table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
            for table in tables
        }


@pytest.mark.parametrize("entrypoint", ["create", "conclude"])
@pytest.mark.parametrize(("field", "value"), [
    pytest.param("evidence", 7, id="evidence-number"),
    pytest.param("evidence", "one evidence string", id="evidence-string"),
    pytest.param("evidence", ["retained text", 7], id="evidence-non-text-member"),
    pytest.param("evidence", None, id="evidence-null"),
    pytest.param("remediation", True, id="remediation-boolean"),
    pytest.param("remediation", "one recommendation", id="remediation-string"),
    pytest.param("remediation", [False], id="remediation-non-text-member"),
    pytest.param("proof_packets", [7], id="proof-packets-non-object-member"),
    pytest.param("proof_packets", {"note": "record"}, id="proof-packets-not-a-list"),
    pytest.param("proof_packets", [{"response": 7}], id="proof-packets-non-text-value"),
    pytest.param("proof_packets", [{"response": "record"}, {"note": {}}], id="proof-packets-mixed-list"),
    pytest.param("location", 7, id="location-number"),
    pytest.param("proof", ["text"], id="proof-list"),
    pytest.param("impact", True, id="impact-boolean"),
    pytest.param("endpoint", [], id="endpoint-list"),
    pytest.param("vulnerability_class", 7, id="class-number"),
    pytest.param("affected_location", False, id="affected-location-boolean"),
    pytest.param("input_point", {}, id="input-point-object"),
    pytest.param("permission_condition", [], id="permission-condition-list"),
    pytest.param("url", {}, id="url-object"),
    pytest.param("report_enrichment", True, id="report-enrichment-boolean"),
    pytest.param("report_enrichment", {"remediation": True}, id="report-enrichment-remediation-boolean"),
    pytest.param("report_enrichment", {"_evidence_fingerprint": "0" * 64, "title": 7},
                 id="invalid-title-with-fingerprint"),
])
def test_finding_write_rejects_invalid_reserved_fields_without_mutating_state(temp_db, entrypoint, field, value):
    _seed_project(with_step=entrypoint == "conclude")
    client = _client(temp_db, raise_server_exceptions=False)
    path, headers, body = _finding_write_request(client, entrypoint, {field: value})
    before = _finding_write_state()

    response = client.post(path, headers=headers, json=body)

    assert response.status_code == 422, response.text
    assert field in response.json()["detail"]
    assert _finding_write_state() == before


@pytest.mark.parametrize("entrypoint", ["create", "conclude"])
def test_finding_write_strips_only_the_server_fingerprint_from_read_data(temp_db, entrypoint):
    _seed_project(with_step=entrypoint == "conclude")
    client = _client(temp_db)
    source_id = _native_finding(client, fact_id="origin", title="Enriched source")
    enrichment = {"title": "Prepared report entry", "evidence_status": "complete"}
    fingerprint = "a" * 64
    _apply_enrichments(
        "p1", [{"finding_id": source_id, **enrichment}], evidence_fingerprints={source_id: fingerprint},
    )
    source, = client.get("/projects/p1/findings").json()
    assert source["data"] == {"report_enrichment": {**enrichment, "_evidence_fingerprint": fingerprint}}

    path, headers, body = _finding_write_request(client, entrypoint, source["data"])
    written = client.post(path, headers=headers, json=body)
    assert written.status_code == (201 if entrypoint == "create" else 200), written.text
    created = written.json() if entrypoint == "create" else written.json()["finding"]
    assert created["data"] == {"report_enrichment": enrichment}
    assert {f["id"]: f["data"] for f in client.get("/projects/p1/findings").json()} == {
        source_id: source["data"], created["id"]: created["data"],
    }
    if entrypoint == "conclude":
        replay = client.post(path, headers=headers, json=body)
        assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert replay.content == written.content


def test_finding_protocol_documents_output_only_enrichment_fingerprint():
    protocol = Path(__file__).resolve().parents[2] / "docs/specs/server-protocol.md"
    section = protocol.read_text(encoding="utf-8").split("### Finding\n", 1)[1].split("\n### ", 1)[0]
    field, = (line for line in section.splitlines() if "`report_enrichment._evidence_fingerprint`" in line)
    assert "服务端管理" in field and "output-only" in field and "忽略" in field


@pytest.mark.parametrize("entrypoint", ["create", "conclude"])
def test_finding_write_preserves_valid_reserved_fields_and_custom_data(temp_db, entrypoint):
    _seed_project(with_step=entrypoint == "conclude")
    client = _client(temp_db)
    packet = {"title": "Saved sample", "request": "Record label", "response": "Stored reply", "note": ""}
    data = {
        "evidence": ["  Intact recorded text  ", "한 줄 전체"],
        "location": "Saved archive", "proof": "Source note", "impact": "One record affected",
        "remediation": ["Update the archive"], "proof_packets": [packet],
        "endpoint": "https://example.test/records", "vulnerability_class": "record-exposure",
        "input_point": None, "permission_condition": "reader", "affected_location": "archive",
        "url": "https://example.test/records", "report_enrichment": {"title": "Report title"},
        "custom": {"evidence": 7, "proof_packets": [False, None]},
    }
    path, headers, body = _finding_write_request(client, entrypoint, data)
    response = client.post(path, headers=headers, json=body)
    assert response.status_code == (201 if entrypoint == "create" else 200), response.text
    saved, = client.get("/projects/p1/findings").json()
    assert saved["data"] == data
    with db.get_conn() as conn:
        finding, = conn.execute("SELECT data_json FROM findings")
        projection, = conn.execute("SELECT evidence_json, proof_packets_json FROM vulnerabilities")
    assert json.loads(finding["data_json"]) == data
    assert json.loads(projection["evidence_json"]) == [
        *data["evidence"], data["location"], data["proof"], data["impact"], *data["remediation"],
    ]
    assert json.loads(projection["proof_packets_json"]) == [packet]
    listed, = client.get("/api/vulnerabilities").json()
    assert listed["finding_id"] == saved["id"]
    assert set(data["evidence"]) <= set(listed["evidence"])
    assert listed["proof_packets"] == [packet]


@pytest.fixture
def legacy_reserved_finding_rows(temp_db):
    _seed_project(with_step=False)
    client = _client(temp_db, raise_server_exceptions=False)
    rows = {
        "legacy string evidence": ({"evidence": "old text", "location": "Saved context"},
                                   [*dict.fromkeys("oldtext"), "Saved context"]),
        "legacy numeric packet": ({"evidence": ["Intact note"], "proof_packets": [7],
                                   "report_enrichment": {"title": "Saved report", "remediation": True}},
                                  ["Intact note"]),
        "legacy numeric evidence": ({"evidence": 7, "proof": "Saved excerpt"}, ["Saved excerpt"]),
        "legacy boolean remediation": ({"remediation": True, "evidence": ["Surviving note"]}, ["Surviving note"]),
        "healthy finding": ({"evidence": ["Independent note"], "proof_packets": [{"response": "Saved reply"}]},
                            ["Independent note"]),
    }
    originals = {}
    for title, (data, cached_evidence) in rows.items():
        created = client.post("/projects/p1/findings", json={
            "title": title, "description": "Record description", "severity": "low",
            "kind": "vulnerability", "fact_id": "origin",
        })
        assert created.status_code == 201, created.text
        finding_id = created.json()["id"]
        originals[finding_id] = json.dumps(data)
        with db.get_conn() as conn:
            conn.execute("UPDATE findings SET data_json = ? WHERE id = ?", (originals[finding_id], finding_id))
            conn.execute(
                "UPDATE vulnerabilities SET evidence_json = ?, proof_packets_json = ? WHERE finding_id = ?",
                (json.dumps(cached_evidence), json.dumps(data.get("proof_packets", [])), finding_id),
            )
    return client, originals


@pytest.mark.parametrize("rebuild_projection", [False, True], ids=["stored-projection", "rebuilt-projection"])
def test_vulnerability_list_and_summary_keep_legacy_findings_with_malformed_fields(
    legacy_reserved_finding_rows, rebuild_projection,
):
    client, originals = legacy_reserved_finding_rows
    if rebuild_projection:
        with db.get_conn() as conn:
            assert sync_project_findings(conn, "p1") == len(originals)
            rebuilt = {
                row["title"]: (json.loads(row["evidence_json"]), json.loads(row["proof_packets_json"]))
                for row in conn.execute("SELECT title, evidence_json, proof_packets_json FROM vulnerabilities")
            }
        assert rebuilt == {
            "legacy string evidence": (["Saved context"], []),
            "legacy numeric packet": (["Intact note"], []),
            "legacy numeric evidence": (["Saved excerpt"], []),
            "legacy boolean remediation": (["Surviving note"], []),
            "healthy finding": (["Independent note"], [{"response": "Saved reply"}]),
        }

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"})
    summary = client.get("/api/vulnerabilities/summary")
    assert listed.status_code == summary.status_code == 200, (listed.text, summary.text)
    assert summary.json() == {"critical": 0, "high": 0, "medium": 0, "low": len(originals)}
    assert {row["finding_id"] for row in listed.json()} == set(originals)
    by_title = {row["title"]: row for row in listed.json()}
    assert set(by_title["legacy string evidence"]["evidence"]) == {"Record description", "Saved context"}
    assert "Saved excerpt" in by_title["legacy numeric evidence"]["evidence"]
    assert "Surviving note" in by_title["legacy boolean remediation"]["evidence"]
    packet_row = by_title["legacy numeric packet"]
    assert "Intact note" in packet_row["evidence"]
    assert packet_row["proof_packets"] == []
    assert by_title["healthy finding"]["proof_packets"][0]["response"] == "Saved reply"
    report = client.get(f"/api/vulnerabilities/{packet_row['id']}/report")
    assert report.status_code == 200, report.text
    assert report.json()["title"] == "Saved report"
    native = client.get("/projects/p1/findings")
    assert native.status_code == 200, native.text
    assert {row["id"]: row["data"] for row in native.json()} == {
        key: json.loads(value) for key, value in originals.items()
    }
    with db.get_conn() as conn:
        assert dict(conn.execute("SELECT id, data_json FROM findings")) == originals


@pytest.mark.parametrize("data", [
    pytest.param({"evidence": "legacy text"}, id="legacy-evidence"),
    pytest.param({"report_enrichment": {"_evidence_fingerprint": "former custom field"}}, id="legacy-fingerprint"),
])
def test_conclude_replays_legacy_finding_data_byte_exactly(temp_db, monkeypatch, data):
    _seed_project()
    client = _client(temp_db)
    path, headers, body = _finding_write_request(client, "conclude", data)
    # Seed a receipt from when these keys were ordinary client data.
    with monkeypatch.context() as patch:
        patch.setattr(steps, "writable_finding_data", lambda data: data)
        patch.setattr(steps, "validate_new_finding_data", lambda _data: None)
        first = client.post(path, headers=headers, json=body)
    assert first.status_code == 200, first.text
    assert first.json()["finding"]["data"] == data
    replay = client.post(path, headers=headers, json=body)
    assert replay.status_code == 200, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert replay.content == first.content
    if "report_enrichment" in data:
        body["finding"]["data"] = {"report_enrichment": {"_evidence_fingerprint": "different historical value"}}
        assert client.post(path, headers=headers, json=body).status_code == 409
