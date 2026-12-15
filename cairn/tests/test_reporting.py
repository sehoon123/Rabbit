from __future__ import annotations

import base64
import io
import json
import sqlite3
import zipfile
from html import unescape
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from unittest.mock import MagicMock
from xml.etree import ElementTree as ET

import pytest
import requests
from fastapi.testclient import TestClient

from cairn.server import app as server_app
from cairn.server import db, reporting
from cairn.server.routers import web_api


def _minimal_docx_bytes(placeholder_text: str = "Template Header {{PROJECT_TITLE}} ({{REPORT_DATE}})") -> bytes:
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/word/document.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
        "</Types>"
    )
    rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="word/document.xml"/>'
        "</Relationships>"
    )
    document = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        "<w:body>"
        f"<w:p><w:r><w:t>{placeholder_text}</w:t></w:r></w:p>"
        "<w:sectPr/>"
        "</w:body>"
        "</w:document>"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", rels)
        zf.writestr("word/document.xml", document)
    return buf.getvalue()


def _minimal_png_bytes() -> bytes:
    # Minimal valid 1x1 PNG header + IHDR + IEND for dimension/magic validation.
    return (
        b"\x89PNG\r\n\x1a\n"
        b"\x00\x00\x00\rIHDR\x00\x00\x00\x10\x00\x00\x00\x08\x08\x02\x00\x00\x00\x00\x00\x00\x00"
        b"\x00\x00\x00\x00IEND\xaeB`\x82"
    )


@pytest.fixture
def report_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-report-token")
    db._db_path = None
    db.migrate(tmp_path / "reporting.db")
    with TestClient(server_app.app, headers={"X-Cairn-Internal-Token": "test-report-token"}) as client:
        yield client
    db._db_path = None


def _seed_step_fact_artifact_finding(
    client: TestClient,
    project_id: str,
    *,
    step_desc: str,
    worker: str,
    fact_desc: str,
    artifact_text: str,
    finding_kind: str,
    severity: str,
    title: str,
    finding_desc: str,
    location: str | None = None,
    verification: str | None = None,
    verification_detail: str | None = None,
    fact_kind: str = "observation",
    test_result: str | None = "supported",
) -> dict:
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": step_desc, "creator": "planner"},
    ).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim",
        json={"worker": worker},
    )
    assert claim.status_code == 200
    headers = {k: v for k, v in claim.headers.items() if k.lower().startswith("x-rabbit-")}
    art = client.post(
        f"/projects/{project_id}/artifacts",
        headers={**headers, "Idempotency-Key": f"art-{step['id']}"},
        json={
            "kind": "tool_output",
            "media_type": "text/markdown",
            "content_base64": base64.b64encode(artifact_text.encode("utf-8")).decode("ascii"),
            "redaction": "none",
            "provenance": {"source": "model_response"},
        },
    ).json()
    full_fact = f"{fact_desc[:120]}\n[Full output: artifact/{art['artifact_id']}]"
    fact = client.post(
        f"/projects/{project_id}/steps/{step['id']}/facts",
        headers={**headers, "Idempotency-Key": f"fact-{step['id']}"},
        json={
            "description": full_fact,
            "kind": fact_kind,
            "source_fact_ids": ["origin"],
            "artifact_ids": [art["artifact_id"]],
            "test_result": test_result,
            "test": {
                "key": f"check-{step['id']}",
                "question": "Does the target exhibit the tested issue?",
                "method": "Controlled verification with baseline comparison",
                "condition_fact_ids": ["origin"],
            },
        },
    ).json()
    finding = client.post(
        f"/projects/{project_id}/findings",
        json={
            "step_id": step["id"],
            "fact_id": fact["id"],
            "kind": finding_kind,
            "severity": severity,
            "title": title,
            "description": finding_desc,
            "location": location,
            "verification": verification,
            "verification_detail": verification_detail,
        },
    ).json()
    finish_res = client.post(
        f"/projects/{project_id}/steps/{step['id']}/finish",
        headers={**headers, "Idempotency-Key": f"finish-{step['id']}"},
        json={"outcome_fact_id": fact["id"]},
    )
    assert finish_res.status_code == 200
    return {"step": step, "fact": fact, "artifact": art, "finding": finding}


def test_cross_project_ids_filtering_status_and_enrichment(report_client: TestClient):
    p1 = report_client.post(
        "/projects",
        json={"title": "Web API Audit", "origin": "https://api.example.test", "goal": "Audit REST API"},
    ).json()["project"]["id"]
    p2 = report_client.post(
        "/projects",
        json={"title": "Internal Network Audit", "origin": "10.10.20.0/24", "goal": "Audit AD & SMB services"},
    ).json()["project"]["id"]

    s1 = _seed_step_fact_artifact_finding(
        report_client,
        p1,
        step_desc="Check object authorization on /api/v1/orders/{id}",
        worker="worker-api",
        fact_desc="Authenticated user A read user B order details via /api/v1/orders/42.",
        artifact_text=(
            "GET /api/v1/orders/42 HTTP/1.1\r\nHost: api.example.test\r\nAuthorization: Bearer userA\r\n\r\n"
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\r\n{\"owner\":\"userB\",\"total\":99}"
        ),
        finding_kind="security_vulnerability",
        severity="high",
        title="Broken Object Level Authorization on /api/v1/orders/{id}",
        finding_desc="User A accessed another tenant's order record without ownership checks.",
        location="https://api.example.test/api/v1/orders/42",
        verification="GET /api/v1/orders/42 with User A bearer token returned HTTP 200",
        verification_detail="Baseline /api/v1/orders/10 (owned) and foreign /api/v1/orders/42 both returned 200.",
    )
    _seed_step_fact_artifact_finding(
        report_client,
        p2,
        step_desc="Enumerate directory services and signing policies on 10.10.20.5:636",
        worker="worker-net",
        fact_desc="Confirmed LDAPS channel binding is disabled on 10.10.20.5:636.",
        artifact_text="Service check on ldaps://10.10.20.5:636 confirmed missing channel binding enforcement.",
        finding_kind="security_vulnerability",
        severity="medium",
        title="LDAPS Channel Binding Not Enforced",
        finding_desc="Domain controller accepts LDAPS sessions without channel binding tokens.",
        location="ldaps://10.10.20.5:636",
    )
    _seed_step_fact_artifact_finding(
        report_client,
        p2,
        step_desc="Check kernel patch status on host",
        worker="worker-net",
        fact_desc="Kernel package is fully up to date; no escalation path observed.",
        artifact_text="Package changelog confirms security patch is installed.",
        finding_kind="negative_result",
        severity="info",
        title="Host Kernel Patch Baseline Verified",
        finding_desc="Target kernel includes the latest security patches; tested path is mitigated.",
        fact_kind="negative_result",
        test_result="not_observed",
    )

    all_vulns = report_client.get("/api/vulnerabilities").json()
    assert len(all_vulns) == 3
    ids = {v["id"] for v in all_vulns}
    assert f"{p1}:v001" in ids
    assert f"{p2}:v001" in ids
    assert f"{p2}:v002" in ids

    # Ambiguous bare v001 across two projects returns 409 instead of silently picking the wrong one.
    assert report_client.get("/api/vulnerabilities/v001/report").status_code == 409

    # Enriched fields are populated cleanly.
    v_api = next(v for v in all_vulns if v["id"] == f"{p1}:v001")
    assert v_api["source_step_id"] == s1["step"]["id"]
    assert v_api["source_worker"] == "worker-api"
    assert v_api["status"] == "confirmed"
    assert len(v_api["evidence"]) >= 2
    assert any("HTTP Exchange" in pkt["title"] for pkt in v_api["proof_packets"])
    assert len(v_api["process"]) >= 3

    # Severity filtering works (including info).
    assert len(report_client.get("/api/vulnerabilities?severity=high").json()) == 1
    assert len(report_client.get("/api/vulnerabilities?severity=info").json()) == 1

    # Single status PATCH and batch status POST persist properly.
    patch_res = report_client.patch(
        f"/api/vulnerabilities/{p2}:v002/status", json={"status": "ignored"}
    )
    assert patch_res.status_code == 200
    assert patch_res.json()["status"] == "ignored"
    assert len(report_client.get("/api/vulnerabilities?status=ignored").json()) == 1
    assert len(report_client.get("/api/vulnerabilities?status=confirmed").json()) == 2

    batch_res = report_client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": [f"{p2}:v002"], "status": "confirmed"},
    )
    assert batch_res.status_code == 200
    assert batch_res.json() == {"accepted": True, "updated": 1, "status": "confirmed"}


def test_template_and_model_report_generation_caching_and_secret_safety(
    report_client: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    proj_id = report_client.post(
        "/projects",
        json={"title": "Mobile & API Assessment", "origin": "com.example.mobile", "goal": "Assess mobile API"},
    ).json()["project"]["id"]
    seeded = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Inspect mobile deep link and token endpoint",
        worker="worker-mobile",
        fact_desc="Deep link intent://auth/callback exposed OAuth bearer token to third-party apps.",
        artifact_text="Observed full response on https://mobile-api.example.test/oauth/callback with token leak.",
        finding_kind="security_vulnerability",
        severity="critical",
        title="OAuth Token Exposure via Exported Mobile Deep Link",
        finding_desc="Exported Android activity forwards auth token in intent URI without caller validation.",
        location="android-app://com.example.mobile/auth/callback",
        verification="adb shell am start -a android.intent.action.VIEW -d intent://auth/callback",
        verification_detail="Captured redirect containing active access token.",
    )
    vuln_id = f"{proj_id}:{seeded['finding']['id']}"

    # 1. Fast template draft works immediately without any LLM config.
    tpl_res = report_client.get(f"/api/vulnerabilities/{vuln_id}/report")
    assert tpl_res.status_code == 200
    tpl = tpl_res.json()
    assert tpl["composer_source"] == "template"
    assert tpl["composer_model"] is None
    assert "android-app://com.example.mobile/auth/callback" in tpl["attack_surface"]
    assert "Captured redirect containing active access token." in tpl["vulnerability_proof"]
    assert "Observed full response on https://mobile-api.example.test/oauth/callback" in tpl["vulnerability_proof"]
    assert len(tpl["proof_points"]) >= 2
    assert len(tpl["remediation"]) >= 1

    # 2. Without configured model provider, ?use_model=1 returns clean 503.
    empty_cfg = tmp_path / "empty-dispatch.yaml"
    empty_cfg.write_text("workers: []\n", encoding="utf-8")
    monkeypatch.delenv("CAIRN_DISPATCH_CONFIG", raising=False)
    monkeypatch.setenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", str(empty_cfg))
    for var in ("CAIRN_REPORT_MODEL", "CAIRN_REPORT_BASE_URL", "CAIRN_REPORT_API_KEY", "PI_MODEL", "PI_BASE_URL", "PI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    unconfigured = report_client.get(f"/api/vulnerabilities/{vuln_id}/report?use_model=1")
    assert unconfigured.status_code == 503

    # 3. Configure custom OpenAI-compatible reasoning provider with custom headers via dispatch.yaml.
    dispatch_cfg = tmp_path / "dispatch.yaml"
    monkeypatch.setenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", str(dispatch_cfg))
    monkeypatch.setenv("TEST_CUSTOM_GATEWAY_SECRET", "hdr-secret-9999")
    dispatch_cfg.write_text(
        json.dumps(
            {
                "common_env": {
                    "PI_MODEL": "custom/reasoning-model",
                    "PI_BASE_URL": "https://gateway.example.test/v1",
                    "PI_PROVIDER_API": "openai-completions",
                    "PI_API_KEY": "sk-super-secret-key-1234",
                    "PI_MODEL_REASONING": "true",
                    "PI_PROVIDER_HEADERS_JSON": '{"RITS_API_KEY": "${TEST_CUSTOM_GATEWAY_SECRET}"}',
                },
                "workers": [{"name": "worker-1", "type": "pi", "enabled": True, "env": {}}],
            }
        ),
        encoding="utf-8",
    )

    # 3a. Upstream HTTP error returns clean 502 with upstream error detail verbatim.
    err_resp = MagicMock()
    err_resp.status_code = 401
    err_resp.json.return_value = {
        "error": {"message": "Upstream authentication rejected"}
    }
    monkeypatch.setattr(requests, "post", lambda *a, **kw: err_resp)
    failed_model = report_client.get(f"/api/vulnerabilities/{vuln_id}/report?use_model=1")
    assert failed_model.status_code == 502
    assert "Upstream authentication rejected" in failed_model.text

    # 3b. Successful model response with <think> block + JSON fence succeeds, passes headers, and caches.
    captured_call: dict = {}

    def _fake_post(url, headers=None, json=None, timeout=None, allow_redirects=None):
        assert allow_redirects is False
        captured_call["url"] = url
        captured_call["headers"] = headers
        captured_call["payload"] = json
        ok = MagicMock()
        ok.status_code = 200
        model_json = {
            "vulnerability_type": "Mobile OAuth Deep Link Hijacking",
            "executive_summary": "Exported Android deep link exposes OAuth access tokens to unauthorized local apps.",
            "attack_surface": ["android-app://com.example.mobile/auth/callback", "https://mobile-api.example.test/oauth/callback"],
            "vulnerability_proof": "Invoking the exported deep link returned an active OAuth bearer token without caller verification.",
            "exploit_script": "```python\nimport subprocess\nprint('verify deep link handling')\n```",
            "proof_points": [{"label": "Observed Leak", "content": "Active token returned in redirect URI."}],
            "impact": "Malicious installed apps can intercept user OAuth sessions.",
            "root_cause": "Exported activity lacks App Link verification and PKCE binding.",
            "evidence_highlights": ["adb deep link test captured redirect token."],
            "remediation": ["Restrict exported intent filter and require PKCE with verified App Links."],
            "operator_notes": ["Verify both Android and iOS custom URI handlers."],
        }
        ok.json.return_value = {
            "choices": [
                {
                    "message": {
                        "content": f"<think>Analyzing evidence carefully.</think>\n```json\n{__import__('json').dumps(model_json)}\n```"
                    }
                }
            ]
        }
        return ok

    monkeypatch.setattr(requests, "post", _fake_post)
    model_res = report_client.get(f"/api/vulnerabilities/{vuln_id}/report?use_model=1")
    assert model_res.status_code == 200
    draft = model_res.json()
    assert draft["composer_source"] == "model"
    assert draft["composer_model"] == "custom/reasoning-model"
    assert draft["vulnerability_type"] == "Mobile OAuth Deep Link Hijacking"
    assert "```python" in draft["exploit_script"]
    assert captured_call["url"] == "https://gateway.example.test/v1/chat/completions"
    assert captured_call["headers"]["RITS_API_KEY"] == "hdr-secret-9999"
    assert captured_call["headers"]["Authorization"] == "Bearer sk-super-secret-key-1234"
    assert "temperature" not in captured_call["payload"]  # reasoning model skips temperature

    # Re-opening without ?use_model=1 immediately serves the cached model draft without calling requests.post.
    monkeypatch.setattr(requests, "post", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("should use cache")))
    cached_res = report_client.get(f"/api/vulnerabilities/{vuln_id}/report")
    assert cached_res.status_code == 200
    assert cached_res.json()["composer_source"] == "model"

    # Mutating underlying finding and calling /vulnerabilities/refresh invalidates the stale cache.
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET verification_detail=? WHERE project_id=? AND id=?",
            ("Updated verification detail", proj_id, seeded["finding"]["id"]),
        )
    ref = report_client.post("/api/vulnerabilities/refresh")
    assert ref.status_code == 200
    assert ref.json() == {"accepted": True, "refreshed": 1}
    after_refresh = report_client.get(f"/api/vulnerabilities/{vuln_id}/report")
    assert after_refresh.json()["composer_source"] == "template"


def test_screenshots_exports_export_records_docx_templates_and_project_report(report_client: TestClient):
    proj_id = report_client.post(
        "/projects",
        json={"title": "Enterprise Pentest", "origin": "10.0.0.10", "goal": "Assess web and internal host"},
    ).json()["project"]["id"]
    seeded = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Test template rendering input handling",
        worker="worker-1",
        fact_desc="Confirmed server-side template evaluation on /profile.",
        artifact_text="Full detailed artifact text proving server-side template evaluation with unique marker MARKER_FULL_98765.",
        finding_kind="security_vulnerability",
        severity="critical",
        title="Server-Side Template Injection in Profile Bio",
        finding_desc="Unsanitized template expression is evaluated server-side.",
        location="https://app.example.test/profile",
    )
    ignored = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Baseline port check",
        worker="worker-1",
        fact_desc="Only standard HTTPS port 443 open.",
        artifact_text="443/tcp open https",
        finding_kind="recon",
        severity="info",
        title="Baseline Service Inventory",
        finding_desc="Standard HTTPS exposure.",
    )
    vuln_id = f"{proj_id}:{seeded['finding']['id']}"
    ignored_id = f"{proj_id}:{ignored['finding']['id']}"
    report_client.patch(f"/api/vulnerabilities/{ignored_id}/status", json={"status": "ignored"})

    # 1. Screenshot upload & validation
    bad_shot = report_client.post(
        f"/api/vulnerabilities/{vuln_id}/evidence/screenshot",
        json={"filename": "fake.png", "mime_type": "image/png", "content_base64": base64.b64encode(b"not-an-image").decode()},
    )
    assert bad_shot.status_code == 422

    png_b64 = base64.b64encode(_minimal_png_bytes()).decode("ascii")
    good_shot = report_client.post(
        f"/api/vulnerabilities/{vuln_id}/evidence/screenshot",
        json={"filename": "proof.png", "mime_type": "image/png", "content_base64": png_b64},
    )
    assert good_shot.status_code == 201
    shots = report_client.get(f"/api/vulnerabilities/{vuln_id}/evidence").json()
    assert len(shots) == 1 and shots[0]["filename"] == "proof.png"

    # 2. Vulnerability export (md/json/csv) & export records lifecycle
    md_exp = report_client.get(f"/api/vulnerabilities/export?format=md&vulnerability_ids={vuln_id}")
    assert md_exp.status_code == 200
    assert "Server-Side Template Injection in Profile Bio" in md_exp.text
    assert "MARKER_FULL_98765" in md_exp.text

    csv_exp = report_client.get(f"/api/vulnerabilities/export?format=csv&project_id={proj_id}")
    assert csv_exp.status_code == 200
    assert "Server-Side Template Injection in Profile Bio" in csv_exp.text

    records = report_client.get("/api/vulnerabilities/export-records").json()
    assert len(records) == 2
    assert records[0]["format"] in {"md", "csv"}
    assert records[0]["vulnerability_count"] >= 1

    del_one = report_client.delete(f"/api/vulnerabilities/export-records/{records[0]['id']}")
    assert del_one.status_code == 200
    assert len(report_client.get("/api/vulnerabilities/export-records").json()) == 1
    assert report_client.delete("/api/vulnerabilities/export-records").status_code == 200
    assert report_client.get("/api/vulnerabilities/export-records").json() == []

    # 3. DOCX report template upload validation & client DOCX export
    bad_tpl = report_client.post(
        "/api/report-templates",
        json={"name": "Broken", "filename": "broken.docx", "content_base64": base64.b64encode(b"not-zip").decode()},
    )
    assert bad_tpl.status_code == 422

    docx_b64 = base64.b64encode(_minimal_docx_bytes()).decode("ascii")
    tpl_res = report_client.post(
        "/api/report-templates",
        json={"name": "Standard Pentest Template", "filename": "standard.docx", "content_base64": docx_b64},
    )
    assert tpl_res.status_code == 201
    tpl_id = tpl_res.json()["id"]

    tpl_list = report_client.get("/api/report-templates").json()
    assert len(tpl_list) == 1 and tpl_list[0]["is_active"] is True

    docx_export = report_client.get(f"/api/report-templates/{tpl_id}/export?project_id={proj_id}")
    assert docx_export.status_code == 200
    assert "wordprocessingml.document" in docx_export.headers["content-type"]

    with zipfile.ZipFile(io.BytesIO(docx_export.content), "r") as zf:
        names = set(zf.namelist())
        assert "word/document.xml" in names
        assert any(name.startswith("word/media/cairn_ev_") and name.endswith(".png") for name in names)
        doc_xml = zf.read("word/document.xml").decode("utf-8")
        ET.fromstring(doc_xml)  # must be strictly valid XML
        assert "Enterprise Pentest" in doc_xml
        assert "Server-Side Template Injection in Profile Bio" in doc_xml
        assert "MARKER_FULL_98765" in doc_xml
        # Ignored findings are excluded from client report
        assert "Baseline Service Inventory" not in doc_xml
        ct_xml = zf.read("[Content_Types].xml").decode("utf-8")
        assert 'Extension="png"' in ct_xml

    # 4. Project-level Markdown report & campaign summary
    proj_md = report_client.get(f"/projects/{proj_id}/report")
    assert proj_md.status_code == 200
    assert "Server-Side Template Injection in Profile Bio" in proj_md.text
    assert "MARKER_FULL_98765" not in proj_md.text
    assert "## Ignored Findings" in proj_md.text
    full_md = report_client.get(f"/projects/{proj_id}/report?include_all_facts=true")
    assert full_md.status_code == 200
    assert "MARKER_FULL_98765" in full_md.text

    campaign = report_client.get(f"/api/projects/{proj_id}/campaign").json()
    assert campaign["counts"]["high_value_vulnerabilities"] == 1
    assert len(campaign["top_findings"]) == 1
    assert campaign["top_findings"][0]["source_type"] == "vulnerability"
    assert campaign["top_findings"][0]["source_id"] == seeded["finding"]["id"]


def test_legacy_db_migration_and_anthropic_openai_responses_providers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # Simulate an existing DB created before review_status and reporting tables existed.
    legacy_db = tmp_path / "legacy.db"
    conn = sqlite3.connect(legacy_db)
    conn.executescript(
        """
        CREATE TABLE projects (
          id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
          bootstrap_enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
          project_epoch INTEGER NOT NULL DEFAULT 0, knowledge_revision INTEGER NOT NULL DEFAULT 0,
          planning_revision INTEGER NOT NULL DEFAULT 0, event_seq INTEGER NOT NULL DEFAULT 0,
          decide_worker TEXT, decide_trigger TEXT, decide_started_at TEXT, decide_last_heartbeat_at TEXT,
          decide_generation INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE goals (
          id TEXT NOT NULL, project_id TEXT NOT NULL, description TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
          parent_goal_id TEXT, priority INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
          completed_at TEXT, completion_description TEXT, completed_by TEXT, PRIMARY KEY(id, project_id)
        );
        CREATE TABLE goal_sources (project_id TEXT NOT NULL, goal_id TEXT NOT NULL, fact_id TEXT NOT NULL, PRIMARY KEY(project_id, goal_id, fact_id));
        CREATE TABLE steps (
          id TEXT NOT NULL, project_id TEXT NOT NULL, goal_id TEXT, description TEXT NOT NULL,
          priority INTEGER NOT NULL DEFAULT 0, creator TEXT NOT NULL, worker TEXT, last_heartbeat_at TEXT,
          concluded_at TEXT, to_fact_id TEXT, abandoned INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL,
          outcome TEXT, failure_reason TEXT, failure_count INTEGER, PRIMARY KEY(id, project_id)
        );
        CREATE TABLE step_sources (project_id TEXT NOT NULL, step_id TEXT NOT NULL, fact_id TEXT NOT NULL, PRIMARY KEY(project_id, step_id, fact_id));
        CREATE TABLE facts (
          id TEXT NOT NULL, project_id TEXT NOT NULL, description TEXT NOT NULL, producer_step_id TEXT,
          producer_execution_id TEXT, kind TEXT NOT NULL DEFAULT 'observation', test_result TEXT, test_key TEXT,
          test_question TEXT, test_method TEXT, test_condition_fact_ids TEXT, created_at TEXT NOT NULL,
          PRIMARY KEY(id, project_id)
        );
        CREATE TABLE fact_sources (project_id TEXT NOT NULL, fact_id TEXT NOT NULL, source_fact_id TEXT NOT NULL, PRIMARY KEY(project_id, fact_id, source_fact_id));
        CREATE TABLE findings (
          id TEXT NOT NULL, project_id TEXT NOT NULL, step_id TEXT, fact_id TEXT,
          kind TEXT NOT NULL DEFAULT 'security_vulnerability', severity TEXT NOT NULL DEFAULT 'info',
          title TEXT NOT NULL, description TEXT NOT NULL, location TEXT, evidence_artifact_id TEXT,
          verification TEXT, verification_detail TEXT, created_at TEXT NOT NULL, PRIMARY KEY(id, project_id)
        );
        CREATE TABLE capabilities (
          id TEXT NOT NULL, project_id TEXT NOT NULL, type TEXT NOT NULL, value_ref TEXT NOT NULL,
          scope TEXT, source_fact_id TEXT, acquired_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'active',
          PRIMARY KEY(id, project_id)
        );
        CREATE TABLE hints (id TEXT NOT NULL, project_id TEXT NOT NULL, content TEXT NOT NULL, creator TEXT NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(id, project_id));
        CREATE TABLE executions (
          id TEXT PRIMARY KEY, project_id TEXT NOT NULL, step_id TEXT, kind TEXT NOT NULL, status TEXT NOT NULL,
          worker TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL,
          started_at TEXT, finished_at TEXT, lease_expires_at TEXT, input_snapshot BLOB, snapshot_sha256 TEXT
        );
        CREATE TABLE artifacts (
          id TEXT PRIMARY KEY, project_id TEXT NOT NULL, execution_id TEXT, kind TEXT NOT NULL,
          media_type TEXT NOT NULL, byte_length INTEGER NOT NULL, sha256 TEXT NOT NULL,
          content BLOB NOT NULL, redaction TEXT NOT NULL, provenance_json TEXT, created_at TEXT NOT NULL
        );
        CREATE TABLE fact_artifacts (project_id TEXT NOT NULL, fact_id TEXT NOT NULL, artifact_id TEXT NOT NULL, PRIMARY KEY(project_id, fact_id, artifact_id));
        CREATE TABLE counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
        CREATE TABLE scoped_counters (project_id TEXT NOT NULL, kind TEXT NOT NULL, value INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(project_id, kind));
        INSERT INTO projects(id, title, status, created_at) VALUES ('proj_legacy', 'Legacy Target', 'active', '2026-01-01T00:00:00Z');
        INSERT INTO findings(id, project_id, kind, severity, title, description, created_at)
          VALUES ('v001', 'proj_legacy', 'security_vulnerability', 'high', 'Legacy Finding', 'Confirmed legacy issue', '2026-01-01T00:00:00Z');
        """
    )
    conn.commit()
    conn.close()

    db._db_path = None
    db.migrate(legacy_db)
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "legacy-tok")
    with TestClient(server_app.app, headers={"X-Cairn-Internal-Token": "legacy-tok"}) as client:
        vulns = client.get("/api/vulnerabilities").json()
        assert len(vulns) == 1
        assert vulns[0]["id"] == "proj_legacy:v001"
        assert vulns[0]["status"] == "confirmed"
        res = client.get("/api/vulnerabilities/proj_legacy:v001/report")
        assert res.status_code == 200
        assert res.json()["composer_source"] == "template"
    db._db_path = None

    # Verify anthropic-messages & openai-responses extractors cleanly (including non-list content).
    assert (
        reporting._extract_llm_response_text(
            "anthropic-messages",
            {"content": [{"type": "text", "text": '{"executive_summary":"ok"}'}]},
        )
        == '{"executive_summary":"ok"}'
    )
    assert (
        reporting._extract_llm_response_text(
            "openai-responses",
            {"output_text": '{"executive_summary":"ok2"}'},
        )
        == '{"executive_summary":"ok2"}'
    )
    with pytest.raises(reporting.ReportModelError):
        reporting._extract_llm_response_text("openai-responses", {"output": [{"content": 123}]})


def test_audit_hardening_env_only_docx_redownload_secret_artifacts_and_hostile_docx(
    report_client: TestClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # 1. Env-only model config (no dispatch.yaml / no 'workers' key) must not raise UnboundLocalError.
    monkeypatch.delenv("CAIRN_DISPATCH_CONFIG", raising=False)
    monkeypatch.setenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", str(tmp_path / "missing.yaml"))
    monkeypatch.setenv("CAIRN_REPORT_MODEL", "gpt-test")
    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "https://api.example.test/v1")
    monkeypatch.setenv("CAIRN_REPORT_API_KEY", "sk-env-only-1234")
    monkeypatch.delenv("CAIRN_REPORT_HEADERS_JSON", raising=False)
    monkeypatch.delenv("PI_PROVIDER_HEADERS_JSON", raising=False)
    cfg = reporting.resolve_model_provider_config({})
    assert cfg.model == "gpt-test"

    # Malformed IPv6 URL & non-latin-1 API key return clean ReportModelError (503), not HTTP 500.
    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "http://[invalid")
    with pytest.raises(reporting.ReportModelError) as exc_url:
        reporting.resolve_model_provider_config({})
    assert exc_url.value.status_code == 503

    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "https://api.example.test/v1")
    monkeypatch.setenv("CAIRN_REPORT_API_KEY", "sk-한글-secret")
    with pytest.raises(reporting.ReportModelError) as exc_key:
        reporting.resolve_model_provider_config({})
    assert exc_key.value.status_code == 503

    # 2. All text artifacts (including legacy kind='secret' / redaction='redact' records)
    # are preserved verbatim without masking across API responses, reports, and exports.
    proj_id = report_client.post(
        "/projects",
        json={"title": "Raw Evidence Project", "origin": "10.0.0.5", "goal": "Verify verbatim evidence"},
    ).json()["project"]["id"]
    step = report_client.post(
        f"/projects/{proj_id}/steps",
        json={"from": ["origin"], "description": "Check config", "creator": "planner"},
    ).json()
    claim = report_client.post(f"/projects/{proj_id}/steps/{step['id']}/claim", json={"worker": "w1"})
    hdrs = {k: v for k, v in claim.headers.items() if k.lower().startswith("x-rabbit-")}
    secret_art = report_client.post(
        f"/projects/{proj_id}/artifacts",
        headers={**hdrs, "Idempotency-Key": "sec-art"},
        json={
            "kind": "secret",
            "media_type": "text/plain",
            "content_base64": base64.b64encode(b"RAW_CREDENTIAL_VERBATIM_999").decode("ascii"),
            "redaction": "redact",
            "provenance": {"source": "fact_description"},
        },
    ).json()
    normal_art = report_client.post(
        f"/projects/{proj_id}/artifacts",
        headers={**hdrs, "Idempotency-Key": "norm-art"},
        json={
            "kind": "tool_output",
            "media_type": "text/markdown",
            "content_base64": base64.b64encode(b"PUBLIC_EVIDENCE_INLINE_ID_CHECK").decode("ascii"),
            "redaction": "none",
            "provenance": {"source": "model_response"},
        },
    ).json()
    fact = report_client.post(
        f"/projects/{proj_id}/steps/{step['id']}/facts",
        headers={**hdrs, "Idempotency-Key": "sec-fact"},
        json={
            "description": (
                f"Observed config issue {'x' * 300}\n"
                f"[Full output: artifact id {normal_art['artifact_id']}]"
            ),
            "kind": "observation",
            "source_fact_ids": ["origin"],
            "artifact_ids": [secret_art["artifact_id"], normal_art["artifact_id"]],
        },
    ).json()
    finding = report_client.post(
        f"/projects/{proj_id}/findings",
        json={
            "step_id": step["id"],
            "fact_id": fact["id"],
            "kind": "security_vulnerability",
            "severity": "high",
            "title": "Exposed Config",
            "description": "Config exposure confirmed.",
        },
    ).json()
    vuln_id = f"{proj_id}:{finding['id']}"

    vulns_json = json.dumps(report_client.get(f"/api/vulnerabilities?project_id={proj_id}").json())
    assert "RAW_CREDENTIAL_VERBATIM_999" in vulns_json
    assert "PUBLIC_EVIDENCE_INLINE_ID_CHECK" in vulns_json

    tpl_json = json.dumps(report_client.get(f"/api/vulnerabilities/{vuln_id}/report").json())
    assert "PUBLIC_EVIDENCE_INLINE_ID_CHECK" in tpl_json

    proj_md = report_client.get(f"/projects/{proj_id}/report").text
    assert f"[Artifact {normal_art['artifact_id']}]" in proj_md
    assert "PUBLIC_EVIDENCE_INLINE_ID_CHECK" not in proj_md
    full_md = report_client.get(f"/projects/{proj_id}/report?include_all_facts=true").text
    assert "PUBLIC_EVIDENCE_INLINE_ID_CHECK" in full_md

    # 3. Hostile DOCX templates (UTF-8 DTD, UTF-16 DTD, unsupported ZIP_LZMA compression) return 422.
    dtd_buf = io.BytesIO()
    with zipfile.ZipFile(dtd_buf, "w") as zf:
        zf.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
        zf.writestr(
            "word/document.xml",
            '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "boom">]>'
            '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body/></w:document>',
        )
    assert report_client.post(
        "/api/report-templates",
        json={"name": "DTD", "filename": "dtd.docx", "content_base64": base64.b64encode(dtd_buf.getvalue()).decode()},
    ).status_code == 422

    utf16_dtd_buf = io.BytesIO()
    utf16_xml = (
        '<?xml version="1.0" encoding="UTF-16"?><!DOCTYPE foo [<!ENTITY a "x">]>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body/></w:document>'
    ).encode("utf-16")
    with zipfile.ZipFile(utf16_dtd_buf, "w") as zf:
        zf.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
        zf.writestr("word/document.xml", utf16_xml)
    assert report_client.post(
        "/api/report-templates",
        json={"name": "UTF16DTD", "filename": "utf16.docx", "content_base64": base64.b64encode(utf16_dtd_buf.getvalue()).decode()},
    ).status_code == 422

    lzma_buf = io.BytesIO()
    with zipfile.ZipFile(lzma_buf, "w", compression=zipfile.ZIP_LZMA) as zf:
        zf.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
        zf.writestr("word/document.xml", '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body/></w:document>')
    assert report_client.post(
        "/api/report-templates",
        json={"name": "LZMA", "filename": "lzma.docx", "content_base64": base64.b64encode(lzma_buf.getvalue()).decode()},
    ).status_code == 422

    # 4. Real Microsoft Word template with mc:Ignorable preserves used prefixes, prunes unused ones,
    # AND re-downloading DOCX via /api/vulnerabilities/export?format=docx&project_id=... works!
    word_doc = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main" '
        'xmlns:mc="http://schemas.openxmlformats.org/markup-compatibility/2006" '
        'xmlns:w14="http://schemas.microsoft.com/office/word/2010/wordml" '
        'xmlns:w15="http://schemas.microsoft.com/office/word/2012/wordml" '
        'mc:Ignorable="w14 w15">'
        '<w:body><w:p w14:paraId="00000001"><w:r><w:t>{{PROJECT_TITLE}}</w:t></w:r></w:p><w:sectPr/></w:body>'
        "</w:document>"
    )
    word_buf = io.BytesIO()
    with zipfile.ZipFile(word_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            "</Types>",
        )
        zf.writestr("word/document.xml", word_doc)

    upload = report_client.post(
        "/api/report-templates",
        json={"name": "Word MC", "filename": "word.docx", "content_base64": base64.b64encode(word_buf.getvalue()).decode()},
    )
    assert upload.status_code == 201
    redownload = report_client.get(f"/api/vulnerabilities/export?format=docx&project_id={proj_id}&status=confirmed")
    assert redownload.status_code == 200
    assert "wordprocessingml.document" in redownload.headers["content-type"]
    with zipfile.ZipFile(io.BytesIO(redownload.content), "r") as zf:
        out_xml = zf.read("word/document.xml").decode("utf-8")
        parsed_root = ET.fromstring(out_xml)
        assert "xmlns:w14=" in out_xml
        assert parsed_root.attrib.get("{http://schemas.openxmlformats.org/markup-compatibility/2006}Ignorable") == "w14"
        assert "Raw Evidence Project" in out_xml
        assert "PUBLIC_EVIDENCE_INLINE_ID_CHECK" in out_xml


def test_attack_surface_parameterized_urls_non_ascii_and_dedup(report_client: TestClient):
    proj_id = report_client.post(
        "/projects",
        json={"title": "Surface Parsing Project", "origin": "https://app.example.test:8443", "goal": "Verify surface parsing"},
    ).json()["project"]["id"]

    seeded = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Inspect parameterized API and network hosts",
        worker="w1",
        fact_desc=(
            "Endpoint https://app.example.test:8443/api/v1/repos/{owner}/{repo}/diffpatch에서 확인됨. "
            "호스트 198.51.100.10:8080이 응답하지 않았고 198.51.100.10:80 및 198.51.100.20:3128/status를 확인함. "
            "Subdomain https://api.corp.local:8443/v1와 apex corp.local:8443 모두 노출됨. "
            "Admin route https://app.example.test:8443/api/v1/users_admin 외에 /api/v1/users 경로도 확인됨. "
            "Health check [{https://service.example.test/health}] 기록됨."
        ),
        artifact_text=(
            "GET /api/v1/repos/{owner}/{repo}/diffpatch HTTP/1.1\r\nHost: app.example.test:8443\r\n\r\n"
            "호스트 198.51.100.10:8080이 응답하지 않았고 198.51.100.10:80 및 198.51.100.20:3128/status를 확인함.\n"
            "Subdomain https://api.corp.local:8443/v1와 apex corp.local:8443 모두 노출됨.\n"
            "Admin route https://app.example.test:8443/api/v1/users_admin 외에 /api/v1/users 경로도 확인됨.\n"
            "Health check [{https://service.example.test/health}] 기록됨."
        ),
        finding_kind="api_issue",
        severity="high",
        title="Parameterized API endpoint issue",
        finding_desc="Verified on https://app.example.test:8443/api/v1/repos/{owner}/{repo}/diffpatch에서 확인됨.",
        location="https://app.example.test:8443/api/v1/repos/{owner}/{repo}/diffpatch",
    )
    finding_id = seeded["finding"]["id"]

    resp = report_client.get(f"/api/vulnerabilities/{proj_id}:{finding_id}/report")
    assert resp.status_code == 200
    surface = resp.json()["attack_surface"]

    assert "https://app.example.test:8443/api/v1/repos/{owner}/{repo}/diffpatch" in surface
    assert "198.51.100.10:8080" in surface
    assert "198.51.100.10:80" in surface
    assert "198.51.100.20:3128/status" in surface
    assert "https://api.corp.local:8443/v1" in surface
    assert "corp.local:8443" in surface
    assert "/api/v1/users" in surface
    assert "https://service.example.test/health" in surface

    # Never clip at '}', never glue Korean particles, and never emit redundant exact-path/host duplicates.
    assert not any(item.endswith("{owner") for item in surface)
    assert not any("에서" in item or "이" in item or "를" in item for item in surface)
    assert "app.example.test:8443/api/v1/repos/{owner}/{repo}/diffpatch" not in surface
    assert "/diffpatch" not in surface
    assert "/api/v1/repos/{owner}/{repo}/diffpatch" not in surface


def test_info_severity_custom_kind_and_direct_only_capability_attribution(report_client: TestClient):
    proj_id = report_client.post(
        "/projects",
        json={"title": "Attribution Check", "origin": "198.51.100.10", "goal": "Verify severity and capability attribution"},
    ).json()["project"]["id"]

    # Create step 1 -> fact1 with capability c_anc AND a high finding directly on fact1.
    step1 = report_client.post(
        f"/projects/{proj_id}/steps",
        json={"from": ["origin"], "description": "Initial access step", "creator": "planner", "priority": 1},
    ).json()["id"]
    claim1 = report_client.post(
        f"/projects/{proj_id}/steps/{step1}/claim",
        json={"worker": "w1"},
    )
    assert claim1.status_code == 200
    headers1 = {k: v for k, v in claim1.headers.items() if k.lower().startswith("x-rabbit-")}
    fact1_resp = report_client.post(
        f"/projects/{proj_id}/steps/{step1}/facts",
        headers={**headers1, "Idempotency-Key": f"fact-{step1}"},
        json={
            "description": "Obtained administrative access on host-alpha.",
            "kind": "observation",
            "source_fact_ids": ["origin"],
            "artifact_ids": [],
            "test_result": "supported",
            "test": {
                "key": "check-step1",
                "question": "Can we gain admin access on host-alpha?",
                "method": "Direct access check",
                "condition_fact_ids": ["origin"],
            },
        },
    )
    assert fact1_resp.status_code == 201, fact1_resp.text
    fact1 = fact1_resp.json()["id"]
    cap_resp = report_client.post(
        f"/projects/{proj_id}/capabilities",
        json={
            "type": "session",
            "value_ref": fact1,
            "scope": "host-alpha admin",
            "source_fact_id": fact1,
        },
    )
    assert cap_resp.status_code == 201, cap_resp.text
    high_finding_id = report_client.post(
        f"/projects/{proj_id}/findings",
        json={
            "step_id": step1,
            "fact_id": fact1,
            "kind": "access_control_issue",
            "severity": "high",
            "title": "Administrative access obtained on host-alpha",
            "description": "Direct privilege escalation confirmed on host-alpha.",
        },
    ).json()["id"]
    assert report_client.post(
        f"/projects/{proj_id}/steps/{step1}/finish",
        headers={**headers1, "Idempotency-Key": f"finish-{step1}"},
        json={"outcome_fact_id": fact1},
    ).status_code == 200

    # Create step 2 derived from fact1 -> fact2 with NO direct capabilities and an info custom-kind finding.
    step2 = report_client.post(
        f"/projects/{proj_id}/steps",
        json={"from": [fact1], "description": "Check target reachability", "creator": "planner", "priority": 1},
    ).json()["id"]
    claim2 = report_client.post(
        f"/projects/{proj_id}/steps/{step2}/claim",
        json={"worker": "w1"},
    )
    assert claim2.status_code == 200
    headers2 = {k: v for k, v in claim2.headers.items() if k.lower().startswith("x-rabbit-")}
    fact2_resp = report_client.post(
        f"/projects/{proj_id}/steps/{step2}/facts",
        headers={**headers2, "Idempotency-Key": f"fact-{step2}"},
        json={
            "description": "Target 198.51.100.10 became unreachable during follow-up check.",
            "kind": "observation",
            "source_fact_ids": [fact1],
            "artifact_ids": [],
            "test_result": "inconclusive",
            "test": {
                "key": "check-step2",
                "question": "Is 198.51.100.10 reachable?",
                "method": "TCP connect check",
                "condition_fact_ids": [fact1],
            },
        },
    )
    assert fact2_resp.status_code == 201, fact2_resp.text
    fact2 = fact2_resp.json()["id"]
    info_finding_id = report_client.post(
        f"/projects/{proj_id}/findings",
        json={
            "step_id": step2,
            "fact_id": fact2,
            "kind": "service_outage",
            "severity": "info",
            "title": "Target network outage observed",
            "description": "198.51.100.10 timed out across all tested ports.",
        },
    ).json()["id"]
    assert report_client.post(
        f"/projects/{proj_id}/steps/{step2}/finish",
        headers={**headers2, "Idempotency-Key": f"finish-{step2}"},
        json={"outcome_fact_id": fact2},
    ).status_code == 200

    # 1. Info finding with arbitrary custom kind is treated as non-exploitable AND does NOT inherit ancestor capability.
    info_report = report_client.get(f"/api/vulnerabilities/{proj_id}:{info_finding_id}/report").json()
    assert "informational or negative observation" in info_report["impact"].lower()
    assert "confidentiality, integrity, availability" not in info_report["impact"].lower()
    assert "host-alpha admin" not in info_report["impact"]
    assert not any("host-alpha admin" in h for h in info_report["evidence_highlights"])
    assert not any("host-alpha admin" in p["content"] for p in info_report["proof_points"])

    with db.get_conn() as conn:
        info_ctx = reporting.load_finding_context(conn, proj_id, info_finding_id)
    assert info_ctx["capabilities"] == []
    assert len(info_ctx["upstream_capabilities"]) == 1
    assert info_ctx["upstream_capabilities"][0]["scope"] == "host-alpha admin"

    # 2. High finding directly on fact1 STILL attributes its directly acquired capability.
    high_report = report_client.get(f"/api/vulnerabilities/{proj_id}:{high_finding_id}/report").json()
    assert "host-alpha admin" in high_report["impact"]
    assert any("host-alpha admin" in p["content"] for p in high_report["proof_points"])


def test_reporting_preserves_fence_language_head_tail_and_dedup_artifacts(report_client: TestClient):
    # 1. Non-Python & CRLF reproduction scripts preserve their original fence language,
    # and unfenced shell commands preserve trailing backticks verbatim.
    normalized = reporting._normalize_exploit_script("```bash\r\ncurl -sS https://example.test/status\r\n```")
    assert normalized.startswith("```bash\n")
    lang, body = reporting._split_script_fence(normalized)
    assert lang == "bash"
    assert "curl -sS https://example.test/status" in body
    raw_lang, raw_body = reporting._split_script_fence("echo `whoami`")
    assert raw_lang == "text"
    assert raw_body == "echo `whoami`"

    # 2. _build_model_user_prompt preserves tail evidence via head+tail slicing,
    # deduplicates inlined text artifacts (without falsely flagging binary/empty artifacts),
    # and _extract_proof_packets does not emit duplicate HTTP exchange packets.
    proj_id = report_client.post(
        "/projects",
        json={"title": "HeadTail Project", "origin": "https://example.test", "goal": "Check log preservation"},
    ).json()["project"]["id"]
    long_artifact = (
        "GET /api/check HTTP/1.1\r\nHost: example.test\r\n\r\n"
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n"
        + ("MIDDLE_NOISE_LINE\n" * 600)
        + "FINAL_VERIFIED_PROOF_TAIL_MARKER=OK_999\n"
    )
    seeded = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Collect long verification output",
        worker="w1",
        fact_desc="Long output collected",
        artifact_text=long_artifact,
        finding_kind="security_vulnerability",
        severity="high",
        title="Long log finding",
        finding_desc="Verified finding",
        location="https://example.test/api/check",
    )
    with db.get_conn() as conn:
        ctx = reporting.load_finding_context(conn, proj_id, seeded["finding"]["id"])
    prompt_text = reporting._build_model_user_prompt(ctx)
    assert "FINAL_VERIFIED_PROOF_TAIL_MARKER=OK_999" in prompt_text
    assert '"inlined_in_description": true' in prompt_text
    http_packets = [p for p in ctx["proof_packets"] if "HTTP Exchange" in p["title"]]
    assert len(http_packets) == 1

    # Binary/empty artifact referenced in text must NOT be marked inlined_in_description.
    fake_ctx = dict(ctx)
    fake_ctx["artifacts"] = [{
        "id": seeded["artifact"]["artifact_id"],
        "kind": "binary_blob",
        "media_type": "application/octet-stream",
        "byte_length": 128,
        "text": "",
    }]
    bin_prompt = reporting._build_model_user_prompt(fake_ctx)
    assert '"inlined_in_description": true' not in bin_prompt


def test_reports_always_use_english_regardless_of_input_finding_language(report_client: TestClient):
    proj_id = report_client.post(
        "/projects",
        json={"title": "한국어 진단 프로젝트", "origin": "https://example.test", "goal": "취약점 진단"},
    ).json()["project"]["id"]

    # Seed findings in Korean and Portuguese/Spanish to ensure reports stay strictly English
    # while keeping raw evidence verbatim without masking.
    for title, desc in (
        (
            "인증 우회 및 비밀번호 노출 취약점",
            "관리자 비밀번호 SuperSecret#2026 이 응답 본문에서 확인되었습니다.",
        ),
        (
            "Recuperação de hash NT via NetNTLMv1 (SMB signing não obrigatório)",
            "Hash recuperado: 4cde225bb0df9933dcc7712ea306f84b sem restrição de acesso.",
        ),
    ):
        seeded = _seed_step_fact_artifact_finding(
            report_client,
            proj_id,
            step_desc="Verify exposure",
            worker="w1",
            fact_desc=desc,
            artifact_text=desc,
            finding_kind="security_vulnerability",
            severity="high",
            title=title,
            finding_desc=desc,
            location="https://example.test/admin",
        )
        with db.get_conn() as conn:
            ctx = reporting.load_finding_context(conn, proj_id, seeded["finding"]["id"])

        tpl = reporting.compose_template_report(ctx)
        labels = [pt["label"] for pt in tpl["proof_points"]]
        assert "Target / Location" in labels
        assert "대상 위치" not in labels
        assert "Assessed as a [HIGH]" in tpl["impact"]
        assert all(not any("\uac00" <= ch <= "\ud7a3" for ch in r) for r in tpl["remediation"])

        user_prompt = reporting._build_model_user_prompt(ctx)
        assert '"report_language": "English"' in user_prompt
        assert "in English" in user_prompt
        assert "strictly in clear technical English" in reporting._REPORT_SYSTEM_PROMPT
        assert "NEVER translate, redact, mask, or censor" in reporting._REPORT_SYSTEM_PROMPT


def test_project_report_omits_repeated_fact_dumps_and_negative_noise_by_default(report_client: TestClient) -> None:
    proj_id = report_client.post(
        "/projects",
        json={"title": "Slim Report Fixture", "origin": "fixture.invalid", "goal": "Review configuration"},
    ).json()["project"]["id"]

    # Seed one supported finding on a large fact and one negative dead-end fact with no finding.
    big_fact_marker = "UNIQUE_LARGE_FACT_BODY_MARKER_" + ("X" * 300)
    seeded = _seed_step_fact_artifact_finding(
        report_client,
        proj_id,
        step_desc="Review certificate policy directory permissions",
        worker="w1",
        fact_desc="Verified writable policy directory fixture",
        artifact_text=f"Fixture records a write grant to a broad group.\n{big_fact_marker}",
        finding_kind="security_vulnerability",
        severity="critical",
        title="Writable certificate policy directory ACL",
        finding_desc="A broad write grant allows unauthorized changes to policy files.",
        location="/fixtures/certificate-policy",
    )
    neg_step = report_client.post(
        f"/projects/{proj_id}/steps",
        json={"from": ["origin"], "description": "Record a control comparison", "creator": "planner"},
    ).json()
    neg_claim = report_client.post(f"/projects/{proj_id}/steps/{neg_step['id']}/claim", json={"worker": "w2"})
    neg_hdrs = {k: v for k, v in neg_claim.headers.items() if k.lower().startswith("x-rabbit-")}
    neg_fact = report_client.post(
        f"/projects/{proj_id}/steps/{neg_step['id']}/facts",
        headers={**neg_hdrs, "Idempotency-Key": "neg-fact-1"},
        json={
            "description": "DEAD_END_NEGATIVE_PROBE_NOISE",
            "kind": "negative_result",
            "test_result": "not_observed",
            "source_fact_ids": ["origin"],
            "artifact_ids": [],
            "test": {
                "key": "fixture-control",
                "question": "Was the fixture condition observed?",
                "method": "Recorded comparison",
                "condition_fact_ids": ["origin"],
            },
        },
    )
    assert neg_fact.status_code in (200, 201)

    default_md = report_client.get(f"/projects/{proj_id}/report").text
    assert "## Supporting Facts" in default_md
    assert f"- **Linked Fact**: `{seeded['fact']['id']}`" in default_md
    assert f"- [{seeded['fact']['id']}] Verified writable" in default_md
    assert big_fact_marker not in default_md
    assert "DEAD_END_NEGATIVE_PROBE_NOISE" not in default_md
    assert "Omitted 1 negative/inconclusive exploration facts" in default_md
    # ADCS / ACL remediation matches policy directory hardening, not generic SSTI template engine advice.
    assert "CA policy directory ACLs" in default_md
    assert "preserving required service, read, and enrollment access" in default_md
    assert "template engines" not in default_md

    full_md = report_client.get(f"/projects/{proj_id}/report?include_all_facts=true").text
    findings_md, all_facts_md = full_md.split("\n## All Facts\n", 1)
    assert big_fact_marker in findings_md  # Full export preserves the template's assembled proof.
    assert all_facts_md.count(big_fact_marker) == 1
    assert "DEAD_END_NEGATIVE_PROBE_NOISE" in all_facts_md


@pytest.mark.parametrize("title", ["LDAP injection", "NoSQL injection", "Arbitrary code execution"])
def test_template_remediation_keeps_injection_and_execution_coverage(title: str) -> None:
    guidance = reporting._build_general_remediation({"title": title}, None, False)
    assert any("Eliminate untrusted input" in reminder for reminder in guidance)


def test_project_report_bounds_ordinary_facts_and_filters_fallback(report_client: TestClient) -> None:
    proj_id = report_client.post(
        "/projects", json={"title": "Export fixture", "origin": "fixture.invalid", "goal": "Summarize records"},
    ).json()["project"]["id"]
    path = f"/projects/{proj_id}/report"
    insert_fact = (
        "INSERT INTO facts (id, project_id, description, kind, test_result, created_at) "
        "VALUES (?, ?, ?, ?, ?, '2026-01-01T00:00:00Z')"
    )
    large = "Ordinary note " + "x" * (128 * 1024) + "UNLINKED_TAIL_MARKER"
    with db.get_conn() as conn:
        conn.execute(insert_fact, ("f001", proj_id, large, "observation", None))
    default_md = report_client.get(path).text
    assert "- [f001] Ordinary note" in default_md
    assert "UNLINKED_TAIL_MARKER" not in default_md
    assert len(default_md) < 1024
    assert large in report_client.get(path, params={"include_all_facts": "true"}).text

    negative = "Password review inconclusive: NEGATIVE_FALLBACK_MARKER"
    with db.get_conn() as conn:
        conn.execute(insert_fact, ("f002", proj_id, negative, "negative_result", "inconclusive"))
    default_md = report_client.get(path).text
    assert "## Key Findings\n- None recorded" in default_md
    assert negative not in default_md
    assert "Omitted 1 negative/inconclusive exploration facts" in default_md
    assert negative in report_client.get(path, params={"include_all_facts": "true"}).text

    positive = "Password review summary is ready"
    description = positive.ljust(490) + "[Full output: artifact/art_fallback]"
    with db.get_conn() as conn:
        conn.execute(insert_fact, ("f003", proj_id, description, "observation", "supported"))
    default_md = report_client.get(path).text
    assert f"## Key Findings\n- {positive} [Artifact art_fallback]\n" in default_md
    assert negative not in default_md


def test_project_report_default_does_not_reuse_full_finding_proof(report_client: TestClient) -> None:
    proj_id = report_client.post(
        "/projects", json={"title": "Proof fixture", "origin": "fixture.invalid", "goal": "Summarize records"},
    ).json()["project"]["id"]
    marker = "RAW_PROOF_FIXTURE_MARKER"
    seeded = _seed_step_fact_artifact_finding(
        report_client, proj_id, step_desc="Record documentation", worker="fixture",
        fact_desc="Observation from the fixture", artifact_text=marker,
        finding_kind="configuration", severity="medium", title="Fixture finding", finding_desc="",
    )
    fid = seeded["finding"]["id"]
    path = f"/projects/{proj_id}/report"
    assert marker not in report_client.get(path).text  # Empty template description must not fall back to full proof.

    detail = "VERIFICATION_DETAIL_FIXTURE_MARKER"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET verification=?, verification_detail=? WHERE project_id=? AND id=?",
            (detail, detail, proj_id, fid),
        )
    assert report_client.get(path).text.count(detail) == 1

    long_detail = "LONG_VERIFICATION_FIXTURE_MARKER " + "x" * 300
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=?, verification_detail=? WHERE project_id=? AND id=?",
            (f"Confirmed: {long_detail}", long_detail, long_detail, proj_id, fid),
        )
    assert report_client.get(path).text.count("LONG_VERIFICATION_FIXTURE_MARKER") == 1

    tail_detail = "Verification outside the description preview"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=?, verification_detail=? WHERE project_id=? AND id=?",
            (f"Summary {'x' * 300} {tail_detail}", tail_detail, tail_detail, proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert f"**Verification**: {tail_detail}" in default_md
    assert default_md.count(tail_detail) == 1

    crossing_detail = "VERIFICATION_ACROSS_CUTOFF " + "y" * 170
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=?, verification_detail=? WHERE project_id=? AND id=?",
            (f"Description context {'x' * 90} {crossing_detail}", crossing_detail, crossing_detail, proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert f"**Verification**: {crossing_detail}" in default_md
    assert default_md.count("VERIFICATION_ACROSS_CUTOFF") == 1

    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=?, verification_detail=? WHERE project_id=? AND id=?",
            ("The observation remains unverified. [Full output: artifact/art-ref-verified]", "verified", "verified", proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert "**Verification**: verified\n" in default_md
    assert "The observation remains unverified. [Artifact art-ref-verified]" in default_md

    link_description = "[Evidence](https://example.invalid/verified?id=1&amp;page=2)"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=? WHERE project_id=? AND id=?",
            (link_description, proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert "**Verification**: verified\n" in default_md
    link = next(line for line in default_md.splitlines() if line.startswith("[Evidence]("))
    destination = unescape(link.removeprefix("[Evidence](").removesuffix(")"))
    assert parse_qs(urlsplit(destination).query) == {"id": ["1"], "page": ["2"]}

    exact_detail = "Exact verification " + "z" * (239 - len("Exact verification "))
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=? WHERE project_id=? AND id=?",
            (f"{exact_detail} continued", exact_detail, proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert f"**Verification**: {exact_detail}\n" in default_md
    assert f"{exact_detail}…" in default_md

    marked_description = f"Description context {'x' * 90} *{crossing_detail}*"
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE findings SET description=?, verification=? WHERE project_id=? AND id=?",
            (marked_description, crossing_detail, proj_id, fid),
        )
    default_md = report_client.get(path).text
    assert f"**Verification**: {crossing_detail}\n" in default_md
    assert f"{marked_description[:239]}…" in default_md

    with db.get_conn() as conn:
        reporting.save_cached_model_report(
            conn, proj_id, fid,
            {"composer_source": "model", "vulnerability_proof": f"Stored report proof: {marker}"},
            evidence_fingerprint="fixture",
        )
    default_md = report_client.get(path).text
    assert f"- **Linked Fact**: `{seeded['fact']['id']}`" in default_md
    assert marker not in default_md
    full_md = report_client.get(path, params={"include_all_facts": "true"}).text
    assert f"Stored report proof: {marker}" in full_md

    dup = report_client.post(
        f"/projects/{proj_id}/findings",
        json={
            "fact_id": seeded["fact"]["id"], "title": "Folded fixture finding",
            "description": "Folded supporting note " + "x" * 1024 + "FOLDED_TAIL_MARKER",
        },
    ).json()
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO finding_curations (project_id, finding_id, canonical_finding_id, findings_fingerprint, updated_at) "
            "VALUES (?, ?, ?, 'fixture', '2026-01-01T00:00:00Z')",
            (proj_id, dup["id"], fid),
        )
    default_md = report_client.get(path).text
    assert "Confirmed Findings: 1" in default_md
    assert "Folded fixture finding" not in default_md
    assert f"**Consolidated Duplicates**: `{dup['id']}`" in default_md
    assert f"**Corroborating Evidence**:\n- `{dup['id']}` " in default_md
    assert "Folded supporting note" in default_md
    assert "FOLDED_TAIL_MARKER" not in default_md
    assert "FOLDED_TAIL_MARKER" in report_client.get(path, params={"include_all_facts": "true"}).text

    for opening, closing in (("```", "```"), ("~~~", "~~~"), ("<pre>", "</pre>")):
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE findings SET description=? WHERE project_id=? AND id=?",
                (f"{opening}\nLiteral preview {'x' * 300}\n{closing}", proj_id, fid),
            )
        default_md = report_client.get(path).text
        assert "Literal preview" in default_md
        assert f"\n{opening}" not in default_md
        assert "## Supporting Facts" in default_md
