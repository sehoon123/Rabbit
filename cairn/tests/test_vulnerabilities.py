"""Product tests for native Finding projection and vulnerability reports.

Findings are the source of truth.  These tests seed explicit Cairn-Y Findings
and exercise the read-only vulnerability projection, filters, exports and
refresh behaviour.

The vulnerabilities router carries no built-in auth dependency (in the real app,
auth is applied via ``app.include_router(..., dependencies=[Depends(require_auth)])``
in ``app.py``). Mounting only the router in a dedicated test app therefore needs
no authentication, which keeps these tests focused on the router logic itself.

Test data (projects + facts + findings) is created with direct inserts through
``cairn.server.db.get_conn()``. The shared ``temp_db`` fixture from
``conftest.py`` provides a fresh, isolated SQLite database per test (core +
auth + product schemas configured).

Covers requirements 6.1-6.7, 7.1-7.6, 8.1-8.6.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import zipfile

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from cairn.server import db, report_composer_service
from cairn.server.finding_projection import sync_project_findings
from cairn.server.product_db import configure_product_db

# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


@pytest.fixture
def vuln_app(temp_db, monkeypatch) -> FastAPI:
    """A minimal FastAPI app mounting only the vulnerabilities router.

    Depends on ``temp_db`` (from conftest) so the database is configured before
    the router's endpoints query it.
    """
    from cairn.server.routers import vulnerabilities

    monkeypatch.setattr(
        "cairn.server.report_composer_service._resolve_report_composer_profile",
        lambda: None,
    )

    app = FastAPI()
    app.include_router(vulnerabilities.router)
    return app


@pytest.fixture
def client(vuln_app) -> TestClient:
    """TestClient for the vulnerabilities router."""
    return TestClient(vuln_app)


def _insert_project(project_id: str, title: str) -> None:
    """Insert a project row directly into the DB."""
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO projects (id, title, status, created_at) "
            "VALUES (?, ?, 'active', ?)",
            (project_id, title, "2024-01-01T00:00:00Z"),
        )


def _insert_fact(fact_id: str, project_id: str, description: str) -> None:
    """Insert a fact row directly into the DB."""
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts (id, project_id, description) VALUES (?, ?, ?)",
            (fact_id, project_id, description),
        )


# Representative descriptions used as explicit Finding content.  Their text has
# no classification side effects; severity is supplied by Execute in the Finding.
CRITICAL_DESC = "SQL injection found in the login form allowing data dump"
HIGH_DESC = "Reflected XSS in the search parameter of the results page"
MEDIUM_DESC = "Information disclosure via verbose API responses"
LOW_DESC = "Missing security header: X-Frame-Options not set"
BENIGN_DESC = "The homepage renders a static marketing banner"
FINDING_IDENTITY = {
    "endpoint": "https://records.example.test:8443/profile",
    "vulnerability_class": "information-disclosure",
    "affected_location": "profile_view",
    "input_point": "profile_id",
    "permission_condition": "guest",
}


def _insert_finding(
    finding_id: str,
    project_id: str,
    fact_id: str,
    description: str,
    severity: str,
    *,
    title: str | None = None,
    data: dict | None = None,
) -> None:
    """Insert one Execute-owned Finding and refresh its product projection."""
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO findings "
            "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, 'security_vulnerability', ?, ?, ?)",
            (
                finding_id,
                project_id,
                title or f"Finding {finding_id}",
                description,
                severity,
                json.dumps(data or {}, ensure_ascii=False),
                fact_id,
                "2024-01-01T00:00:01Z",
            ),
        )
        sync_project_findings(conn, project_id)


def _count_vulns(project_id: str | None = None) -> int:
    with db.get_conn() as conn:
        if project_id is None:
            row = conn.execute("SELECT COUNT(*) AS n FROM vulnerabilities").fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM vulnerabilities WHERE project_id = ?",
                (project_id,),
            ).fetchone()
    return int(row["n"])


# ---------------------------------------------------------------------------
# Shared fixture: a populated database for router tests
# ---------------------------------------------------------------------------


@pytest.fixture
def populated(temp_db):
    """Create two projects with a spread of explicit Finding severities.

    Project ``p1`` (Alpha): critical + high + medium + benign.
    Project ``p2`` (Beta):  high + low.

    Returns a small dict describing the expected per-project / per-severity
    layout for assertions.
    """
    _insert_project("p1", "Alpha")
    _insert_project("p2", "Beta")

    _insert_fact("f1", "p1", CRITICAL_DESC)
    _insert_fact("f2", "p1", HIGH_DESC)
    _insert_fact("f3", "p1", MEDIUM_DESC)
    _insert_fact("f4", "p1", BENIGN_DESC)

    _insert_fact("f5", "p2", HIGH_DESC)
    _insert_fact("f6", "p2", LOW_DESC)

    _insert_finding("finding-1", "p1", "f1", CRITICAL_DESC, "critical")
    _insert_finding("finding-2", "p1", "f2", HIGH_DESC, "high")
    _insert_finding("finding-3", "p1", "f3", MEDIUM_DESC, "medium")
    _insert_finding("finding-5", "p2", "f5", HIGH_DESC, "high")
    _insert_finding("finding-6", "p2", "f6", LOW_DESC, "low")

    return {
        "total": 5,
        "by_severity": {"critical": 1, "high": 2, "medium": 1, "low": 1},
        "p1_total": 3,
        "p2_total": 2,
    }


# ---------------------------------------------------------------------------
# List endpoint: filters (requirements 6.3, 7.1-7.6)
# ---------------------------------------------------------------------------


def test_list_no_filters_returns_all(client, populated):
    """With no filters, every vulnerability is returned (req 7.5)."""
    resp = client.get("/api/vulnerabilities")
    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == populated["total"]
    # Each item carries title, severity and resolved project name (req 6.3).
    for item in body:
        assert item["title"]
        assert item["severity"] in {"critical", "high", "medium", "low"}
        assert item["project_name"] in {"Alpha", "Beta"}


def test_list_severity_filter(client, populated):
    """Filtering by severity returns only that level (req 7.1)."""
    resp = client.get("/api/vulnerabilities", params={"severity": "high"})
    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == populated["by_severity"]["high"]
    assert all(item["severity"] == "high" for item in body)


def test_list_project_filter(client, populated):
    """Filtering by project returns only that project's findings (req 7.2)."""
    resp = client.get("/api/vulnerabilities", params={"project_id": "p1"})
    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == populated["p1_total"]
    assert all(item["project_name"] == "Alpha" for item in body)


def test_list_both_filters_and_logic(client, populated):
    """Severity AND project filters combine (req 7.3): only p2's high finding."""
    resp = client.get(
        "/api/vulnerabilities",
        params={"severity": "high", "project_id": "p2"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == 1
    assert body[0]["severity"] == "high"
    assert body[0]["project_name"] == "Beta"


def test_list_filter_matches_nothing_returns_empty(client, populated):
    """A valid filter that matches nothing returns an empty list (req 7.4)."""
    # p2 has no critical findings.
    resp = client.get(
        "/api/vulnerabilities",
        params={"severity": "critical", "project_id": "p2"},
    )
    assert resp.status_code == 200
    assert resp.json() == []


def test_list_invalid_severity_returns_422(client, populated):
    """An unsupported severity value is rejected by validation (req 7.6)."""
    resp = client.get("/api/vulnerabilities", params={"severity": "bogus"})
    assert resp.status_code == 422


def test_list_unknown_project_returns_404(client, populated):
    """A project_id that does not exist yields a 404 rather than empty list."""
    resp = client.get("/api/vulnerabilities", params={"project_id": "nope"})
    assert resp.status_code == 404


def test_list_ordered_most_severe_first(client, populated):
    """Results are ordered most-severe-first."""
    resp = client.get("/api/vulnerabilities")
    assert resp.status_code == 200
    rank = {"critical": 0, "high": 1, "medium": 2, "low": 3}
    severities = [rank[item["severity"]] for item in resp.json()]
    assert severities == sorted(severities)


def test_list_merges_same_cve_and_keeps_final_confirmation(client, temp_db):
    """Report output excludes an unconfirmed earlier attempt for the same CVE."""
    _insert_project("p1", "JBoss Test")
    _insert_fact(
        "f002",
        "p1",
        "CVE-2017-12149 JBoss 反序列化/远程命令执行风险；"
        "相关端点：/invoker/readonly；使用 whoami 作为命令执行证明；"
        "该阶段尚未拿到最终命令执行结果。",
    )
    _insert_fact(
        "f014",
        "p1",
        "CVE-2017-12149 JBoss 远程命令执行已成功验证；"
        "目标 http://127.0.0.1:60001；相关端点：/invoker/readonly；"
        "利用链涉及 ysoserial 载荷；CommonsCollections 载荷被用于验证；"
        "whoami output: root。id output: uid=0(root)。",
    )
    _insert_finding(
        "finding-cve-2017-12149",
        "p1",
        "f014",
        "CVE-2017-12149 JBoss 远程命令执行已成功验证；whoami output: root；id output: uid=0(root)。",
        "critical",
        title="CVE-2017-12149 远程命令执行",
    )

    resp = client.get("/api/vulnerabilities", params={"project_id": "p1"})
    assert resp.status_code == 200
    body = resp.json()
    assert len(body) == 1
    assert body[0]["fact_id"] == "f014"
    assert body[0]["related_fact_ids"] == ["f014"]
    assert "最终确认事实为 f014" not in body[0]["description"]
    # A narrative fact is not silently presented as an original HTTP packet.
    assert body[0]["proof_packets"] == []


def test_proof_packet_is_not_reconstructed_from_narrative_fact(client, temp_db):
    """Narrative evidence must not be mislabeled as an original packet."""
    _insert_project("p1", "SQL Test")
    _insert_fact(
        "origin",
        "p1",
        "http://10.20.30.40/",
    )
    _insert_fact(
        "f001",
        "p1",
        "确认存在 SQL 注入漏洞：GET /app/item?id=1 请求中，"
        "id=1' UNION SELECT version(),user()--+ 可回显 MySQL 版本和 root@localhost 用户。",
    )
    _insert_finding(
        "finding-sqli",
        "p1",
        "f001",
        "GET /app/item?id=1 的 SQL 注入已确认，可回显数据库版本与当前用户。",
        "critical",
        title="SQL 注入",
    )

    resp = client.get("/api/vulnerabilities", params={"project_id": "p1"})

    assert resp.status_code == 200
    assert resp.json()[0]["proof_packets"] == []


def test_multiple_narrative_endpoints_do_not_create_fake_packets(client, temp_db):
    """Several endpoint mentions still do not constitute an original packet."""
    _insert_project("p1", "API Test")
    _insert_fact("origin", "p1", "http://10.20.30.40/")
    _insert_fact(
        "f001",
        "p1",
        "发现两个未授权 JSON API：\n"
        "- /config/realtime_getStatusJson.action 接受 POST 请求，"
        "statusName=systemDiskStatus 无需认证直接返回 JSON 系统状态数据。\n"
        "- /config/realtime_loginKeeper.action 使用 GET/POST 均返回 true，无需认证。",
    )
    _insert_finding(
        "finding-api",
        "p1",
        "f001",
        "两个 JSON API 已确认无需认证即可读取状态数据。",
        "high",
        title="未授权 API",
    )

    resp = client.get("/api/vulnerabilities", params={"project_id": "p1"})

    assert resp.status_code == 200
    assert resp.json()[0]["proof_packets"] == []


def test_batch_status_update_marks_multiple_merged_vulnerabilities(client, temp_db):
    _insert_project("p1", "Project One")
    _insert_fact("f1", "p1", CRITICAL_DESC)
    _insert_fact("f2", "p1", HIGH_DESC)
    _insert_finding("finding-critical", "p1", "f1", CRITICAL_DESC, "critical")
    _insert_finding("finding-high", "p1", "f2", HIGH_DESC, "high")

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    ids = [item["id"] for item in listed]

    resp = client.post("/api/vulnerabilities/batch/status", json={"ids": ids, "status": "ignored"})

    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 2
    assert body["status"] == "ignored"
    refreshed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["status"] for item in refreshed} == {"ignored"}


def test_legacy_project_rejects_product_mutations(client, temp_db):
    _insert_project("p1", "Legacy")
    _insert_fact("f1", "p1", CRITICAL_DESC)
    _insert_finding("finding-critical", "p1", "f1", CRITICAL_DESC, "critical")
    vulnerability_id = client.get(
        "/api/vulnerabilities", params={"project_id": "p1"}
    ).json()[0]["id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET protocol_mode = 'legacy', status = 'stopped' WHERE id = 'p1'"
        )

    responses = [
        client.patch(
            f"/api/vulnerabilities/{vulnerability_id}/status",
            json={"status": "ignored"},
        ),
        client.post(
            "/api/vulnerabilities/batch/status",
            json={"ids": [vulnerability_id], "status": "ignored"},
        ),
        client.post(
            f"/api/vulnerabilities/{vulnerability_id}/evidence/screenshot",
            json={
                "filename": "proof.png",
                "mime_type": "image/png",
                "content_base64": base64.b64encode(
                    b"\x89PNG\r\n\x1a\nsynthetic"
                ).decode(),
            },
        ),
    ]
    for response in responses:
        assert response.status_code == 409, response.text
        assert "explicit strict_v1 upgrade" in response.json()["detail"]

    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT status FROM vulnerabilities WHERE project_id = 'p1'"
        ).fetchone()["status"] == "confirmed"
        assert conn.execute(
            "SELECT COUNT(*) FROM report_evidence_artifacts WHERE project_id = 'p1'"
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM vulnerability_review_status WHERE project_id = 'p1'"
        ).fetchone()[0] == 0


def test_batch_status_update_reports_missing_ids_but_updates_existing(client, temp_db):
    _insert_project("p1", "Project One")
    _insert_fact("f1", "p1", CRITICAL_DESC)
    _insert_finding("finding-critical", "p1", "f1", CRITICAL_DESC, "critical")

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    vuln_id = listed[0]["id"]

    resp = client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": [vuln_id, "missing-id"], "status": "ignored"},
    )

    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 1
    assert body["missing_ids"] == ["missing-id"]
    refreshed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert refreshed[0]["status"] == "ignored"


# ---------------------------------------------------------------------------
# Summary endpoint (requirements 6.3, 6.7)
# ---------------------------------------------------------------------------


def test_summary_counts_grouped_by_severity(client, populated):
    """The summary returns per-severity counts matching the data."""
    resp = client.get("/api/vulnerabilities/summary")
    assert resp.status_code == 200
    assert resp.json() == populated["by_severity"]


def test_summary_all_zero_when_empty(client, temp_db):
    """With no vulnerabilities every severity count is zero (req 6.7)."""
    resp = client.get("/api/vulnerabilities/summary")
    assert resp.status_code == 200
    assert resp.json() == {"critical": 0, "high": 0, "medium": 0, "low": 0}


# ---------------------------------------------------------------------------
# Export endpoint: JSON (requirements 8.1, 8.2, 8.3)
# ---------------------------------------------------------------------------


def test_export_json_content_and_summary(client, populated):
    """JSON export contains a summary object and the full findings array."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "json"})
    assert resp.status_code == 200
    assert "application/json" in resp.headers["content-type"]
    assert "attachment" in resp.headers["content-disposition"]
    assert "vulnerabilities.json" in resp.headers["content-disposition"]

    payload = json.loads(resp.content)
    assert payload["summary"] == populated["by_severity"]
    assert len(payload["vulnerabilities"]) == populated["total"]
    # The summary totals sum to the number of exported findings (req 8.3).
    assert sum(payload["summary"].values()) == len(payload["vulnerabilities"])


def test_export_json_respects_filters(client, populated):
    """JSON export honours the active severity/project filters (req 8.1)."""
    resp = client.get(
        "/api/vulnerabilities/export",
        params={"format": "json", "project_id": "p1"},
    )
    assert resp.status_code == 200
    payload = json.loads(resp.content)
    assert len(payload["vulnerabilities"]) == populated["p1_total"]
    assert sum(payload["summary"].values()) == populated["p1_total"]
    assert all(
        v["project_name"] == "Alpha" for v in payload["vulnerabilities"]
    )


def test_export_json_supports_single_vulnerability_scope(client, populated):
    """A vulnerability_id export contains only that merged finding."""
    target = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()[0]
    resp = client.get(
        "/api/vulnerabilities/export",
        params={"format": "json", "vulnerability_id": target["id"]},
    )
    assert resp.status_code == 200
    payload = json.loads(resp.content)
    assert len(payload["vulnerabilities"]) == 1
    assert payload["vulnerabilities"][0]["id"] == target["id"]
    assert sum(payload["summary"].values()) == 1


def test_export_unknown_vulnerability_returns_404(client, populated):
    """An unknown vulnerability_id is rejected instead of exporting everything."""
    resp = client.get(
        "/api/vulnerabilities/export",
        params={"format": "json", "vulnerability_id": "missing"},
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Export endpoint: CSV (requirements 8.2, 8.3)
# ---------------------------------------------------------------------------


def test_export_csv_content_and_summary(client, populated):
    """CSV export contains a summary section followed by a data table."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "csv"})
    assert resp.status_code == 200
    assert "text/csv" in resp.headers["content-type"]
    assert "vulnerabilities.csv" in resp.headers["content-disposition"]

    rows = list(csv.reader(io.StringIO(resp.text)))

    # Summary section leads the file.
    assert rows[0] == ["summary"]
    assert rows[1] == ["severity", "count"]
    summary_counts = {rows[i][0]: int(rows[i][1]) for i in range(2, 6)}
    assert summary_counts == populated["by_severity"]

    # The data header appears after the summary; data rows follow.
    header_index = rows.index(
        [
            "severity",
            "title",
            "description",
            "project_name",
            "discovered_at",
            "fact_id",
            "related_fact_ids",
            "evidence",
            "proof_packets",
        ]
    )
    data_rows = [r for r in rows[header_index + 1 :] if r]
    assert len(data_rows) == populated["total"]


def test_export_csv_respects_filters(client, populated):
    """CSV export honours the active filters (req 8.1)."""
    resp = client.get(
        "/api/vulnerabilities/export",
        params={"format": "csv", "severity": "high"},
    )
    assert resp.status_code == 200
    rows = list(csv.reader(io.StringIO(resp.text)))
    header_index = rows.index(
        [
            "severity",
            "title",
            "description",
            "project_name",
            "discovered_at",
            "fact_id",
            "related_fact_ids",
            "evidence",
            "proof_packets",
        ]
    )
    data_rows = [r for r in rows[header_index + 1 :] if r]
    assert len(data_rows) == populated["by_severity"]["high"]
    assert all(r[0] == "high" for r in data_rows)


def test_export_markdown_content_and_scope(client, populated):
    """Markdown export is a readable report and honours project scope."""
    resp = client.get(
        "/api/vulnerabilities/export",
        params={"format": "md", "project_id": "p1"},
    )
    assert resp.status_code == 200
    assert "text/markdown" in resp.headers["content-type"]
    assert "p1.md" in resp.headers["content-disposition"]
    text = resp.text
    assert text.startswith("# Alpha - 침투 테스트 취약점 보고서")
    assert "## 보고서 개요" in text
    assert "## 취약점 목록" in text
    assert "## 프로젝트: Alpha (`p1`)" in text
    assert "#### 취약점 개요" in text
    assert "#### 취약점 입증" in text
    assert "#### 영향 결론" in text
    assert "#### 원인 분석" in text
    assert "#### 수정 권고" in text
    assert "실제 요청/응답 데이터 패킷이 기록되지 않았습니다." in text
    assert "Beta" not in text


def test_vulnerability_report_endpoint_returns_structured_template_report(client, temp_db):
    _insert_project("p1", "SQL Test")
    _insert_fact("origin", "p1", "http://10.20.30.40/")
    _insert_fact(
        "f001",
        "p1",
        "确认存在 SQL 注入漏洞：GET /app/item?id=1 请求中，"
        "id=1' UNION SELECT version(),user()--+ 可回显 MySQL 版本和 root@localhost 用户。",
    )
    _insert_finding(
        "finding-sqli",
        "p1",
        "f001",
        "确认 GET /app/item?id=1 存在 SQL 注入，可回显 MySQL 版本和 root@localhost 用户。",
        "critical",
        title="SQL 注入",
        data={"location": "GET /app/item?id=1", "proof": "回显 MySQL 版本与当前用户"},
    )

    vuln = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()[0]
    resp = client.get(f"/api/vulnerabilities/{vuln['id']}/report")

    assert resp.status_code == 200
    body = resp.json()
    assert body["composer_source"] == "template"
    assert body["project_id"] == "p1"
    assert body["vulnerability_type"] == "SQL 주입"
    assert body["attack_surface"]
    assert any(point["label"] == "적중 인터페이스" for point in body["proof_points"])
    assert "핵심 입력" in body["vulnerability_proof"] or "핵심 매개변수" in body["vulnerability_proof"]
    assert body["remediation"]


def test_report_language_is_korean_while_raw_evidence_remains_byte_for_byte(client, temp_db):
    _insert_project("p1", "언어 회귀")
    _insert_fact("origin", "p1", "http://example.test/")
    raw_description = "原始描述 TOKEN-描述-001"
    raw_evidence = "  原始证据 TOKEN-证据-002\n"
    raw_request = "  GET /原始路径?命令=id HTTP/1.1\nX-Raw: 原样保留  "
    raw_response = "HTTP/1.1 200 OK\n\n原始响应 TOKEN-响应-003  "
    raw_note = "  原始备注 TOKEN-备注-004  "
    _insert_fact("f1", "p1", raw_description)
    _insert_finding(
        "finding-language",
        "p1",
        "f1",
        raw_description,
        "high",
        title="原始标题 TOKEN-标题-000",
        data={
            "evidence": [raw_evidence],
            "proof_packets": [
                {
                    "title": "原始包标题",
                    "request": raw_request,
                    "response": raw_response,
                    "note": raw_note,
                }
            ],
            "report_enrichment": {
                "title": "보고서 보강 제목",
                "description": "보고서용 한국어 설명",
            },
        },
    )

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()[0]
    assert listed["title"] == "原始标题 TOKEN-标题-000"
    assert listed["description"] == raw_description
    assert raw_evidence in listed["evidence"]
    assert listed["proof_packets"][0] == {
        "title": "原始包标题",
        "request": raw_request,
        "response": raw_response,
        "note": raw_note,
    }

    report = client.get(f"/api/vulnerabilities/{listed['id']}/report").json()
    assert report["title"] == "보고서 보강 제목"
    assert "취약점 개요" in "\n".join(
        report_composer_service.render_narrative_markdown(
            report_composer_service.VulnerabilityNarrativeReport.model_validate(report)
        )
    )
    assert "漏洞概述" not in "\n".join(
        report_composer_service.render_narrative_markdown(
            report_composer_service.VulnerabilityNarrativeReport.model_validate(report)
        )
    )
    assert raw_description in json.dumps(report, ensure_ascii=False)

    markdown = client.get(
        "/api/vulnerabilities/export", params={"format": "md", "project_id": "p1"}
    ).text
    assert "## 보고서 개요" in markdown
    assert "## 취약점 목록" in markdown
    assert "#### 취약점 개요" in markdown
    assert "报告概览" not in markdown
    assert raw_request in markdown
    assert raw_response in markdown
    assert raw_note in markdown

    docx = client.get(
        "/api/vulnerabilities/export", params={"format": "docx", "project_id": "p1"}
    ).content
    with zipfile.ZipFile(io.BytesIO(docx)) as archive:
        document_xml = archive.read("word/document.xml").decode("utf-8")
    assert "보고서 개요" in document_xml
    assert "취약점 목록" in document_xml
    assert "报告概览" not in document_xml
    assert "  GET /原始路径?命令=id HTTP/1.1" in document_xml
    assert "原始响应 TOKEN-响应-003  " in document_xml
    assert raw_note in document_xml

    pdf = client.get(
        "/api/vulnerabilities/export", params={"format": "pdf", "project_id": "p1"}
    ).content
    assert b"/BaseFont /HYSMyeongJo-Medium" in pdf
    assert b"/Encoding /UniKS-UCS2-H" in pdf
    assert "보고서 개요".encode("utf-16-be").hex().upper().encode() in pdf
    assert "报告概览".encode("utf-16-be").hex().upper().encode() not in pdf
    assert raw_description.encode("utf-16-be").hex().upper().encode() in pdf


def test_model_prompt_is_korean_and_raw_grounding_is_unchanged(client, temp_db, monkeypatch):
    _insert_project("p1", "모델 프롬프트")
    _insert_fact("origin", "p1", "http://example.test/")
    raw = "原始证据 /raw/path?cmd=id"
    _insert_fact("f1", "p1", raw)
    _insert_finding("finding-prompt", "p1", "f1", raw, "critical", title="原始标题")
    target = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()[0]
    captured = {}

    monkeypatch.setattr(report_composer_service, "_resolve_report_composer_profile", lambda: object())

    def capture(**kwargs):
        captured.update(kwargs)
        return None

    monkeypatch.setattr(report_composer_service, "_request_model_json", capture)
    response = client.get(
        f"/api/vulnerabilities/{target['id']}/report", params={"use_model": "true"}
    )

    assert response.status_code == 200
    assert "한국어" in captured["system"]
    assert raw in captured["user"]
    assert "原始标题" in captured["user"]


def test_export_pdf_content(client, populated):
    """PDF export returns a downloadable PDF report."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "pdf"})
    assert resp.status_code == 200
    assert "application/pdf" in resp.headers["content-type"]
    assert "vulnerabilities.pdf" in resp.headers["content-disposition"]
    assert resp.content.startswith(b"%PDF-")


def test_export_docx_content(client, populated):
    """Word export returns a downloadable docx report."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "docx"})
    assert resp.status_code == 200
    assert (
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        in resp.headers["content-type"]
    )
    assert "vulnerabilities.docx" in resp.headers["content-disposition"]
    assert resp.content.startswith(b"PK")


# ---------------------------------------------------------------------------
# Export endpoint: edge cases (requirements 8.4, 8.5)
# ---------------------------------------------------------------------------


def test_export_unsupported_format_returns_422(client, populated):
    """An unsupported export format is rejected with 422 (req 8.4)."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "xlsx"})
    assert resp.status_code == 422


def test_export_json_zero_results_valid_file(client, temp_db):
    """With no vulnerabilities, JSON export is a valid summary-only file (req 8.5)."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "json"})
    assert resp.status_code == 200
    payload = json.loads(resp.content)
    assert payload["summary"] == {
        "critical": 0,
        "high": 0,
        "medium": 0,
        "low": 0,
    }
    assert payload["vulnerabilities"] == []


def test_export_csv_zero_results_valid_file(client, temp_db):
    """With no vulnerabilities, CSV export is a valid summary-only file (req 8.5)."""
    resp = client.get("/api/vulnerabilities/export", params={"format": "csv"})
    assert resp.status_code == 200
    rows = list(csv.reader(io.StringIO(resp.text)))
    assert rows[0] == ["summary"]
    summary_counts = {rows[i][0]: int(rows[i][1]) for i in range(2, 6)}
    assert summary_counts == {"critical": 0, "high": 0, "medium": 0, "low": 0}
    # Column header is still present; no data rows follow it.
    header_index = rows.index(
        [
            "severity",
            "title",
            "description",
            "project_name",
            "discovered_at",
            "fact_id",
            "related_fact_ids",
            "evidence",
            "proof_packets",
        ]
    )
    data_rows = [r for r in rows[header_index + 1 :] if r]
    assert data_rows == []


def test_export_default_format_is_json(client, populated):
    """Omitting the format parameter defaults to JSON."""
    resp = client.get("/api/vulnerabilities/export")
    assert resp.status_code == 200
    assert "application/json" in resp.headers["content-type"]


# ---------------------------------------------------------------------------
# Refresh endpoint (requirement 6.4, 6.5)
# ---------------------------------------------------------------------------


def test_refresh_wakes_report_agent_without_rule_scanning(client, temp_db, monkeypatch):
    """Refresh queues the model agent and never falls back to keyword rules."""
    _insert_project("p1", "Alpha")
    _insert_fact("f1", "p1", CRITICAL_DESC)
    _insert_fact("f2", "p1", HIGH_DESC)

    # Nothing scanned yet.
    assert _count_vulns() == 0

    called = []
    monkeypatch.setattr("cairn.server.routers.vulnerabilities.request_report_sync", lambda: called.append(True))
    resp = client.post("/api/vulnerabilities/refresh")
    assert resp.status_code == 200
    assert called == [True]
    assert resp.json() == {"critical": 0, "high": 0, "medium": 0, "low": 0}
    assert _count_vulns() == 0


def test_refresh_does_not_materialize_new_facts_with_default_rules(client, temp_db):
    """New facts remain for the independent model agent to analyze."""
    _insert_project("p1", "Alpha")
    _insert_fact("f1", "p1", CRITICAL_DESC)
    client.post("/api/vulnerabilities/refresh")

    _insert_fact("f2", "p1", MEDIUM_DESC)
    resp = client.post("/api/vulnerabilities/refresh")
    assert resp.status_code == 200
    assert resp.json() == {"critical": 0, "high": 0, "medium": 0, "low": 0}


# ---------------------------------------------------------------------------
# Merge identity: shared concrete anchors, never class alone (general rule)
# ---------------------------------------------------------------------------


def test_display_projection_preserves_legacy_public_identity(client, temp_db):
    _insert_project("p1", "Identity")
    _insert_fact("f1", "p1", "원본 사실")
    _insert_finding(
        "finding-a",
        "p1",
        "f1",
        "原始描述",
        "high",
        title="原始标题",
        data={"report_enrichment": {"title": "Legacy Stable Title"}},
    )

    # Emulate an Integration2 database before startup migration: the existing
    # product row contains the report-agent-enriched identity and no frozen row.
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM vulnerability_identity_material "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        )
        conn.execute(
            "UPDATE vulnerabilities SET title = 'Legacy Stable Title', "
            "description = 'Legacy description', "
            "evidence_json = '[\"Legacy confirmation\"]' "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        )
    configure_product_db()

    before = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert before[0]["id"] == "vuln_p1_title_legacy_stable_title"
    assert before[0]["title"] == "原始标题"
    assert client.patch(
        f"/api/vulnerabilities/{before[0]['id']}/status",
        json={"status": "ignored"},
    ).status_code == 200

    with db.get_conn() as conn:
        data = json.loads(conn.execute(
            "SELECT data_json FROM findings "
            "WHERE project_id = 'p1' AND id = 'finding-a'"
        ).fetchone()[0])
        data["report_enrichment"] = {
            "title": "한국어 보강 제목",
            "description": "새 한국어 보고서 설명",
        }
        conn.execute(
            "UPDATE findings SET title = '변경된 원본 제목', data_json = ? "
            "WHERE project_id = 'p1' AND id = 'finding-a'",
            (json.dumps(data, ensure_ascii=False),),
        )
        sync_project_findings(conn, "p1")

    after = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert after[0]["id"] == before[0]["id"]
    assert after[0]["title"] == "변경된 원본 제목"
    assert after[0]["status"] == "ignored"
    with db.get_conn() as conn:
        frozen = conn.execute(
            "SELECT title, description FROM vulnerability_identity_material "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        ).fetchone()
    assert tuple(frozen) == ("Legacy Stable Title", "Legacy description")
    assert client.get(f"/api/vulnerabilities/{before[0]['id']}/report").status_code == 200


def test_upgrade_splits_port_only_findings_across_localized_refresh(client, temp_db):
    _insert_project("p1", "Stable winner")
    _insert_fact("f1", "p1", "첫 번째 사실")
    _insert_fact("f2", "p1", "두 번째 사실")
    _insert_finding(
        "finding-a",
        "p1",
        "f1",
        "RCE on port 8088",
        "critical",
        title="원본 A",
        data={
            "report_enrichment": {
                "title": "Legacy winner",
                "description": "已成功验证远程命令执行 on port 8088",
            }
        },
    )
    _insert_finding(
        "finding-b",
        "p1",
        "f2",
        "RCE 已成功验证 on port 8088",
        "high",
        title="원본 B",
        data={
            "report_enrichment": {
                "title": "Legacy secondary",
                "description": "远程命令执行 on port 8088",
            }
        },
    )
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM vulnerability_identity_material WHERE project_id = 'p1'"
        )
        conn.execute(
            "UPDATE vulnerabilities SET title = 'Legacy winner', "
            "description = '已成功验证远程命令执行 on port 8088', "
            "evidence_json = '[\"已成功验证远程命令执行 on port 8088\"]' "
            "WHERE project_id = 'p1' AND finding_id = 'finding-a'"
        )
        conn.execute(
            "UPDATE vulnerabilities SET title = 'Legacy secondary', "
            "description = '远程命令执行 on port 8088', "
            "evidence_json = '[\"远程命令执行 on port 8088\"]' "
            "WHERE project_id = 'p1' AND finding_id = 'finding-b'"
        )
    configure_product_db()

    before = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["fact_id"]: item["severity"] for item in before} == {"f1": "critical", "f2": "high"}
    public_ids = {item["fact_id"]: item["id"] for item in before}
    assert len(set(public_ids.values())) == 2

    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT id, data_json FROM findings WHERE project_id = 'p1' ORDER BY id"
        ).fetchall()
        for row in rows:
            data = json.loads(row["data_json"])
            data["report_enrichment"] = {
                "title": f"한국어 {row['id']}",
                "description": "새 한국어 보고서 설명",
            }
            conn.execute(
                "UPDATE findings SET data_json = ? WHERE project_id = 'p1' AND id = ?",
                (json.dumps(data, ensure_ascii=False), row["id"]),
            )
        sync_project_findings(conn, "p1")

    after = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["fact_id"]: item["id"] for item in after} == public_ids


def test_unicode_public_identity_collisions_are_disambiguated(client, temp_db):
    _insert_project("p1", "Unicode identities")
    _insert_fact("f1", "p1", "첫 번째 사실")
    _insert_fact("f2", "p1", "두 번째 사실")
    _insert_fact("f3", "p1", "세 번째 사실")
    _insert_finding(
        "finding-a", "p1", "f1", "原始描述甲", "high", title="原始标题甲"
    )
    first = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    first_public_id = first[0]["id"]
    _insert_finding(
        "finding-b", "p1", "f2", "原始描述乙", "high", title="原始标题乙"
    )
    two_findings = client.get(
        "/api/vulnerabilities", params={"project_id": "p1"}
    ).json()
    issued_second = next(
        item for item in two_findings if item["title"] == "原始标题乙"
    )
    assert "~" in issued_second["id"]
    reserved_suffix = hashlib.sha256(
        "title:原始标题乙\0finding-b".encode("utf-8")
    ).hexdigest()[:12]
    _insert_finding(
        "finding-c",
        "p1",
        "f3",
        "third identity",
        "high",
        title=reserved_suffix,
    )

    before = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert len(before) == 3
    assert len({item["id"] for item in before}) == 3
    first_after_collision = next(
        item for item in before if item["title"] == "原始标题甲"
    )
    assert first_after_collision["id"] == first_public_id
    second = next(item for item in before if item["title"] == "原始标题乙")
    reserved = next(item for item in before if item["title"] == reserved_suffix)
    assert second["id"] == issued_second["id"]
    assert reserved["id"] == f"vuln_p1_title_{reserved_suffix}"
    assert second["id"] != reserved["id"]
    updated = client.patch(
        f"/api/vulnerabilities/{second['id']}/status",
        json={"status": "ignored"},
    )
    assert updated.status_code == 200, updated.text
    reviewed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["title"]: item["status"] for item in reviewed} == {
        "原始标题甲": "confirmed",
        "原始标题乙": "ignored",
        reserved_suffix: "confirmed",
    }
    ignored_view = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()
    assert [item["id"] for item in ignored_view] == [second["id"]]
    report = client.get(f"/api/vulnerabilities/{ignored_view[0]['id']}/report")
    assert report.status_code == 200, report.text
    assert report.json()["title"] == "原始标题乙"
    confirmed = client.patch(
        f"/api/vulnerabilities/{ignored_view[0]['id']}/status",
        json={"status": "confirmed"},
    )
    assert confirmed.status_code == 200, confirmed.text
    after_confirm = client.get(
        "/api/vulnerabilities", params={"project_id": "p1"}
    ).json()
    assert {item["title"]: item["status"] for item in after_confirm} == {
        "原始标题甲": "confirmed",
        "原始标题乙": "confirmed",
        reserved_suffix: "confirmed",
    }
    assert client.patch(
        f"/api/vulnerabilities/{second['id']}/status",
        json={"status": "ignored"},
    ).status_code == 200

    with db.get_conn() as conn:
        sync_project_findings(conn, "p1")
    after = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["id"] for item in after} == {item["id"] for item in before}
    assert {item["title"]: item["status"] for item in after} == {
        "原始标题甲": "confirmed",
        "原始标题乙": "ignored",
        reserved_suffix: "confirmed",
    }


def test_later_higher_priority_collision_cannot_retarget_issued_ids(
    client, temp_db
):
    _insert_project("p1", "Stable collision allocation")
    for fact_id in ("f1", "f2", "f3"):
        _insert_fact(fact_id, "p1", fact_id)
    _insert_finding(
        "finding-a", "p1", "f1", "描述甲", "low", title="标题甲"
    )
    _insert_finding(
        "finding-b", "p1", "f2", "描述乙", "high", title="标题乙"
    )
    issued = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    issued_ids = {item["title"]: item["id"] for item in issued}
    assert len(set(issued_ids.values())) == 2

    _insert_finding(
        "finding-c", "p1", "f3", "已成功验证，已确认", "critical", title="标题丙"
    )
    after = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    after_ids = {item["title"]: item["id"] for item in after}
    assert after_ids["标题甲"] == issued_ids["标题甲"]
    assert after_ids["标题乙"] == issued_ids["标题乙"]
    assert len(set(after_ids.values())) == 3
    for title, public_id in issued_ids.items():
        report = client.get(f"/api/vulnerabilities/{public_id}/report")
        assert report.status_code == 200, report.text
        assert report.json()["title"] == title


def test_cohort_freeze_reloads_findings_committed_after_initial_read(
    client, temp_db
):
    from cairn.server.routers.vulnerabilities import (
        _merge_vulnerabilities,
        _row_to_vulnerability,
        _vulnerability_select,
    )

    _insert_project("p1", "Cohort race")
    for fact_id in ("f1", "f2", "f3", "f4"):
        _insert_fact(fact_id, "p1", fact_id)
    _insert_finding(
        "finding-a", "p1", "f1",
        "RCE confirmed http://example.test/a", "critical", title="Owner A",
    )
    _insert_finding(
        "finding-b", "p1", "f2",
        "RCE confirmed http://example.test/b", "high", title="Owner B",
    )
    assert len(client.get(
        "/api/vulnerabilities", params={"project_id": "p1"}
    ).json()) == 2

    _insert_finding(
        "finding-x", "p1", "f3",
        "RCE bridge http://example.test/a http://example.test/x",
        "medium", title="Bridge X", data=FINDING_IDENTITY,
    )
    with db.get_conn() as conn:
        stale_rows = conn.execute(
            _vulnerability_select("WHERE v.project_id = ?"), ("p1",)
        ).fetchall()
    stale_projection = [_row_to_vulnerability(row) for row in stale_rows]

    # Y commits after the endpoint's initial read but before cohort assignment.
    _insert_finding(
        "finding-y", "p1", "f4",
        "RCE bridge http://example.test/x http://example.test/b",
        "medium", title="Bridge Y", data=FINDING_IDENTITY,
    )
    # Model a V12 database carrying the old transitive cohort at first view.
    with db.get_conn() as conn:
        conn.execute("UPDATE vulnerability_identity_material SET cohort_id = 'cohort:old' WHERE project_id = 'p1'")
    merged = _merge_vulnerabilities(stale_projection, project_scope={"p1"})
    bridge = next(item for item in merged if set(item.related_fact_ids) == {"f3", "f4"})
    assert len(merged) == 3
    assert bridge.finding_id == "finding-x"

    with db.get_conn() as conn:
        cohorts = {
            row["finding_id"]: row["cohort_id"]
            for row in conn.execute(
                "SELECT finding_id, cohort_id FROM vulnerability_identity_material "
                "WHERE project_id = 'p1'"
            ).fetchall()
        }
    assert cohorts["finding-x"] == cohorts["finding-y"]
    assert cohorts["finding-x"] not in {
        cohorts["finding-a"],
        cohorts["finding-b"],
    }


def test_locked_cohort_snapshot_survives_project_delete_before_merge(
    client, temp_db
):
    from cairn.server.routers.vulnerabilities import (
        _freeze_identity_cohorts,
        _merge_vulnerabilities,
    )

    _insert_project("p1", "Deleted after lock")
    _insert_fact("f1", "p1", "fact")
    _insert_finding(
        "finding-a", "p1", "f1", "RCE on port 8088", "high", title="Snapshot"
    )
    locked_rows, locked_materials = _freeze_identity_cohorts({"p1"})
    with db.get_conn() as conn:
        conn.execute("DELETE FROM projects WHERE id = 'p1'")
    assert client.get("/api/vulnerabilities", params={"project_id": "p1"}).status_code == 404

    merged = _merge_vulnerabilities(
        locked_rows,
        project_scope={"p1"},
        _cohorts_frozen=True,
        _identity_materials=locked_materials,
    )
    assert len(merged) == 1
    assert merged[0].title == "Snapshot"


def test_upgrade_collision_keeps_legacy_first_resolving_group_unsuffixed(
    client, temp_db
):
    _insert_project("p1", "Legacy collision")
    _insert_fact("f1", "p1", "older low fact")
    _insert_fact("f2", "p1", "newer critical fact")
    _insert_finding(
        "finding-old", "p1", "f1", "旧描述甲", "low", title="旧标题甲"
    )
    _insert_finding(
        "finding-critical", "p1", "f2", "旧描述乙", "critical", title="旧标题乙"
    )
    with db.get_conn() as conn:
        conn.execute(
            "DELETE FROM vulnerability_identity_material WHERE project_id = 'p1'"
        )
        conn.execute(
            "UPDATE vulnerabilities SET discovered_at = '2025-01-01T00:00:00Z' "
            "WHERE project_id = 'p1' AND finding_id = 'finding-old'"
        )
        conn.execute(
            "UPDATE vulnerabilities SET discovered_at = '2026-01-01T00:00:00Z' "
            "WHERE project_id = 'p1' AND finding_id = 'finding-critical'"
        )
    configure_product_db()

    body = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    critical = next(item for item in body if item["title"] == "旧标题乙")
    older_low = next(item for item in body if item["title"] == "旧标题甲")
    assert critical["id"] == "vuln_p1_title"
    assert older_low["id"].startswith("vuln_p1_title~")
    assert client.get("/api/vulnerabilities/vuln_p1_title/report").json()["title"] == "旧标题乙"
    assert client.patch(
        "/api/vulnerabilities/vuln_p1_title/status",
        json={"status": "ignored"},
    ).status_code == 200
    after = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert {item["title"]: item["status"] for item in after} == {
        "旧标题甲": "confirmed",
        "旧标题乙": "ignored",
    }


def test_same_class_different_services_do_not_merge(client, temp_db):
    """Two RCE findings on different service ports stay separate report items.

    Class equality alone ("both are RCE") must never merge findings: one
    project routinely confirms several unrelated vulnerabilities.
    """
    _insert_project("p1", "Mixed Services")
    _insert_fact("f1", "p1", "fastjson 反序列化利用成功")
    _insert_fact("f2", "p1", "JDWP 调试接口利用成功")
    _insert_finding(
        "finding-a", "p1", "f1",
        "fastjson 1.2.83 反序列化远程命令执行已验证 http://10.0.0.5:8088/ whoami=root",
        "critical", title="Fastjson 反序列化 RCE",
    )
    _insert_finding(
        "finding-b", "p1", "f2",
        "调试端口 5005 JDWP 未授权远程命令执行已验证 uid=0(root)",
        "critical", title="JDWP 未授权命令执行",
    )

    body = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()

    assert len(body) == 2
    titles = {item["title"] for item in body}
    assert titles == {"Fastjson 反序列化 RCE", "JDWP 未授权命令执行"}
    fastjson = next(item for item in body if item["title"] == "Fastjson 反序列化 RCE")
    jdwp = next(item for item in body if item["title"] == "JDWP 未授权命令执行")

    assert client.patch(
        f"/api/vulnerabilities/{fastjson['id']}/status",
        json={"status": "ignored"},
    ).status_code == 200
    assert [item["id"] for item in client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()] == [fastjson["id"]]
    assert [item["id"] for item in client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "confirmed"},
    ).json()] == [jdwp["id"]]

    assert client.patch(
        f"/api/vulnerabilities/{jdwp['id']}/status",
        json={"status": "ignored"},
    ).status_code == 200
    assert client.patch(
        f"/api/vulnerabilities/{fastjson['id']}/status",
        json={"status": "confirmed"},
    ).status_code == 200
    assert [item["id"] for item in client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()] == [jdwp["id"]]
    assert [item["id"] for item in client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "confirmed"},
    ).json()] == [fastjson["id"]]


def test_distinct_services_sharing_one_fact_have_exact_review_membership(
    client, temp_db
):
    _insert_project("p1", "Shared source Fact")
    _insert_fact("f1", "p1", "one discovery produced two separate services")
    _insert_finding(
        "finding-a",
        "p1",
        "f1",
        "RCE confirmed on port 8088",
        "critical",
        title="Service 8088 RCE",
    )
    _insert_finding(
        "finding-b",
        "p1",
        "f1",
        "RCE confirmed on port 5005",
        "critical",
        title="Service 5005 RCE",
    )
    body = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    first = next(item for item in body if item["title"] == "Service 8088 RCE")
    second = next(item for item in body if item["title"] == "Service 5005 RCE")

    assert client.patch(
        f"/api/vulnerabilities/{first['id']}/status",
        json={"status": "ignored"},
    ).status_code == 200
    ignored = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()
    assert [item["id"] for item in ignored] == [first["id"]]

    batch_ignore = client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": [second["id"]], "status": "ignored"},
    )
    assert batch_ignore.status_code == 200, batch_ignore.text
    batch_confirm = client.post(
        "/api/vulnerabilities/batch/status",
        json={"ids": [first["id"]], "status": "confirmed"},
    )
    assert batch_confirm.status_code == 200, batch_confirm.text
    confirmed = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "confirmed"},
    ).json()
    still_ignored = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()
    assert [item["id"] for item in confirmed] == [first["id"]]
    assert [item["id"] for item in still_ignored] == [second["id"]]

    exported = client.get(
        "/api/vulnerabilities/export",
        params={"format": "json", "project_id": "p1", "status": "ignored"},
    )
    assert exported.status_code == 200, exported.text
    export_body = json.loads(exported.content)
    assert [item["id"] for item in export_body["vulnerabilities"]] == [second["id"]]


def test_legacy_review_keys_only_apply_when_unambiguous(
    client, temp_db
):
    _insert_project("p1", "Legacy review wildcard")
    _insert_fact("f1", "p1", "service one")
    _insert_fact("f2", "p1", "service two")
    _insert_finding(
        "finding-a",
        "p1",
        "f1",
        "RCE confirmed on port 8088",
        "critical",
        title="Service one RCE",
    )
    _insert_finding(
        "finding-b",
        "p1",
        "f2",
        "RCE confirmed on port 5005",
        "critical",
        title="Service two RCE",
    )
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO vulnerability_review_status "
            "(project_id, identity_key, status, updated_at) "
            "VALUES ('p1', 'class:remote-command-execution|*', 'ignored', "
            "'2026-01-01T00:00:00+00:00'), "
            "('p1', 'class:remote-command-execution|port:8088', 'ignored', '2026-01-01T00:00:00+00:00')"
        )

    ignored = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()
    assert [item["title"] for item in ignored] == ["Service one RCE"]
    first, = ignored
    assert client.patch(
        f"/api/vulnerabilities/{first['id']}/status",
        json={"status": "confirmed"},
    ).status_code == 200
    confirmed = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "confirmed"},
    ).json()
    still_ignored = client.get(
        "/api/vulnerabilities",
        params={"project_id": "p1", "status": "ignored"},
    ).json()
    assert {item["title"] for item in confirmed} == {"Service one RCE", "Service two RCE"}
    assert not still_ignored


def test_same_port_does_not_establish_a_host_rewrite(client, temp_db):
    """A public address and loopback are not an explicit target mapping."""
    _insert_project("p1", "Rewrite")
    _insert_fact("f1", "p1", "公网入口利用成功")
    _insert_fact("f2", "p1", "本机复测利用成功")
    _insert_finding(
        "finding-a", "p1", "f1",
        "fastjson RCE 已验证 http://203.0.113.10:8088/ 回连成功",
        "critical", title="fastjson 1.2.83 RCE via jar: protocol",
    )
    _insert_finding(
        "finding-b", "p1", "f2",
        "fastjson jar 协议 RCE 复测成功 http://127.0.0.1:8088/ whoami=root",
        "critical", title="Fastjson 1.2.83 jar 协议反序列化命令执行",
    )

    body = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()

    assert sorted(item["related_fact_ids"] for item in body) == [["f1"], ["f2"]]


def test_shared_cve_does_not_identify_an_affected_location(client, temp_db):
    """A CVE reference identifies neither the service nor its affected function."""
    _insert_project("p1", "CVE")
    _insert_fact("f1", "p1", "指纹确认")
    _insert_fact("f2", "p1", "利用成功")
    _insert_finding(
        "finding-a", "p1", "f1",
        "组件指纹命中 CVE-2017-12149，服务 http://10.0.0.5:8080/ 疑似受影响",
        "critical", title="受影响组件指纹确认",
    )
    _insert_finding(
        "finding-b", "p1", "f2",
        "CVE-2017-12149 远程命令执行已成功验证",
        "critical", title="JBoss 反序列化命令执行",
    )

    body = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()

    assert sorted(item["related_fact_ids"] for item in body) == [["f1"], ["f2"]]


def test_review_decision_survives_new_finding_in_same_group(client, temp_db):
    """An ignored vulnerability stays ignored when a later finding joins the same identity group."""
    _insert_project("p1", "Review")
    _insert_fact("f1", "p1", "首次利用")
    _insert_finding(
        "finding-a", "p1", "f1",
        "First observation from the saved record",
        "medium", title="Initial observation", data=FINDING_IDENTITY,
    )

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert listed[0]["status"] == "confirmed"
    resp = client.patch(f"/api/vulnerabilities/{listed[0]['id']}/status", json={"status": "ignored"})
    assert resp.status_code == 200

    # A later finding on the same service joins the same identity group.
    _insert_fact("f2", "p1", "二次利用")
    _insert_finding(
        "finding-b", "p1", "f2",
        "Additional evidence from a different saved record",
        "high", title="Second observation", data=FINDING_IDENTITY,
    )

    refreshed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()

    assert len(refreshed) == 1
    assert refreshed[0]["status"] == "ignored"
    assert (refreshed[0]["id"], refreshed[0]["finding_id"], refreshed[0]["fact_id"]) == (
        listed[0]["id"], "finding-a", "f1",
    )
    assert set(refreshed[0]["related_fact_ids"]) == {"f1", "f2"}
    assert client.get("/api/vulnerabilities/summary").json() == {"critical": 0, "high": 0, "medium": 1, "low": 0}
    assert client.get("/api/vulnerabilities/export", params={"format": "json"}).json()["vulnerabilities"] == refreshed


@pytest.mark.parametrize(("field", "value"), [
    ("endpoint", "https://other.example.test:8443/profile"),
    ("endpoint", "https://records.example.test:9443/profile"),
    ("endpoint", "http://records.example.test:8443/profile"),
    ("endpoint", "https://records.example.test:8443/profile/"),
    ("endpoint", "https://records.example.test:8443/profile?view=private"),
    ("vulnerability_class", "incorrect-permissions"), ("affected_location", "profile_export"),
    ("input_point", "account_id"), ("permission_condition", "staff"),
])
def test_finding_cohorts_distinguish_every_problem_identity_field(client, field, value):
    _insert_project("p1", "Records")
    for number, data in enumerate((FINDING_IDENTITY, FINDING_IDENTITY | {field: value}), 1):
        fact_id = f"f{number}"
        _insert_fact(fact_id, "p1", fact_id)
        _insert_finding(f"finding-{number}", "p1", fact_id, "Same text, port 8443", "low", title="Same title", data=data)

    rows = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert sorted(item["related_fact_ids"] for item in rows) == [["f1"], ["f2"]]
    assert len({row["id"] for row in rows}) == 2


@pytest.mark.parametrize("data", [
    {"report_enrichment": FINDING_IDENTITY},
    FINDING_IDENTITY | {"endpoint": "/profile"},
    FINDING_IDENTITY | {"endpoint": "https://records.example.test:8443"},
    FINDING_IDENTITY | {"endpoint": "https://records.example.test:bad/profile"},
    FINDING_IDENTITY | {"endpoint": "https://user@records.example.test/profile"},
    FINDING_IDENTITY | {"vulnerability_class": None},
    FINDING_IDENTITY | {"input_point": None, "permission_condition": None},
    FINDING_IDENTITY | {"input_point": []},
], ids=["enrichment-only", "relative-path", "missing-path", "invalid-port", "userinfo", "no-class",
        "no-discriminator", "malformed-discriminator"])
def test_incomplete_finding_identity_is_always_a_singleton(client, data):
    _insert_project("p1", "Records")
    _insert_fact("f1", "p1", "one saved record")
    for finding_id in ("finding-a", "finding-b"):
        _insert_finding(finding_id, "p1", "f1", "Same location and text", "low", title="Same title", data=data)

    rows = client.get("/api/vulnerabilities").json()
    assert {item["finding_id"] for item in rows} == {"finding-a", "finding-b"}


def test_strict_finding_cohort_is_project_scoped(client):
    for project_id in ("p1", "p2"):
        _insert_project(project_id, project_id)
        _insert_fact("f1", project_id, "saved record")
        _insert_finding("v1", project_id, "f1", "finding", "low", data=FINDING_IDENTITY)
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(DISTINCT cohort_id) FROM vulnerability_identity_material").fetchone()[0] == 2
    assert {item["project_id"] for item in client.get("/api/vulnerabilities").json()} == {"p1", "p2"}


def test_legacy_cohort_review_rekeys_only_when_membership_is_unambiguous(client):
    _insert_project("p1", "Review migration")
    for number, host in enumerate(("a", "b", "c", "c"), 1):
        fact_id = f"f{number}"
        _insert_fact(fact_id, "p1", fact_id)
        data = FINDING_IDENTITY | {"endpoint": f"https://{host}.example.test/profile"}
        _insert_finding(f"v{number}", "p1", fact_id, fact_id, "low", data=data)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE vulnerability_identity_material SET cohort_id = CASE "
            "WHEN finding_id IN ('v1', 'v2') THEN 'cohort:split' ELSE 'cohort:intact' END WHERE project_id = 'p1'"
        )
        conn.executemany(
            "INSERT INTO vulnerability_review_status VALUES ('p1', ?, 'ignored', '2026-01-01T00:00:00Z')",
            [("cohort:cohort:split",), ("cohort:cohort:intact",)],
        )
    rows = client.get("/api/vulnerabilities").json()
    assert {item["finding_id"]: item["status"] for item in rows} == {"v1": "confirmed", "v2": "confirmed", "v3": "ignored"}
    representative = next(item for item in rows if item["finding_id"] == "v3")
    assert set(representative["related_fact_ids"]) == {"f3", "f4"}
    assert client.get(f"/api/vulnerabilities/{representative['id']}/report").status_code == 200


def test_review_decision_does_not_propagate_across_classes(client, temp_db):
    """Ignoring the SQLi on a service does not ignore the XSS on the same service."""
    _insert_project("p1", "Classes")
    _insert_fact("f1", "p1", "SQL 注入确认")
    _insert_fact("f2", "p1", "XSS 确认")
    _insert_finding(
        "finding-sqli", "p1", "f1",
        "确认存在 SQL 注入：GET /app/item?id=1 回显数据库版本",
        "critical", title="SQL 注入",
    )
    _insert_finding(
        "finding-xss", "p1", "f2",
        "确认存在反射型 XSS：GET /app/item?q=<script> 直接回显",
        "high", title="反射型 XSS",
    )

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    assert len(listed) == 2
    sqli_id = next(item["id"] for item in listed if item["title"] == "SQL 注入")
    resp = client.patch(f"/api/vulnerabilities/{sqli_id}/status", json={"status": "ignored"})
    assert resp.status_code == 200

    refreshed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    statuses = {item["title"]: item["status"] for item in refreshed}
    assert statuses["SQL 注入"] == "ignored"
    assert statuses["反射型 XSS"] == "confirmed"


def test_report_template_prefers_enrichment_and_skips_local_paths(client, temp_db):
    """The template fallback uses stored enrichment and never reports local script paths."""
    _insert_project("p1", "Composer")
    _insert_fact("origin", "p1", "http://10.20.30.40:8088/")
    _insert_fact("f1", "p1", "fastjson 利用成功")
    _insert_finding(
        "finding-a", "p1", "f1",
        "fastjson 1.2.83 反序列化远程命令执行已验证；本地验证 URL "
        "http://127.0.0.1:8088/ 返回 200，公网验证 http://10.20.30.40:8088/ 返回 200；"
        "利用脚本位于 /root/vulhub/fastjson/poc.py",
        "critical",
        title="Fastjson 反序列化 RCE",
        data={
            "report_enrichment": {
                "location": "http://10.20.30.40:8088/ 的 POST / 接口（application/json）",
                "impact": "攻击者可以 root 权限执行任意命令",
                "remediation": ["升级 fastjson 至安全版本", "开启 safeMode"],
            }
        },
    )

    listed = client.get("/api/vulnerabilities", params={"project_id": "p1"}).json()
    resp = client.get(f"/api/vulnerabilities/{listed[0]['id']}/report")

    assert resp.status_code == 200
    body = resp.json()
    assert body["composer_source"] == "template"
    # Enrichment location leads the attack surface.
    assert body["attack_surface"][0].startswith("위치: http://10.20.30.40:8088/")
    # Local filesystem paths never appear as attack-surface endpoints.
    assert all("poc.py" not in item for item in body["attack_surface"])
    assert all("poc.py" not in (p["content"]) for p in body["proof_points"])
    # Enriched impact/remediation win over the type-map defaults.
    assert body["impact"] == "攻击者可以 root 权限执行任意命令"
    assert body["remediation"] == ["升级 fastjson 至安全版本", "开启 safeMode"]
    # The externally reachable verification URL is preferred over loopback.
    assert "10.20.30.40:8088" in body["executive_summary"]
    assert "127.0.0.1" not in body["executive_summary"]
