from cairn.dispatcher.prompting import build_decision_context
from cairn.dispatcher.verifier import verify_http_finding
from cairn.server.models import Fact, Finding, ProjectDetail, ProjectMeta


def test_sqli_error_pattern_verifies_finding():
    result = verify_http_finding(
        {"data": {"vulnerability_class": "sql_injection"}},
        "HTTP/1.1 500 Internal Server Error",
    )

    assert result == {
        "status": "verified",
        "detail": "SQL error pattern found: Internal Server Error",
    }


def test_reflected_xss_marker_verifies_finding():
    result = verify_http_finding(
        {"kind": "xss", "description": "reflected payload"},
        "HTTP/1.1 200 OK\n\n<img src=x onerror=alert(1)>",
    )

    assert result["status"] == "verified"
    assert result["detail"] == "marker reflected: alert("


def test_auth_bypass_claim_verifies_access_without_authentication():
    result = verify_http_finding(
        {
            "data": {"vulnerability_class": "auth_bypass"},
            "description": "200 OK returned after bypass without a session",
        },
        "HTTP/1.1 200 OK",
    )

    assert result == {
        "status": "verified",
        "detail": "access without authentication indicated",
    }


def test_random_finding_is_unverifiable():
    result = verify_http_finding(
        {"kind": "security_vulnerability", "description": "unexpected behavior"},
        "HTTP/1.1 200 OK",
    )

    assert result == {
        "status": "unverifiable",
        "detail": "no deterministic check available",
    }


def test_decision_context_shows_finding_verification_markers():
    findings = [
        _finding("v001", "Verified finding", "verified"),
        _finding("v002", "Failed finding", "failed"),
        _finding("v003", "Pending finding", None),
    ]
    project = ProjectDetail(
        project=ProjectMeta(
            id="p001", title="Verification markers", status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[Fact(id="origin", description="https://example.test")],
        steps=[],
        goals=[],
        findings=findings,
        hints=[],
    )

    context = build_decision_context(project)

    assert "# Findings\n" in context
    assert "- ✓ Verified finding" in context
    assert "- ✗ Failed finding" in context
    assert "- ? Pending finding" in context


def _finding(finding_id: str, title: str, verification: str | None) -> Finding:
    return Finding(
        id=finding_id,
        project_id="p001",
        title=title,
        description="evidence",
        verification=verification,
        created_at="2026-01-01T00:00:00Z",
    )
