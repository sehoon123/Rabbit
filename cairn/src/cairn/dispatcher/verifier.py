"""Deterministic verification of model-claimed findings.

This is a trust signal, NOT a gate. A failed verification does not
block the agent — it marks the finding as unverified so the next
Decide can weigh it accordingly.
"""

import re


def verify_http_finding(finding: dict, evidence: str) -> dict:
    """Verify an HTTP-based finding by checking response evidence.

    Returns {"status": "verified"|"failed"|"unverifiable", "detail": str}.
    """
    kind = finding.get("kind", "")
    data = finding.get("data", {})
    desc = finding.get("description", "")

    # SQL Injection: look for error patterns or boolean diff
    if "sql_injection" in str(data.get("vulnerability_class", "")):
        return _verify_sqli(desc, evidence)

    # XSS: look for reflected marker in response
    if "xss" in kind or "xss" in str(data.get("vulnerability_class", "")):
        return _verify_xss(desc, evidence)

    # Auth bypass: look for status change
    if "auth" in kind or "bypass" in str(data.get("vulnerability_class", "")):
        return _verify_auth_bypass(desc, evidence)

    return {"status": "unverifiable", "detail": "no deterministic check available"}


def _verify_sqli(desc: str, evidence: str) -> dict:
    """Check for SQL error messages or boolean differences in evidence."""
    error_patterns = [
        "SQL syntax", "mysql_fetch", "ORA-", "PostgreSQL", "SQLite",
        "Internal Server Error", "unclosed quotation", "unterminated string",
    ]
    lower_evidence = evidence.lower()
    for pattern in error_patterns:
        if pattern.lower() in lower_evidence:
            return {"status": "verified", "detail": f"SQL error pattern found: {pattern}"}

    # Boolean diff: two different response sizes for TRUE/FALSE payloads
    if re.search(r"\b\d{4,5}\s*B\b.*\b\d{4,5}\s*B\b", desc):
        return {"status": "verified", "detail": "boolean response size difference in description"}

    return {"status": "unverifiable", "detail": "no SQL error pattern in evidence"}


def _verify_xss(desc: str, evidence: str) -> dict:
    """Check for reflected marker in response."""
    # Look for common XSS test markers that would be reflected
    markers = ["<script>", "alert(", "onerror=", "onload=", "<img src=x", "rqunionmark", "rqxssmark"]
    for marker in markers:
        if marker.lower() in evidence.lower():
            return {"status": "verified", "detail": f"marker reflected: {marker}"}
    return {"status": "unverifiable", "detail": "no reflected marker found"}


def _verify_auth_bypass(desc: str, evidence: str) -> dict:
    """Check for status code changes indicating bypass."""
    # Look for 200 after bypass attempt (vs 401/403 baseline)
    if re.search(r"(?:200|OK|success).*(?:bypass|without|unauthenticated)", desc, re.IGNORECASE):
        return {"status": "verified", "detail": "access without authentication indicated"}
    return {"status": "unverifiable", "detail": "no clear bypass evidence"}
