from __future__ import annotations

from cairn.dispatcher.coverage import COVERAGE_AREAS, build_coverage_ledger, extract_assets
from cairn.server.models import Fact, Finding


def _fact(fact_id: str, description: str) -> Fact:
    return Fact(id=fact_id, description=description, created_at="2026-01-01T00:00:00Z")


def test_extract_assets_finds_ips_services_and_endpoints_from_facts():
    facts = [
        _fact(
            "f001",
            "10.0.0.7 exposes ssh/tcp and https://example.invalid/api/users; "
            "also checked /login and /tmp/report",
        )
    ]

    assert extract_assets(facts, []) == ["/api/users", "/login", "10.0.0.7", "ssh/tcp"]


def test_pentest_ledger_marks_fact_asset_area_cell_and_lists_blind_spots():
    ledger = build_coverage_ledger(
        [_fact("f001", "SQL injection testing completed against 10.0.0.7")],
        [],
        "pentest",
    )

    assert "# Coverage Ledger (asset × area):" in ledger
    assert "Assets discovered: 1" in ledger
    assert f"Cells tested: 1 / {len(COVERAGE_AREAS)}" in ledger
    assert "## Untested cells" in ledger
    assert "- 10.0.0.7 × auth" in ledger
    assert "- 10.0.0.7 × injection" not in ledger


def test_pentest_ledger_marks_finding_vulnerability_class_for_discovered_endpoint():
    ledger = build_coverage_ledger(
        [_fact("f001", "Discovered endpoint /search")],
        [
            {
                "description": "Reflected payload at /search",
                "data": {"vulnerability_class": "Reflected XSS", "endpoint": "/search"},
            }
        ],
        "pentest",
    )

    assert "Cells tested: 1 /" in ledger
    assert "- /search × xss" not in ledger


def test_pentest_ledger_marks_area_from_finding_description():
    ledger = build_coverage_ledger(
        [_fact("f001", "Discovered endpoint /search")],
        [
            Finding(
                id="finding-1",
                project_id="project-1",
                title="Reflected script execution",
                description="XSS confirmed at /search",
                location="/search",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        "pentest",
    )

    assert "Cells tested: 1 /" in ledger
    assert "- /search × xss" not in ledger


def test_coverage_ledger_is_disabled_outside_pentest_mode():
    facts = [_fact("f001", "Injection testing completed against 10.0.0.7")]

    assert build_coverage_ledger(facts, [], "ctf") == ""
    assert build_coverage_ledger(facts, [], "general") == ""


def test_pentest_ledger_is_empty_without_discovered_assets():
    facts = [_fact("origin", "https://synthetic.invalid")]

    assert build_coverage_ledger(facts, [], "pentest") == ""
