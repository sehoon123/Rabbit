"""Asset×area coverage ledger for PENTEST exhaustive tracking.

Tracks which (asset, area) cells have been examined. This is a
signal for the Decide prompt, NOT a gate.
"""

from __future__ import annotations

import re


# Coverage areas (what to test on each asset)
COVERAGE_AREAS = {
    "auth",  # Authentication mechanisms
    "authz",  # Authorization / access control
    "injection",  # SQL/NoSQL/command injection
    "xss",  # Cross-site scripting
    "ssrf",  # Server-side request forgery
    "xxe",  # XML external entity
    "file_upload",  # File upload vulnerabilities
    "business_logic",  # Business logic flaws
    "session_mgmt",  # Session management
    "config",  # Configuration issues
    "crypto",  # Cryptographic weaknesses
    "info_disclosure",  # Information disclosure
}


def extract_assets(facts, findings) -> list[str]:
    """Extract discovered assets (hosts/services/endpoints) from facts."""
    assets = set()
    for fact in facts:
        desc = (fact.description or "").lower()
        # Hosts/IPs
        for match in re.finditer(r"\b(\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3})\b", desc):
            assets.add(match.group(1))
        # Service names
        for match in re.finditer(r"\b(\w+(?:-\w+)*/(?:tcp|udp|\d+))\b", desc):
            assets.add(match.group(1))
        # URL endpoints
        for match in re.finditer(r"https?://[^\s/]+(/\w+(?:/\w+)*)", desc):
            path = match.group(1)
            if not path.startswith("/tmp"):
                assets.add(path)
        # Relative endpoints. Avoid treating the authority portion of a URL as a path.
        for match in re.finditer(r"(?<![:/\w])(/\w+(?:/\w+)*)", desc):
            path = match.group(1)
            if len(path) > 1 and not path.startswith("/tmp"):
                assets.add(path)
    return sorted(assets)[:20]  # Cap at 20 for context size


def _finding_value(finding, key: str, default):
    if isinstance(finding, dict):
        return finding.get(key, default)
    return getattr(finding, key, default)


def build_coverage_ledger(facts, findings, goal_mode: str) -> str:
    """Build a coverage ledger string for the Decide context.

    Only active for PENTEST mode. CTF mode returns empty (flag is the target).
    """
    if goal_mode != "pentest":
        return ""

    assets = extract_assets(facts, findings)
    if not assets:
        return ""

    # Build the tested matrix from fact descriptions
    tested_cells = set()
    for fact in facts:
        desc = (fact.description or "").lower()
        for asset in assets:
            if asset in desc:
                for area in COVERAGE_AREAS:
                    if area in desc or area.replace("_", " ") in desc:
                        tested_cells.add((asset, area))

    # Also from findings
    for finding in findings:
        desc = (_finding_value(finding, "description", "") or "").lower()
        data = _finding_value(finding, "data", {}) or {}
        vc = str(data.get("vulnerability_class", "")).lower()
        endpoint = str(data.get("endpoint", "") or _finding_value(finding, "location", "")).lower()
        for asset in assets:
            if asset in desc or asset in endpoint:
                for area in COVERAGE_AREAS:
                    if area in desc or area.replace("_", " ") in desc:
                        tested_cells.add((asset, area))
                if "injection" in vc:
                    tested_cells.add((asset, "injection"))
                elif "xss" in vc:
                    tested_cells.add((asset, "xss"))
                elif "ssrf" in vc:
                    tested_cells.add((asset, "ssrf"))

    # Build the ledger text
    lines = ["# Coverage Ledger (asset × area):"]
    lines.append(f"Assets discovered: {len(assets)}")
    lines.append(f"Cells tested: {len(tested_cells)} / {len(assets) * len(COVERAGE_AREAS)}")

    # Show untested cells (blind spots)
    untested = []
    for asset in assets[:10]:  # Cap display
        for area in sorted(COVERAGE_AREAS):
            if (asset, area) not in tested_cells:
                untested.append(f"{asset} × {area}")

    if untested:
        lines.append(f"\n## Untested cells ({len(untested)}):")
        for cell in untested[:30]:  # Cap at 30
            lines.append(f"- {cell}")
        if len(untested) > 30:
            lines.append(f"... and {len(untested) - 30} more")
    else:
        lines.append("\nAll discovered assets × areas tested.")

    return "\n".join(lines)
