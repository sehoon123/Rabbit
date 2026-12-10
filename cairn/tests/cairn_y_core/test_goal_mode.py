from __future__ import annotations

import pytest

from cairn.dispatcher.prompting import build_decision_context, detect_goal_mode
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta


@pytest.mark.parametrize(
    ("description", "expected_mode"),
    [
        ("find all flags on target", "ctf"),
        ("comprehensive penetration test", "pentest"),
        ("find rce", "general"),
    ],
)
def test_detect_goal_mode(description: str, expected_mode: str):
    assert detect_goal_mode(description) == expected_mode


def _project(goal_description: str, fact_descriptions: list[str] | None = None) -> ProjectDetail:
    facts = [
        Fact(id="origin", description="https://synthetic.invalid", created_at="2026-01-01T00:00:00Z")
    ]
    facts.extend(
        Fact(id=f"f{index:03d}", description=description, created_at="2026-01-01T00:00:00Z")
        for index, description in enumerate(fact_descriptions or [], start=1)
    )
    return ProjectDetail(
        project=ProjectMeta(
            id="project-mode",
            title="Goal mode",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[],
        goals=[
            Goal(
                id="g001",
                description=goal_description,
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def test_ctf_decision_context_includes_final_flag_termination():
    context = build_decision_context(_project("Find all flags on target"))

    assert "# Mode: CTF" in context
    assert "Terminate when all flags are obtained." in context
    assert "Do not create additional steps after the final flag is captured." in context


def test_pentest_decision_context_tracks_asset_area_coverage():
    context = build_decision_context(
        _project(
            "Perform a comprehensive penetration test",
            ["SQL injection testing covered 10.0.0.7 /search"],
        )
    )

    assert "# Mode: PENTEST" in context
    assert "Pursue exhaustive coverage." in context
    assert "# Coverage Ledger (asset × area):" in context
    assert "Assets discovered: 2" in context
    assert "Cells tested: 2 / 24" in context
    assert "## Untested cells" in context
    assert "- 10.0.0.7 × auth" in context
    assert "- 10.0.0.7 × injection" not in context


def test_general_decision_context_has_no_mode_specific_instructions():
    context = build_decision_context(_project("Find RCE"))

    assert "# Mode:" not in context
    assert "# Coverage Ledger" not in context
    assert "# Termination:" not in context
