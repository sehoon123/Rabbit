from __future__ import annotations

from types import SimpleNamespace

from cairn.dispatcher.prompting import (
    build_decision_context,
    build_execute_context,
    capability_ledger_block,
    extract_capabilities,
    serialize_graph,
)
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta


def _fact(fact_id: str, description: str, **values) -> Fact:
    return Fact(
        id=fact_id,
        description=description,
        created_at="2026-01-01T00:00:00Z",
        **values,
    )


def _project(facts: list[Fact], goal: str = "Investigate the target") -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="project-capabilities",
            title="Capability ledger",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[],
        goals=[
            Goal(
                id="g001",
                description=goal,
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def test_credential_fact_is_extracted_but_general_fact_is_not():
    credential = _fact("f001", "Found password for the build account")
    general = _fact("f002", "The build endpoint responds on port 443")

    assert extract_capabilities([credential, general]) == [
        {
            "type": "credential",
            "source": "f001",
            "description": "Found password for the build account",
        }
    ]


def test_capability_ledger_is_empty_without_capabilities():
    facts = [_fact("origin", "https://synthetic.invalid")]

    assert capability_ledger_block(facts) == ""


def test_ledger_is_the_fixed_first_block_in_decide_and_execute_contexts():
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact("f001", "Obtained credential for admin.example.invalid"),
        ]
    )
    expected_header = "# Acquired Capabilities (always available):\n"

    decision_context = build_decision_context(project)
    execute_context = build_execute_context(project, SimpleNamespace(id="s001"))

    assert decision_context.startswith(expected_header)
    assert execute_context.startswith(expected_header)
    assert "- [credential] Obtained credential for admin.example.invalid (source: f001)" in decision_context
    assert "- [credential] Obtained credential for admin.example.invalid (source: f001)" in execute_context


def test_ledger_is_not_counted_against_decision_or_execute_byte_limits():
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact("f001", "Found password for the build account"),
        ]
    )
    ledger = capability_ledger_block(project.facts) + "\n"

    full_decision = build_decision_context(project)
    decision_budget = len(full_decision.encode("utf-8")) - len(ledger.encode("utf-8"))
    bounded_decision = build_decision_context(project, byte_limit=decision_budget)

    graph_budget = len(serialize_graph(project).encode("utf-8"))
    bounded_execute = build_execute_context(
        project,
        SimpleNamespace(id="s001"),
        byte_limit=graph_budget,
    )

    assert bounded_decision == full_decision
    assert len(bounded_decision.encode("utf-8")) > decision_budget
    assert bounded_execute.startswith("# Acquired Capabilities")
    assert "Found password for the build account" in bounded_execute
    assert len(bounded_execute.encode("utf-8")) <= 32 * 1024 + len(ledger.encode("utf-8"))


def test_goal_modes_connect_capabilities_to_access_and_flag_chains():
    facts = [
        _fact("origin", "https://synthetic.invalid"),
        _fact("f001", "Found password for app.example.invalid"),
        _fact("f002", "Captured valid session token for app.example.invalid"),
    ]

    pentest_context = build_decision_context(
        _project(facts, "Perform a comprehensive penetration test")
    )
    ctf_context = build_decision_context(_project(facts, "Capture the flag"))

    access_section = pentest_context.split("# Access by asset:\n", 1)[1].split("\n#", 1)[0]
    assert "Found password for app.example.invalid" in access_section
    assert "Captured valid session token" not in access_section
    assert "# Flag chain:\n" in ctf_context
    assert "Found password for app.example.invalid" in ctf_context
    assert "Captured valid session token for app.example.invalid" in ctf_context
