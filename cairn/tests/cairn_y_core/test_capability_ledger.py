from __future__ import annotations

from types import SimpleNamespace

from cairn.dispatcher.prompting import (
    build_decision_context,
    build_execute_context,
    capability_ledger_block,
    serialize_graph,
)
from cairn.server.models import Capability, Fact, Goal, ProjectDetail, ProjectMeta


def _fact(fact_id: str, description: str, **values) -> Fact:
    return Fact(
        id=fact_id,
        description=description,
        created_at="2026-01-01T00:00:00Z",
        **values,
    )


def _capability(
    capability_id: str = "c001",
    *,
    type: str = "credential",
    value_ref: str = "f001",
    scope: str | None = "database",
) -> Capability:
    return Capability(
        id=capability_id,
        project_id="project-capabilities",
        type=type,
        value_ref=value_ref,
        scope=scope,
        source_fact_id=value_ref if value_ref.startswith("f") else None,
        acquired_at="2026-01-01T00:00:00Z",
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


def test_capability_ledger_is_empty_without_structured_capabilities():
    capabilities = []

    assert capability_ledger_block(capabilities) == ""


def test_keyword_fact_does_not_create_a_capability_ledger_entry():
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact("f001", "Found password for the build account"),
        ]
    )

    assert not build_decision_context(project).startswith("# Acquired Capabilities")
    assert not build_execute_context(project, SimpleNamespace(id="s001")).startswith(
        "# Acquired Capabilities"
    )


def test_ledger_is_the_fixed_first_block_in_decide_and_execute_contexts():
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact("f001", "Sensitive value remains in the Fact only"),
        ]
    )
    capabilities = [_capability()]
    expected_header = "# Acquired Capabilities (always available):\n"

    decision_context = build_decision_context(project, capabilities=capabilities)
    execute_context = build_execute_context(
        project, SimpleNamespace(id="s001"), capabilities=capabilities,
    )

    assert decision_context.startswith(expected_header)
    assert execute_context.startswith(expected_header)
    expected_pointer = "- [credential] source: f001 (scope: database)"
    assert expected_pointer in decision_context
    assert expected_pointer in execute_context
    ledger = capability_ledger_block(capabilities)
    assert "Sensitive value remains" not in ledger


def test_ledger_is_not_counted_against_decision_or_execute_byte_limits():
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact("f001", "Sensitive value remains in the Fact only"),
        ]
    )
    capabilities = [_capability()]
    ledger = capability_ledger_block(capabilities) + "\n"

    full_decision = build_decision_context(project, capabilities=capabilities)
    decision_budget = len(full_decision.encode("utf-8")) - len(ledger.encode("utf-8"))
    bounded_decision = build_decision_context(
        project, byte_limit=decision_budget, capabilities=capabilities,
    )

    graph_budget = len(serialize_graph(project).encode("utf-8"))
    bounded_execute = build_execute_context(
        project,
        SimpleNamespace(id="s001"),
        byte_limit=graph_budget,
        capabilities=capabilities,
    )

    assert bounded_decision == full_decision
    assert len(bounded_decision.encode("utf-8")) > decision_budget
    assert bounded_execute.startswith("# Acquired Capabilities")
    assert "source: f001" in bounded_execute
    assert len(bounded_execute.encode("utf-8")) <= 32 * 1024 + len(ledger.encode("utf-8"))


def test_goal_modes_connect_structured_capabilities_to_access_and_flag_chains():
    facts = [
        _fact("origin", "https://synthetic.invalid"),
        _fact("f001", "Credential details"),
        _fact("f002", "Session details"),
    ]
    capabilities = [
        _capability(value_ref="f001", scope="app.example.invalid"),
        _capability("c002", type="session", value_ref="f002", scope="app.example.invalid"),
    ]

    pentest_context = build_decision_context(
        _project(facts, "Perform a comprehensive penetration test"),
        capabilities=capabilities,
    )
    ctf_context = build_decision_context(
        _project(facts, "Capture the flag"), capabilities=capabilities,
    )

    assert "# Mode: PENTEST\n" in pentest_context
    assert "Push confirmed chains deep first" in pentest_context
    assert "# Acquired Capabilities" in pentest_context
    assert "[credential] source: f001" in pentest_context
    assert "# Access by asset:\n" not in pentest_context

    assert "# Mode: CTF\n" in ctf_context
    assert "# Acquired Capabilities" in ctf_context
    assert "[credential] source: f001" in ctf_context
    assert "[session] source: f002" in ctf_context
    assert "# Flag chain:\n" not in ctf_context
