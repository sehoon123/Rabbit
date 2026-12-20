from __future__ import annotations

import re

from cairn.dispatcher.prompting import (
    load_prompt,
    build_decision_context,
    build_execute_context,
)
from cairn.dispatcher.tasks.decide import _fact_file_commands
from cairn.server.models import Capability, Fact, Finding, Goal, ProjectDetail, ProjectMeta, Step


def _fact(
    fid: str,
    *,
    created_at: str,
    test_result: str | None = None,
    description: str | None = None,
    interim: bool = False,
) -> Fact:
    kind = "negative_result" if test_result == "not_observed" else "observation"
    if test_result == "execution_error":
        kind = "execution_error"
    return Fact(
        id=fid,
        description=description if description is not None else f"Fact {fid} observation text.",
        kind=kind,
        test_result=test_result,
        interim=interim,
        created_at=created_at,
    )


def _project(
    facts: list[Fact],
    *,
    attempts: list[Fact] | None = None,
    steps: list[Step] | None = None,
) -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="proj_evidence",
            title="Evidence Preservation",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[
            _fact("origin", created_at="2026-01-01T00:00:00Z", description="10.0.0.1"),
            *facts,
        ],
        attempts=attempts or [],
        steps=steps or [],
        goals=[
            Goal(
                id="g001",
                description="Verify the target",
                status="active",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def _time(index: int) -> str:
    return f"2026-01-01T00:{index:02d}:00Z"


def _key_fact_ids(ctx: str) -> list[str]:
    block = ctx.split("# Key Facts", 1)[1].split("# Summary", 1)[0]
    return re.findall(r"^- id: ([^\s]+)$", block, re.MULTILINE)


def test_attempts_are_step_history_not_facts_or_rendered_verdicts() -> None:
    facts = [
        _fact("f001", created_at=_time(1), test_result="supported", description="Verified fact one."),
    ]
    long_negative = "Scoped negative prose must not surface in full. " + "detail " * 80
    attempts = [
        _fact("f002", created_at=_time(2), test_result="not_observed", description=long_negative),
        _fact("f003", created_at=_time(3), test_result="inconclusive", description="Inconclusive prose must not surface."),
    ]
    step = Step(
        id="s001",
        from_=["f001"],
        to="f002",
        description="Attempted marker path",
        creator="planner",
        worker="w1",
        created_at=_time(4),
        concluded_at=_time(5),
    )
    project = _project(facts, attempts=attempts, steps=[step])
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=100_000, prompt_group="v2", compacted_fact_ids=collected,
    )

    summary_line = next(
        line for line in ctx.splitlines()
        if line.startswith("- s001 (-> attempt; non-citable routing summary): ")
    )
    summary = summary_line.split("): ", 1)[1]
    assert summary.startswith("Attempted marker path -> not_observed: Scoped negative prose")
    assert summary.endswith("...")
    assert len(summary) <= 160
    assert long_negative not in ctx
    assert "Inconclusive prose must not surface." not in ctx
    assert "f002" not in ctx
    assert "f003" not in ctx
    assert "f002" not in collected
    assert "f003" not in collected
    assert "[Full Fact: fact/f002.txt]" not in ctx
    assert "[Full Fact: fact/f003.txt]" not in ctx
    assert "f001" in _key_fact_ids(ctx)

def test_legacy_attempts_in_facts_are_still_filtered_from_evidence() -> None:
    project = _project([
        _fact("f001", created_at=_time(1), test_result="supported", description="Verified fact."),
        _fact("f002", created_at=_time(2), test_result="not_observed", description="Legacy negative attempt prose."),
    ])
    ctx = build_decision_context(project, byte_limit=100_000, prompt_group="v2")
    assert "f001" in _key_fact_ids(ctx)
    assert "f002" not in _key_fact_ids(ctx)
    assert "Legacy negative attempt prose." not in ctx
    assert "f002" not in ctx


def test_attempts_are_not_selected_even_when_referenced_by_a_step() -> None:
    attempt = _fact(
        "f002", created_at=_time(2), test_result="not_observed", description="Cited attempt must stay history.",
    )
    step = Step(
        id="s001",
        from_=["f002"],
        description="Legacy step citing an attempt",
        creator="decide-1",
        created_at=_time(3),
    )
    project = _project(
        [_fact("f001", created_at=_time(1), test_result="supported", description="Verified fact.")],
        attempts=[attempt],
        steps=[step],
    )
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=100_000, prompt_group="v2", compacted_fact_ids=collected,
    )
    assert "f002" not in _key_fact_ids(ctx)
    assert "f002" not in collected
    assert "[Full Fact: fact/f002.txt]" not in ctx
    assert "Cited attempt must stay history." not in ctx



def test_attempts_never_enter_execute_context() -> None:
    supported = _fact("f001", created_at=_time(1), test_result="supported", description="Verified prerequisite.")
    attempt = _fact("f002", created_at=_time(2), test_result="not_observed", description="Attempt should stay hidden.")
    step = Step(
        id="s001",
        from_=["f001"],
        description="Use verified prerequisite",
        creator="planner",
        created_at=_time(3),
    )
    project = _project([supported], attempts=[attempt], steps=[step])
    ctx = build_execute_context(project, step)
    assert "Verified prerequisite." in ctx
    assert "Attempt should stay hidden." not in ctx
    assert "f002" not in ctx


def test_full_fact_staging_ignores_attempt_ids_and_stages_compacted_evidence() -> None:
    long_supported = ("Verified first sentence. " * 50) + ("Additional supporting detail. " * 30)
    project = _project(
        [_fact("f001", created_at=_time(1), test_result="supported", description=long_supported)],
        attempts=[_fact("f002", created_at=_time(2), test_result="not_observed", description="Attempt only.")],
    )
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=100_000, prompt_group="v2", compacted_fact_ids=collected,
    )
    assert "f001" in collected
    assert "f002" not in collected
    files = _fact_file_commands(project, collected)
    assert set(files) == {"fact/f001.txt"}
    assert files["fact/f001.txt"] == long_supported


def test_foundational_supported_facts_are_pinned_and_deduplicated() -> None:
    facts = [
        _fact(
            f"f{i:03d}",
            created_at=_time(i),
            test_result="supported",
            description=f"Supported fact {i}.",
        )
        for i in range(1, 251)
    ]
    project = _project(facts)
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=200_000, prompt_group="v2", compacted_fact_ids=collected,
    )
    key_ids = _key_fact_ids(ctx)
    assert len(key_ids) == 200
    assert len(key_ids) == len(set(key_ids))
    for fid in ("f001", "f002", "f003", "f004", "f005", "f006", "f007", "f008"):
        assert fid in key_ids
    assert len(re.findall(r"^- id: f001$", ctx, re.MULTILINE)) == 1


def test_referenced_facts_outrank_pins_and_ranked_fill_under_byte_pressure() -> None:
    facts = [
        _fact(
            f"f{i:03d}",
            created_at=_time(i),
            test_result="supported",
            description=f"Early supported fact {i}.",
        )
        for i in range(1, 9)
    ]
    facts.append(_fact(
        "f009",
        created_at=_time(9),
        test_result="supported",
        description="Referenced supported fact.",
    ))
    facts.extend(
        _fact(
            f"f{i:03d}",
            created_at=_time(i),
            test_result="supported",
            description=f"Newer ranked fact {i}.",
        )
        for i in range(10, 31)
    )
    step = Step(
        id="s001",
        **{"from": ["f009"]},
        description="Open step referencing supported fact",
        creator="decide-1",
        created_at=_time(40),
    )
    project = _project(facts, steps=[step])
    ctx = build_decision_context(project, byte_limit=1800, prompt_group="v2")
    key_ids = _key_fact_ids(ctx)
    assert "f009" in key_ids
    assert "f030" not in key_ids
    assert len(ctx.encode("utf-8")) <= 1800


def test_v2_prompts_describe_attempts_as_history_not_facts() -> None:
    decide = load_prompt("v2", "decide.md")
    execute = load_prompt("v2", "execute.md")
    assert "Only verified Facts are evidence" in decide
    assert "attempts are history, not Facts" in decide
    assert "cannot be cited in `from`" in decide
    assert "does not retire" not in decide
    assert "Unsuccessful attempt (recorded as Step history, NOT a citable Fact" in execute
    assert "Negative Fact" not in execute
    assert "requires `test`" not in execute

def test_confirmed_attempt_linked_findings_are_visible_with_provenance_only() -> None:
    attempt = _fact("f002", created_at=_time(2), test_result="not_observed", description="Attempt prose must stay hidden.")
    project = _project(
        [_fact("f001", created_at=_time(1), test_result="supported", description="Verified fact.")],
        attempts=[attempt],
    )
    project.findings = [
        Finding(
            id="v001", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="high", title="Confirmed attempt finding", description="Confirmed attempt finding prose.",
            verification="confirmed", created_at=_time(3),
        ),
        Finding(
            id="v003", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Annotated attempt finding", description="Annotated attempt finding prose.",
            verification="confirmed (sibling cross-check, re-verified)", created_at=_time(4),
        ),
        Finding(
            id="v004", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="By-annotated attempt finding", description="By-annotated attempt finding prose.",
            verification="confirmed by independent replay", created_at=_time(5),
        ),
        Finding(
            id="v005", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Partial attempt finding", description="Partial attempt finding prose.",
            verification="partial", created_at=_time(6),
        ),
        Finding(
            id="v006", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Unverified attempt finding", description="Unverified attempt finding prose.",
            verification="unverified", created_at=_time(7),
        ),
        Finding(
            id="v007", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Lookalike attempt finding", description="Lookalike attempt finding prose.",
            verification="confirmed_pending", created_at=_time(8),
        ),
        Finding(
            id="v008", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Verified lookalike attempt finding", description="Verified lookalike prose.",
            verification="verified_false", created_at=_time(9),
        ),
        Finding(
            id="v009", project_id="proj_evidence", fact_id="f002", kind="security_vulnerability",
            severity="medium", title="Partially verified attempt finding", description="Partially verified prose.",
            verification="partially verified", created_at=_time(10),
        ),
        Finding(
            id="v002", project_id="proj_evidence", fact_id="f001", kind="security_vulnerability",
            severity="high", title="Verified finding", description="Verified finding prose.",
            verification="confirmed", created_at=_time(11),
        ),
    ]
    capabilities = [
        Capability(
            id="c001", project_id="proj_evidence", type="session", value_ref="f002",
            scope="10.0.0.1:web", source_fact_id="f002", acquired_at=_time(12),
        )
    ]
    decision_ctx = build_decision_context(
        project, byte_limit=100_000, prompt_group="v2", capabilities=capabilities,
    )
    assert "Confirmed attempt finding" in decision_ctx
    assert "Confirmed attempt finding prose." in decision_ctx
    assert "(provenance: attempt f002, uncitable)" in decision_ctx
    assert "Annotated attempt finding" in decision_ctx
    assert "By-annotated attempt finding" in decision_ctx
    assert "(fact=f001)" in decision_ctx
    assert "Attempt prose must stay hidden." not in decision_ctx
    assert "(fact=f002)" not in decision_ctx
    for hidden in (
        "Partial attempt finding",
        "Unverified attempt finding",
        "Lookalike attempt finding",
        "Verified lookalike attempt finding",
        "Partially verified attempt finding",
    ):
        assert hidden not in decision_ctx
    assert "[session] source: f002" in decision_ctx

    step = Step(
        id="s001", from_=["f001"], description="Use verified fact",
        creator="planner", created_at=_time(13),
    )
    execute_ctx = build_execute_context(project, step, capabilities=capabilities)
    assert "Confirmed attempt finding" in execute_ctx
    assert "Annotated attempt finding" in execute_ctx
    assert "By-annotated attempt finding" in execute_ctx
    assert "(provenance: attempt f002, uncitable)" in execute_ctx
    assert "Verified finding" in execute_ctx
    assert "Attempt prose must stay hidden." not in execute_ctx
    for hidden in (
        "Partial attempt finding",
        "Unverified attempt finding",
        "Lookalike attempt finding",
        "Verified lookalike attempt finding",
        "Partially verified attempt finding",
    ):
        assert hidden not in execute_ctx
    assert "[session] source: f002" in execute_ctx

def test_attempt_routing_summary_is_capped_scrubbed_and_single_line() -> None:
    attempt = _fact(
        "f002", created_at=_time(2), test_result="not_observed",
        description=(
            "VERIFIED NEGATIVE (valid control): UNCLAIMED f174 does NOT authenticate. "
            + "detail " * 80 + " ZZZ_TAIL_MARKER"
        ),
    )
    step = Step(
        id="s001", from_=["origin"], to="f002",
        description="Hypothesis: line one\nline two " + "long " * 80,
        creator="planner", created_at=_time(4), concluded_at=_time(5),
    )
    project = _project([], attempts=[attempt], steps=[step])
    ctx = build_decision_context(project, byte_limit=100_000, prompt_group="v2")
    line = next(
        line for line in ctx.splitlines()
        if line.startswith("- s001 (-> attempt; non-citable routing summary): ")
    )
    summary = line.split("): ", 1)[1]
    assert "\n" not in summary
    assert len(summary) == 160
    assert summary.endswith("...")
    assert summary.startswith("line one line two long ")
    assert " -> not_observed: UNCLAIMED [ref] does NOT authenticate." in summary
    assert "Hypothesis:" not in summary
    assert "f174" not in summary
    assert "f002" not in ctx
    assert "ZZZ_TAIL_MARKER" not in summary
    assert "non-citable routing summary" not in build_execute_context(
        project, Step(
            id="s002", from_=["origin"], description="Open step",
            creator="planner", created_at=_time(6),
        ),
    )


def test_attempt_routing_summary_uses_unknown_for_missing_data() -> None:
    from types import SimpleNamespace

    from cairn.dispatcher.prompting import _attempt_step_summary

    assert _attempt_step_summary(SimpleNamespace(description=""), None) == "unknown -> unknown: unknown"
    empty = SimpleNamespace(test_result="", kind="", description="")
    assert _attempt_step_summary(SimpleNamespace(description="Hypothesis: probe"), empty) == "probe -> unknown: unknown"


def test_non_attempt_closed_lines_unchanged_and_execute_has_no_summary() -> None:
    project = _project(
        [_fact("f001", created_at=_time(1), test_result="supported", description="Verified fact.")],
        attempts=[_fact("f002", created_at=_time(2), test_result="not_observed", description="Refuted path.")],
        steps=[
            Step(
                id="s_ok", from_=["origin"], to="f001", description="Successful path",
                creator="planner", created_at=_time(3), concluded_at=_time(4),
            ),
            Step(
                id="s_abandoned", from_=["origin"], description="Abandoned path",
                creator="planner", created_at=_time(4), concluded_at=_time(5), abandoned=True,
            ),
            Step(
                id="s_attempt", from_=["origin"], to="f002", description="Hypothesis: refuted path",
                creator="planner", created_at=_time(5), concluded_at=_time(6),
            ),
        ],
    )
    ctx = build_decision_context(project, byte_limit=100_000, prompt_group="v2")
    assert "- s_ok (-> f001): Successful path" in ctx
    assert "- s_abandoned (abandoned): Abandoned path" in ctx
    assert "- s_attempt (-> attempt; non-citable routing summary): refuted path -> not_observed: Refuted path." in ctx
    exec_ctx = build_execute_context(project, Step(
        id="s_open", from_=["origin"], description="Open step",
        creator="planner", created_at=_time(7),
    ))
    assert "non-citable routing summary" not in exec_ctx

def test_attempt_summary_truncation_cannot_create_fact_id_fragment() -> None:
    hyp_fragment = _fact(
        "f002", created_at=_time(2), test_result="not_observed",
        description="VERIFIED NEGATIVE: clean reason",
    )
    hyp_step = Step(
        id="s001", from_=["origin"], to="f002",
        description="Hypothesis: " + "x" * 48 + " f123abc" + " tail",
        creator="planner", created_at=_time(4), concluded_at=_time(5),
    )
    ctx = build_decision_context(
        _project([], attempts=[hyp_fragment], steps=[hyp_step]),
        byte_limit=100_000, prompt_group="v2",
    )
    summary = next(
        line.split("): ", 1)[1] for line in ctx.splitlines()
        if line.startswith("- s001 (-> attempt; non-citable routing summary): ")
    )
    assert not re.search(r"\bf\d+\b", summary, re.I)
    assert len(summary) <= 160

    reason_fragment = _fact(
        "f003", created_at=_time(2), test_result="not_observed",
        description="VERIFIED NEGATIVE: " + "y" * 129 + " f456abc" + " tail",
    )
    reason_step = Step(
        id="s002", from_=["origin"], to="f003",
        description="Hypothesis: probe",
        creator="planner", created_at=_time(4), concluded_at=_time(5),
    )
    ctx = build_decision_context(
        _project([], attempts=[reason_fragment], steps=[reason_step]),
        byte_limit=100_000, prompt_group="v2",
    )
    summary = next(
        line.split("): ", 1)[1] for line in ctx.splitlines()
        if line.startswith("- s002 (-> attempt; non-citable routing summary): ")
    )
    assert not re.search(r"\bf\d+\b", summary, re.I)
    assert len(summary) <= 160


def test_attempt_summary_handles_all_schema_outcomes_without_overflow() -> None:
    from types import SimpleNamespace

    from cairn.dispatcher.prompting import _attempt_step_summary

    for outcome in ("not_observed", "inconclusive", "execution_error", "observation", "inference", ""):
        attempt = SimpleNamespace(
            test_result=outcome or None,
            kind="observation",
            description="VERIFIED NEGATIVE (valid control): " + "reason " * 50,
        )
        summary = _attempt_step_summary(
            SimpleNamespace(description="Hypothesis: " + "hypothesis " * 20),
            attempt,
        )
        assert len(summary) <= 160
        expected = outcome or "observation"
        assert summary.split(" -> ", 1)[1].split(": ", 1)[0] == expected

    oversized = SimpleNamespace(
        test_result="z" * 200,
        kind="observation",
        description="reason",
    )
    summary = _attempt_step_summary(SimpleNamespace(description="probe"), oversized)
    assert len(summary) <= 160
    assert "z" * 30 not in summary
