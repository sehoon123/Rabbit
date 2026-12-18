from __future__ import annotations

import re

from cairn.dispatcher.prompting import (
    COMPACT_FACT_MAX_BYTES,
    COMPACT_FACT_PREVIEW_LABEL,
    _compact_fact_description,
    build_decision_context,
)
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta


def test_compact_fact_description_keeps_claim_conditions_label_and_pointer() -> None:
    desc = (
        "Verified access to the internal admin panel on host app-1. "
        + ("Routine probe narration was recorded for later review. " * 20)
        + "This access is not valid unless the origin header matches app-1 and the account remains unlocked. "
        + ("More command transcript detail follows here. " * 20)
        + "\n[Full output: artifact/art_abcdef0123456789]"
    )
    compact = _compact_fact_description(desc)
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert compact.startswith("Verified access to the internal admin panel on host app-1.")
    assert "not valid unless the origin header matches app-1" in compact
    assert COMPACT_FACT_PREVIEW_LABEL in compact
    assert "[Full output: artifact/art_abcdef0123456789]" in compact
    assert compact.count("Routine probe narration") < 20
    assert compact.count("More command transcript") < 20


def test_compact_fact_description_bounds_unicode_and_short_text() -> None:
    short = "Short fact already concise."
    assert _compact_fact_description(short) == short

    desc = (
        "첫 문장은 핵심 결과입니다. "
        + ("가나다라마바사아자차 " * 200)
        + " 조건: 비밀번호는 필요하지 않습니다."
    )
    compact = _compact_fact_description(desc)
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert compact.encode("utf-8").decode("utf-8") == compact
    assert compact.startswith("첫 문장은 핵심 결과입니다.")
    assert COMPACT_FACT_PREVIEW_LABEL in compact


def test_compact_fact_description_fallbacks_for_unfit_sentence_or_pointer() -> None:
    huge_first = ("A" * 1200) + ". Trailing sentence."
    assert _compact_fact_description(huge_first) == huge_first

    huge_pointer = (
        "Core claim is valid. " + ("Narration detail. " * 100)
        + "\n[Full output: artifact/art_" + ("a" * 900) + "]"
    )
    assert _compact_fact_description(huge_pointer) == huge_pointer

    # Exact budget boundary: <= cap is left complete; > cap is labeled preview.
    prefix = "Core claim. "
    under = prefix + ("B" * (COMPACT_FACT_MAX_BYTES - len(prefix)))
    assert len(under.encode("utf-8")) == COMPACT_FACT_MAX_BYTES
    assert _compact_fact_description(under) == under
    over = under + "C"
    compact_over = _compact_fact_description(over)
    assert len(compact_over.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert compact_over != over
    assert COMPACT_FACT_PREVIEW_LABEL in compact_over
    assert compact_over.startswith("Core claim.")


def test_compact_fact_description_no_pointer_repeats_and_embedded_positive() -> None:
    desc = (
        "Primary negative probe did not authenticate. "
        "A valid low-privilege session was also obtained for user demo. "
        + ("Repeated narration. " * 70)
        + "Another unique late condition applies only within the demo tenant."
    )
    compact = _compact_fact_description(desc)
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert COMPACT_FACT_PREVIEW_LABEL in compact
    assert "Primary negative probe did not authenticate." in compact
    assert "A valid low-privilege session was also obtained for user demo." in compact
    assert "[Full output:" not in compact
    assert compact.count("Repeated narration.") <= 1


def _project(facts: list[Fact]) -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="proj_compact",
            title="Compact Test",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[],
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


def _long_fact(fid: str, *, created: str = "2026-01-01T00:00:00Z") -> Fact:
    return Fact(
        id=fid,
        description=(
            f"Core result {fid}: verified behavior on target-{fid}. "
            + ("Detailed command narration and repeated setup transcript. " * 50)
            + f"Do not assume {fid} remains valid unless the matching origin is used. "
            + "\n[Full output: artifact/art_" + (fid * 8) + "]"
        ),
        kind="observation",
        test_result="supported",
        created_at=created,
    )


def test_v2_context_compacts_facts_and_fits_more_while_default_is_unchanged() -> None:
    facts = [Fact(id="origin", description="10.0.0.1", kind="observation")]
    facts.extend(_long_fact(f"f{i:03d}", created=f"2026-01-01T00:{i:02d}:00Z") for i in range(1, 21))
    project = _project(facts)

    default_ctx = build_decision_context(project, byte_limit=12000)
    explicit_default = build_decision_context(project, byte_limit=12000, prompt_group="default")
    elite_ctx = build_decision_context(project, byte_limit=12000, prompt_group="elite")
    mock_ctx = build_decision_context(project, byte_limit=12000, prompt_group="mock")
    v2_ctx = build_decision_context(project, byte_limit=12000, prompt_group="v2")

    assert default_ctx == explicit_default == elite_ctx == mock_ctx
    assert len(v2_ctx.encode("utf-8")) <= 12000

    def selected_count(ctx: str) -> int:
        return len(re.findall(r"^- id: f[0-9]+\b", ctx, re.MULTILINE))

    assert selected_count(v2_ctx) > selected_count(default_ctx)
    flattened_v2 = " ".join(v2_ctx.split())
    assert COMPACT_FACT_PREVIEW_LABEL in flattened_v2
    assert "Core result f020" in flattened_v2
    assert "Do not assume f020 remains valid unless the matching origin is used." in flattened_v2
    assert "[Full output: artifact/art_" in v2_ctx
    assert "kind: observation" in v2_ctx
    assert "test_result: supported" in v2_ctx
    assert v2_ctx.count("Detailed command narration") < 50

def test_compact_fact_description_does_not_split_quoted_evidence_sentences() -> None:
    quoted = (
        "Nmap output: 'All 100 scanned ports are in ignored states. "
        "Not shown: 100 open|filtered udp ports (no-response)'. "
        "This sentinel is not a standalone qualifier."
    )
    desc = (
        "UDP assessment: NO UDP service responded from this vantage. "
        + ("Repeated narration. " * 70)
        + quoted
        + "\n[Full output: artifact/art_quoted1234567890]"
    )
    compact = _compact_fact_description(desc)
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert "Nmap output: 'All 100 scanned ports are in ignored states. Not shown:" in compact
    assert "Not shown: 100 open|filtered udp ports (no-response)'." in compact
    assert COMPACT_FACT_PREVIEW_LABEL in compact
    assert "[Full output: artifact/art_quoted1234567890]" in compact

