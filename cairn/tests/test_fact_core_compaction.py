from __future__ import annotations

import re

from cairn.dispatcher.prompting import (
    COMPACT_FACT_MAX_BYTES,
    COMPACT_FACT_PREVIEW_LABEL,
    _compact_fact_description,
    _full_fact_ref,
    _truncate_preserving_pointer_bytes,
    build_decision_context,
)
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step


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

def test_compact_preview_appends_readable_full_fact_pointer() -> None:
    desc = _long_fact("f001").description
    assert "[Full output: artifact/art_" in desc
    compact = _compact_fact_description(desc, full_fact_ref="fact/f001.txt")
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert "[Full Fact: fact/f001.txt]" in compact
    assert "[Full output: artifact/art_f001f001f001f001f001f001f001f001]" in compact
    assert COMPACT_FACT_PREVIEW_LABEL in compact

    truncated = _truncate_preserving_pointer_bytes(compact, 190)
    assert "[Full Fact: fact/f001.txt]" in truncated
    assert "[Full output: artifact/art_f001f001f001f001f001f001f001f001]" in truncated


def test_v2_context_collects_selected_compacted_fact_ids_only() -> None:
    facts = [
        Fact(id="origin", description="10.0.0.1", kind="observation"),
        _long_fact("f001", created="2026-01-01T00:01:00Z"),
        _long_fact("f002", created="2026-01-01T00:02:00Z"),
    ]
    project = _project(facts)

    default_ids: set[str] = set()
    default_ctx = build_decision_context(project, byte_limit=4000, compacted_fact_ids=default_ids)
    assert default_ids == set()
    assert "[Full Fact:" not in default_ctx

    v2_ids: set[str] = set()
    v2_ctx = build_decision_context(
        project, byte_limit=4000, prompt_group="v2", compacted_fact_ids=v2_ids,
    )
    flattened = " ".join(v2_ctx.split())
    assert "[Full Fact: fact/f001.txt]" in flattened
    assert "[Full Fact: fact/f002.txt]" in flattened
    assert {"f001", "f002"} <= v2_ids
    assert "origin" not in v2_ids


def test_invalid_fact_id_is_not_compacted_or_collected() -> None:
    assert _full_fact_ref("f001") == "fact/f001.txt"
    assert _full_fact_ref("origin") == "fact/origin.txt"
    assert _full_fact_ref("../f001") is None
    assert _full_fact_ref("f/001") is None
    assert _full_fact_ref("") is None

    desc = _long_fact("f001").description
    bad = Fact(id="bad/id", description=desc, kind="observation", created_at="2026-01-01T00:01:00Z")
    project = _project([Fact(id="origin", description="10.0.0.1", kind="observation"), bad])
    ids: set[str] = set()
    ctx = build_decision_context(project, byte_limit=12000, prompt_group="v2", compacted_fact_ids=ids)
    assert ids == set()
    assert "bad/id" in ctx
    assert "[Full Fact:" not in ctx
    # An unaddressable Fact is left raw rather than advertised as consultable.
    assert COMPACT_FACT_PREVIEW_LABEL not in ctx

def test_compacted_preview_multibyte_boundary_preserves_full_fact_pointer() -> None:
    desc = (
        "핵심 결과: 대상 검증 완료. "
        + ("가나다라마바사아자차 " * 120)
        + "조건: 이 결과는 실패하지 않은 경우에만 유효합니다. "
        + "\n[Full output: artifact/art_" + ("a" * 32) + "]"
    )
    compact = _compact_fact_description(desc, full_fact_ref="fact/f001.txt")
    assert len(compact.encode("utf-8")) <= COMPACT_FACT_MAX_BYTES
    assert compact.encode("utf-8").decode("utf-8") == compact
    assert compact.startswith("핵심 결과: 대상 검증 완료.")
    assert COMPACT_FACT_PREVIEW_LABEL in compact
    assert "[Full Fact: fact/f001.txt]" in compact
    assert "[Full output: artifact/art_" in compact


def test_compact_fact_description_falls_back_when_pointer_block_does_not_fit() -> None:
    desc = "Core claim. " + ("Filler sentence. " * 100)
    compact = _compact_fact_description(desc, max_bytes=40, full_fact_ref="fact/f001.txt")
    assert compact == desc
    assert "[Full Fact:" not in compact

    huge_pointer = (
        "Core claim. " + ("Filler sentence. " * 100)
        + "\n[Full output: artifact/art_" + ("a" * 900) + "]"
    )
    assert _compact_fact_description(huge_pointer, full_fact_ref="fact/f001.txt") == huge_pointer
    assert "[Full Fact:" not in huge_pointer


def test_overflow_branch_preserves_full_fact_pointer_and_collector() -> None:
    project = _project([
        Fact(id="origin", description="10.0.0.1", kind="observation"),
        _long_fact("f001", created="2026-01-01T00:01:00Z"),
    ])
    project.steps.append(Step(
        id="s001",
        **{"from": ["f001"]},
        description="Check the referenced long fact",
        creator="decide-1",
        created_at="2026-01-01T00:02:00Z",
    ))
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=1200, prompt_group="v2", compacted_fact_ids=collected,
    )
    flattened = " ".join(ctx.split())
    assert len(ctx.encode("utf-8")) <= 1200
    assert "[Full Fact: fact/f001.txt]" in flattened
    assert collected == {"f001"}


def test_compacted_fact_ids_match_final_context_when_budget_drops_facts() -> None:
    facts = [Fact(id="origin", description="10.0.0.1", kind="observation")]
    facts.extend(_long_fact(f"f{i:03d}", created=f"2026-01-01T00:{i:02d}:00Z") for i in range(1, 11))
    project = _project(facts)
    collected: set[str] = set()
    ctx = build_decision_context(
        project, byte_limit=2500, prompt_group="v2", compacted_fact_ids=collected,
    )
    flattened = " ".join(ctx.split())
    rendered_ids = set(re.findall(r"\[Full Fact: fact/(f[0-9]+)\.txt\]", flattened))
    assert rendered_ids == collected
    assert 0 < len(collected) < 10

