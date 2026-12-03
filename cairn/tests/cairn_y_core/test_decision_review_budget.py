"""Reproducible selected-v5 capacity and serialized request measurement, without a provider."""

from __future__ import annotations

import json
from pathlib import Path
import re

import pytest
import rfc8785

from cairn.context_capacity import MAX_DECISION_CONTEXT_UTF8_BYTES, MAX_DECISION_RETRIEVAL_UTF8_BYTES
from cairn.decision_review import ReviewAnchor, ShadowDecisionSnapshot
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    DECISION_ANNEX_FILENAME, DECISION_CONTEXT_FILENAME, DECISION_INDEX_FILENAME, DECISION_TEST_HISTORY_INDEX_FILENAME,
    DecisionContextBudgetError,
)
from cairn.dispatcher.prompting import operator_context
from cairn.server.automation import _serialize_decision_snapshot
from cairn.server.decision_review_snapshot import project_frozen_decision_review
from cairn.server.models import Fact, Goal, Step
from cairn.server.project_review_admission import ProjectionCapacityError

from conftest import make_project
from test_decision_review_sheet import (
    ACTIVATION, make_review_attempt, make_review_authority, make_review_fixture, review_basis, review_identity, review_resources,
)


def shape_66h():
    project, authority = make_review_fixture()
    conclusions = list(authority.conclusions)
    for n in range(100, 299):
        attempt, step, fact = make_review_attempt(n, takeaway=n % 3 != 0, result=(
            "inconclusive", "not_observed", None, "execution_error", "supported",
        )[n % 5])
        step.description = f"Inspect the pre-supplied redacted record for obligation {n:03d} under the stated conditions."
        fact.description = (
            f"Recorded offline observation {n:03d}; the frozen artifact retains the covered checklist revision. "
            'Field notes: "literal", ambiguous ●, and Korean 승인 상태.'
        )
        if fact.test_key:
            fact.test_key = f"offline-record-{n % 18:02d}"
        project.steps.append(step)
        project.facts.append(fact)
        conclusions.append(attempt)
    for n in range(41):
        project.steps.append(Step(
            id=f"s-extra-{n:03d}", goal_id="g001", from_=["f019"], creator="offline-fixture", created_at=ACTIVATION,
            description="Previously recorded checklist administration, not another observed probe.", abandoned=n >= 12,
        ))
    project.facts.extend(Fact(
        id=f"f-note-{n:03d}", description=f"Imported redacted annotation {n}; this does not attest an Execute conclusion.",
    ) for n in range(28))
    project.hints[0].content = 'Use the attached attested record only; preserve "READY" and never substitute {review_json}.'
    return project, authority.model_copy(update={
        "basis": review_basis(project, basis_seq=500, as_of="2026-01-04T04:00:00Z"),
        "conclusions": tuple(conclusions),
        "dispositions": authority.dispositions.model_copy(update={"abandoned": 29}),
    })


def growth_shape(fact_count: int, goal_count: int, open_count: int):
    """Synthetic counts/types from the growth audit; no historic outcome is inferred from closed rows."""
    project = make_project()
    project.project.id = "project-main"
    project.project.title = "Synthetic growth project"
    project.hints = []
    project.goals = [Goal(
        id=f"g{i:03d}", description=f"Evaluate synthetic subsystem {i:03d} and record its state.",
        status="active" if i <= 50 else "completed", priority=i % 10, created_at=ACTIVATION,
        completed_at=None if i <= 50 else ACTIVATION, completion_description=None if i <= 50 else "Synthetic review completed.",
        completed_by=None if i <= 50 else "worker:synthetic",
    ) for i in range(1, goal_count + 1)]
    project.facts = [Fact(
        id=f"f{i:07d}", description=(
            f"Observation f{i:07d} records synthetic telemetry for component {i % 97:02d} under repeatable offline conditions."
        ), created_at=ACTIVATION, source_fact_ids=[f"f{i - 1:07d}"] if i > 1 else [],
    ) for i in range(1, fact_count + 1)]
    project.steps = [Step(
        id=f"s{i:06d}", goal_id="g001", creator="worker:synthetic", created_at=ACTIVATION,
        from_=[f"f{(i - 1) % fact_count + 1:07d}"],
        description="Inspect synthetic telemetry and reconcile the observed component state.",
        priority=i % 11, to=f"f{(i - 1) % fact_count + 1:07d}" if i > open_count else None,
        concluded_at=ACTIVATION if i > open_count else None,
    ) for i in range(1, 4_501 + open_count)]
    authority = make_review_authority(project, basis=review_basis(project, basis_seq=100_000))
    focus = authority.eligible_foci[0].model_copy(update={
        "anchor": ReviewAnchor(kind="coverage_start", event_seq=10, at=ACTIVATION),
        "unverified_criteria": None, "inventory_complete": False, "history_complete": False, "unknown_since": 4_500,
    })
    return project, authority.model_copy(update={"eligible_foci": (focus,)})


def frozen_package(project, authority, resources):
    review = project_frozen_decision_review(project, authority, resources)
    snapshot, digest = _serialize_decision_snapshot(ShadowDecisionSnapshot(**dict(project), decision_review=review))
    pin = derive_decision_context_pin(
        snapshot, review_identity(authority.basis, digest), project_id=project.project.id,
        project_created_at=project.project.created_at, policy=resources.policy,
    )
    return pin.model_package(), len(snapshot)


def test_selected_v5_preserves_66h_shape_required_rows_and_stages_bounded_lookup():
    project, authority = shape_66h()
    package, _ = frozen_package(project, authority, review_resources())
    sheet, main = json.loads(package.review_sheet), json.loads(package.context)
    assert len(project.facts) == 230 and len(project.steps) == 241
    assert sheet["window"]["attempts_since"] == 200 and sheet["coverage"]["older_focus_concluded"] == 196
    assert len(sheet["recent"]) == 4 and len(main["open_steps"]) == 12
    assert len(package.context) <= MAX_DECISION_CONTEXT_UTF8_BYTES
    assert len(package.review_sheet + package.index + package.annex) <= MAX_DECISION_RETRIEVAL_UTF8_BYTES
    assert package.test_history_lookup_files


@pytest.mark.parametrize("facts,goals,opens,refusal,item_count", [
    (1_000, 1, 1, None, None), (1_000, 89, 1, None, None), (1_000, 90, 1, "unresolved_failures", 0),
    (1_000, 100, 500, "global_progress_overview", 100), (1_000, 1, 500, "open_steps", 500),
])
def test_selected_v5_growth_never_trims_a_required_component(facts, goals, opens, refusal, item_count):
    project, authority = growth_shape(facts, goals, opens)
    if refusal is None:
        package, _ = frozen_package(project, authority, review_resources())
        assert len(json.loads(package.context)["open_steps"]) == opens
        assert json.loads(package.review_sheet)["coverage"]["unknown_since"] == 4_500
    else:
        with pytest.raises(DecisionContextBudgetError) as raised:
            frozen_package(project, authority, review_resources())
        assert raised.value.measurement.component == refusal
        assert raised.value.measurement.item_count == item_count
        assert raised.value.measurement.observed_value > raised.value.measurement.limit == MAX_DECISION_CONTEXT_UTF8_BYTES


# ByteLex-4 is a deterministic offline comparison proxy, not a provider tokenizer.
_BYTE_LEX = re.compile(r"\w+|\s+|[^\w\s]")
_TEMPLATE_FIELDS = re.compile(r"\{(max_steps|decision_context_ref|review_json)\}")


def bytelex4(text: str) -> int:
    return sum((len(token.encode("utf-8")) + 3) // 4 for token in _BYTE_LEX.findall(text))


def measure_inputs(project, package, template: str):
    substitutions = {"max_steps": "3", "decision_context_ref": DECISION_CONTEXT_FILENAME, "review_json": ""}
    instructions = operator_context(project) + _TEMPLATE_FIELDS.sub(lambda match: substitutions[match[1]], template)
    substitutions["review_json"] = package.review_sheet.decode("utf-8")
    user = operator_context(project) + _TEMPLATE_FIELDS.sub(lambda match: substitutions[match[1]], template)
    messages = [{"role": "system", "content": "Offline read-only review of frozen fixture records."}, {"role": "user", "content": user}]
    payload = {"messages": messages, "tools": [{"name": "read_frozen_fixture", "parameters": {"file": "string"}}]}
    serialized = [rfc8785.dumps(payload)]
    reread_names = [DECISION_INDEX_FILENAME, DECISION_ANNEX_FILENAME]
    if package.test_history_lookup_files:
        reread_names.extend([DECISION_TEST_HISTORY_INDEX_FILENAME, package.test_history_lookup_files[0][0]])
    files = dict(package.staged_files())
    for filename in (DECISION_CONTEXT_FILENAME, *reread_names):
        messages.append({"role": "assistant", "tool_call": {"name": "read_frozen_fixture", "arguments": {"file": filename}}})
        messages.append({"role": "tool", "name": "read_frozen_fixture", "content": files[filename].decode("utf-8")})
        serialized.append(rfc8785.dumps(payload))
    request_counts = [bytelex4(request.decode("utf-8")) for request in serialized]
    component_counts = {
        "instructions": bytelex4(instructions), "sheet": bytelex4(substitutions["review_json"]),
        "main": bytelex4(package.context.decode("utf-8")),
        "optional": sum(bytelex4(files[filename].decode("utf-8")) for filename in reread_names),
    }
    return {
        "sheet_bytes": len(package.review_sheet), "main_bytes": len(package.context),
        "retrieval_bytes": len(package.review_sheet) + len(package.index) + len(package.annex),
        "reread_bytes": sum(len(files[filename]) for filename in reread_names),
        "peak_request_bytes": max(map(len, serialized)), "cumulative_request_bytes": sum(map(len, serialized)),
        "bytelex4_proxy": component_counts | {
            "wrappers": request_counts[-1] - sum(component_counts.values()), "peak": max(request_counts),
            "cumulative": sum(request_counts), "first": request_counts[0], "after_main": request_counts[1],
        },
    }


def measure_budget(design: Path):
    match = re.search(r"```text\n(# Decide: frozen evidence review\n.*?)\n```", design.read_text(encoding="utf-8"), re.S)
    template = match[1] + "\n"
    resources = review_resources(prompt=template.encode("utf-8"))
    fixtures = [
        ("66h / 230 Facts / 241 Steps", shape_66h),
        ("1k Facts / 1 Goal / 1 open", lambda: growth_shape(1_000, 1, 1)),
        ("10k Facts / 1 Goal / 1 open", lambda: growth_shape(10_000, 1, 1)),
        ("50k Facts / 1 Goal / 1 open", lambda: growth_shape(50_000, 1, 1)),
        ("1k Facts / 89 Goals / 1 open", lambda: growth_shape(1_000, 89, 1)),
        ("1k Facts / 90 Goals / 1 open", lambda: growth_shape(1_000, 90, 1)),
        ("1k Facts / 1 Goal / 500 open", lambda: growth_shape(1_000, 1, 500)),
        ("1k Facts / 100 Goals / 500 open", lambda: growth_shape(1_000, 100, 500)),
    ]
    measured = []
    for name, make_fixture in fixtures:
        project, authority = make_fixture()
        try:
            package, snapshot_size = frozen_package(project, authority, resources)
        except (DecisionContextBudgetError, ProjectionCapacityError) as exc:
            measured.append({"fixture": name, "refusal": exc.measurement.model_dump(mode="json")})
        else:
            measured.append({"fixture": name, "snapshot_bytes": snapshot_size} | measure_inputs(project, package, template))
    return measured
