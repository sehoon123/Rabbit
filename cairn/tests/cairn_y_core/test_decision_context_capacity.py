"""Selected context diagnostics measure exactly the serialized prefix."""

import hashlib
import json
import uuid

import pytest

from cairn.dispatcher import decision_context_selection as selection
from cairn.dispatcher.decision_context import FrozenDecisionSnapshot, SnapshotRef
from cairn.server.commands import canonical_json_bytes
from cairn.server.models import Fact, Goal, ProjectDecide, ProjectDetail, ProjectMeta, Step

from conftest import make_project


_NOW = "2025-01-01T00:00:00Z"


def _frozen(detail: ProjectDetail, *, knowledge_revision=0, event_seq=1, generation=1) -> FrozenDecisionSnapshot:
    content = canonical_json_bytes(detail.model_dump(mode="json", by_alias=True))
    return FrozenDecisionSnapshot(
        SnapshotRef(
            project_id=detail.project.id, project_created_at=detail.project.created_at,
            execution_id=str(uuid.UUID(int=9_999 + generation)), project_epoch=detail.project.project_epoch,
            generation=generation, knowledge_revision=knowledge_revision, planning_revision=1, event_seq=event_seq,
            snapshot_sha256=hashlib.sha256(content).hexdigest(),
        ),
        detail,
        selection.decision_open_steps(detail),
    )


def _growth_goal(index: int) -> Goal:
    active = index <= 50
    return Goal(
        id=f"g{index:03d}", description=f"Evaluate synthetic subsystem {index:03d} and record its state.",
        status="active" if active else "completed", priority=index % 10, created_at=_NOW,
        completed_at=None if active else _NOW, completion_description=None if active else "Synthetic review completed.",
        completed_by=None if active else "worker:synthetic",
    )


def _growth_step(index: int) -> Step:
    open_step = index <= 500
    fact_id = f"f{index:07d}"
    return Step(
        id=f"s{index:06d}", from_=[fact_id], to=None if open_step else fact_id,
        description=("Inspect synthetic telemetry and reconcile the observed component state." if index <= 2000
                     else f"Review synthetic component {index:05d} and record the resulting observation."),
        goal_id="g001" if index <= 2000 else f"g{(index - 1) % 100 + 1:03d}", priority=index % 11,
        creator="worker:synthetic", created_at=_NOW, concluded_at=None if open_step else _NOW,
    )


@pytest.fixture(scope="module")
def growth_detail():
    """Original synthetic shape: 10,000 Facts, 4,500 concluded and 500 open Steps."""
    return ProjectDetail(
        project=ProjectMeta(id="project-main", title="Synthetic growth project", created_at=_NOW,
                            status="active", bootstrap_enabled=True),
        # The audit sliced server load order (priority, created_at, id) before sorting for serialization.
        goals=sorted((_growth_goal(i) for i in range(1, 101)), key=lambda goal: (goal.priority, goal.id)),
        steps=[_growth_step(i) for i in range(1, 5001)],
        facts=[Fact(id=f"f{i:07d}", created_at=_NOW, description=(
            f"Observation f{i:07d} records synthetic telemetry for component "
            f"{i % 97:02d} under repeatable offline conditions."
        )) for i in range(1, 10_001)],
        findings=[], hints=[],
    )


def test_selected_v4_growth_fixture_reproduces_89_90_goal_boundary(growth_detail):
    one_open = growth_detail.steps[:1] + growth_detail.steps[500:]
    accepted = _frozen(growth_detail.model_copy(update={"goals": growth_detail.goals[:89], "steps": one_open}),
                       knowledge_revision=10_000, event_seq=100_000)
    observed = []
    policy = selection.FINDING_SUMMARY_DECISION_CONTEXT_POLICY
    before = selection.build_selected_decision_context(
        accepted, policy=policy, on_required_prefix=observed.append,
    ).staged_files()
    baseline_sha256 = "5f329563dc3a31463d25e394baedb0958704b5f842cadd10fba381aa694475fd"
    assert hashlib.sha256(canonical_json_bytes({name: data.decode() for name, data in before})).hexdigest() == baseline_sha256
    prefix = selection.measure_selected_decision_required_prefix(accepted, policy=policy)
    assert observed == [prefix]
    assert prefix.utf8_bytes == 32_735
    assert prefix.component_counts == {
        "origin_and_project_metadata": 0, "top_level_goals": 89, "global_progress_overview": 89,
        "open_steps": 1, "unresolved_failures": 0, "evidence_corrections_and_reviews": 0,
    }
    context = json.loads(dict(before)[selection.DECISION_CONTEXT_FILENAME])
    assert len(context["top_level_goals"]) == len(context["progress"]["goals"]) == 89
    assert [row["id"] for row in context["open_steps"]] == [one_open[0].id]
    assert selection.build_selected_decision_context(accepted, policy=policy).staged_files() == before

    refused = _frozen(growth_detail.model_copy(update={"goals": growth_detail.goals[:90], "steps": one_open}),
                      knowledge_revision=10_000, event_seq=100_000)
    for build in (selection.build_selected_decision_context, selection.measure_selected_decision_required_prefix):
        with pytest.raises(selection.DecisionContextBudgetError) as caught:
            build(refused, policy=policy)
        _assert_measurement(caught.value, "global_progress_overview", 90, observed_value=32_897, policy=policy)


def _assert_measurement(
    error, component, count, *, observed_value=None, lower_bound=False, limit=32_768,
    policy=selection.SELECTED_DECISION_CONTEXT_POLICY,
):
    measurement = error.measurement
    assert measurement.policy == policy
    assert (measurement.component, measurement.item_count, measurement.unit, measurement.limit) == (
        component, count, "utf8_bytes", limit,
    )
    assert measurement.is_lower_bound is lower_bound
    assert measurement.observed_value > limit
    if observed_value is not None:
        assert measurement.observed_value == observed_value
    return measurement


def test_selected_context_500_open_steps_floor_is_distinct_from_first_overflow(growth_detail):
    smallest = Step(id="", from_=[], goal_id="", worker="", creator="fixture", description="", created_at=_NOW)
    floor = len(selection._json_bytes([selection._step_row(smallest)] * 500))
    assert floor == 37_501
    original = _frozen(growth_detail, knowledge_revision=10_000, event_seq=100_000)
    with pytest.raises(selection.DecisionContextBudgetError) as caught:
        selection.build_selected_decision_context(original)
    _assert_measurement(caught.value, "global_progress_overview", 100)

    # Isolate the open-list guard by keeping the same Steps with only one Goal.
    first_goal = next(goal for goal in growth_detail.goals if goal.id == "g001")
    fewer_goals = _frozen(growth_detail.model_copy(update={"goals": [first_goal]}),
                          knowledge_revision=10_000, event_seq=100_000)
    with pytest.raises(selection.DecisionContextBudgetError) as caught:
        selection.build_selected_decision_context(fewer_goals)
    assert _assert_measurement(caught.value, "open_steps", 500).observed_value >= floor


def test_selected_context_refuses_all_unsuperseded_failure_rows_instead_of_trimming():
    detail = make_project()
    detail.facts += [Fact(id=f"error-{i:03d}", kind="execution_error", description='오류\n"' * 100)
                     for i in range(200)]
    with pytest.raises(selection.DecisionContextBudgetError) as caught:
        selection.build_selected_decision_context(_frozen(detail))
    _assert_measurement(caught.value, "unresolved_failures", 200)


def test_selected_context_exact_boundary_counts_utf8_and_json_escaping():
    detail = make_project()
    detail.project.title = '한🙂"\\\n'
    # Each complete token encodes to 13 bytes inside the JSON string (3+4+2+2+2).
    initial_size = selection.measure_selected_decision_required_prefix(_frozen(detail)).utf8_bytes
    tokens, tail = divmod(selection.MAX_DECISION_CONTEXT_UTF8_BYTES - initial_size, 13)
    detail.project.title += '한🙂"\\\n' * tokens + 'x' * tail
    frozen = _frozen(detail)
    prefix = selection.measure_selected_decision_required_prefix(frozen)
    assert prefix.utf8_bytes == selection.MAX_DECISION_CONTEXT_UTF8_BYTES
    package = selection.build_selected_decision_context(frozen)
    assert len(package.context) == prefix.utf8_bytes > len(package.context.decode("utf-8"))
    assert json.loads(package.context)["project"]["title"] == detail.project.title
    detail.project.title += 'x'
    with pytest.raises(selection.DecisionContextBudgetError) as caught:
        selection.build_selected_decision_context(_frozen(detail))
    _assert_measurement(caught.value, "evidence_corrections_and_reviews", 0, observed_value=32_769)


def test_selected_context_required_prefix_counts_inconclusive_shell_without_optional_fitting(monkeypatch):
    detail = make_project()
    before = selection.measure_selected_decision_required_prefix(_frozen(detail))
    detail.facts += [Fact(id=f"inconclusive-{i}", description="Inconclusive fixture", test_result="inconclusive")
                     for i in range(3)]
    frozen = _frozen(detail)
    observed = []
    rank_facts = selection._rank_facts

    def assert_prefix_before_ranking(*args):
        assert len(observed) == 1
        return rank_facts(*args)

    with monkeypatch.context() as patch:
        patch.setattr(selection, "_rank_facts", assert_prefix_before_ranking)
        package = selection.build_selected_decision_context(frozen, on_required_prefix=observed.append)

    def unexpected(*_args, **_kwargs):
        pytest.fail("required-only measurement must not rank optional evidence")

    monkeypatch.setattr(selection, "_rank_facts", unexpected)
    after = selection.measure_selected_decision_required_prefix(frozen)
    assert observed == [after]
    assert json.loads(package.context)["inconclusive_tests"]["rows"]
    assert after.utf8_bytes == before.utf8_bytes + len(b',"inconclusive_tests":{"count":3,"rows":[]}')
    assert after.component_counts == before.component_counts | {"inconclusive_tests": 3}


def test_decision_context_budget_inputs_sha256_excludes_claim_metadata_but_hashes_required_rows():
    detail = make_project()
    first = _frozen(detail)
    next_detail = detail.model_copy(deep=True)
    next_detail.project.project_epoch = 1
    next_detail.project.decide = ProjectDecide(
        worker="another fixture", trigger="knowledge", started_at=_NOW, last_heartbeat_at=_NOW,
    )
    second = _frozen(next_detail, knowledge_revision=5, event_seq=120, generation=10)
    assert selection.build_selected_decision_context(first).context != selection.build_selected_decision_context(second).context
    original_key = selection.decision_context_budget_inputs_sha256(first.detail)
    assert selection.decision_context_budget_inputs_sha256(second.detail) == original_key

    amended = next_detail.model_copy(deep=True)
    amended.goals[0].description = "revise"  # Same serialized length as "finish", different required content.
    third = _frozen(amended, knowledge_revision=5, event_seq=120, generation=10)
    assert selection.measure_selected_decision_required_prefix(third) == selection.measure_selected_decision_required_prefix(second)
    assert selection.decision_context_budget_inputs_sha256(third.detail) != original_key


def test_selected_context_reports_originals_index_first_excess_as_lower_bound(monkeypatch):
    detail = make_project()
    detail.facts += [Fact(id=f"large-{i}", description="x" * 20_000) for i in range(4)]
    monkeypatch.setattr(selection, "MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES", 150)
    with pytest.raises(selection.DecisionContextBudgetError) as caught:
        selection.build_selected_decision_context(_frozen(detail))
    _assert_measurement(caught.value, "fact_originals_index", 2, lower_bound=True, limit=150)
