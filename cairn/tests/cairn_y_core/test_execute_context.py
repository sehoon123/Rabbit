from __future__ import annotations

import json

import pytest

from cairn.dispatcher.execute_context import (
    COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
    ExecuteContextCriticalError,
    FullGraphReread,
    MAX_WORKING_CONTEXT_ENTITIES,
    MAX_WORKING_CONTEXT_UTF8_BYTES,
    compose_execute_prompt,
)
from cairn.dispatcher.prompting import operator_context, serialize_graph
from cairn.server.models import (
    Fact,
    Goal,
    Hint,
    ProjectDetail,
    ProjectMeta,
    Step,
)
from test_decision_context import _detail as _validated_detail


def _step(**updates) -> Step:
    values = {
        "id": "s-current",
        "from_": ["f-direct"],
        "description": "한 번의 관찰로 질문을 판별한다",
        "goal_id": "g-child",
        "creator": "decider",
        "created_at": "2026-01-01T00:00:02Z",
    }
    values.update(updates)
    return Step(**values)


def _project(*, step: Step | None = None, facts=None, evidence=None) -> ProjectDetail:
    current = step or _step()
    return ProjectDetail(
        project=ProjectMeta(
            id="proj-context",
            title="context",
            status="active",
            bootstrap_enabled=True,
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts or [Fact(id="f-direct", description="direct evidence")],
        steps=[current],
        goals=[
            Goal(
                id="g-root",
                description="root completion condition",
                created_at="2026-01-01T00:00:00Z",
            ),
            Goal(
                id="g-child",
                description="child completion condition",
                parent_goal_id="g-root",
                created_at="2026-01-01T00:00:01Z",
            ),
        ],
        findings=[],
        hints=[
            Hint(
                id="h1",
                content="keep the bounded scope",
                creator="operator",
                created_at="2026-01-01T00:00:01Z",
            )
        ],
        evidence=evidence,
    )


def _compose(project: ProjectDetail, step: Step, **kwargs) -> str:
    return compose_execute_prompt(
        project=project,
        current_step=step,
        task_prompt="TASK\nFULL-GRAPH",
        full_graph=FullGraphReread(
            kind="staged",
            reference="read /tmp/graph.yaml fully",
            graph_yaml=serialize_graph(project).strip(),
        ),
        **kwargs,
    )


def _context_text(prompt: str) -> str:
    if not prompt.startswith("# Execute working context\n"):
        return ""
    return prompt[:prompt.index("# Project hints\n")]


def _payload(prompt: str) -> dict:
    context = _context_text(prompt)
    assert context
    return json.loads(context[context.index("{"):].strip())


def test_context_is_deterministic_under_shuffled_project_collections() -> None:
    step = _step()
    project = _project(
        step=step,
        facts=[
            Fact(id="f-ancestor", description="ancestor"),
            Fact(id="f-direct", description="direct", source_fact_ids=["f-ancestor"]),
        ],
    )
    shuffled = project.model_copy(update={
        "facts": list(reversed(project.facts)),
        "goals": list(reversed(project.goals)),
        "steps": list(reversed(project.steps)),
        "hints": list(reversed(project.hints)),
    })

    assert _compose(project, step) == _compose(shuffled, step)


def test_context_obeys_utf8_byte_and_entity_bounds_and_prioritizes_direct_sources() -> None:
    direct_ids = [f"f-{index:02d}" for index in range(50)]
    step = _step(from_=direct_ids, description="관찰" * 6000)
    facts = [
        Fact(id=fact_id, description=("증거" * 1000) + fact_id)
        for fact_id in reversed(direct_ids)
    ]
    prompt = _compose(_project(step=step, facts=facts), step)
    context = _context_text(prompt)
    payload = _payload(prompt)

    assert len(context.encode("utf-8")) <= MAX_WORKING_CONTEXT_UTF8_BYTES
    assert payload["entity_count"] <= MAX_WORKING_CONTEXT_ENTITIES
    assert payload["facts"][0]["id"] == "f-00"
    assert payload["current_step"]["description_truncated"] is True
    assert payload["omissions"]["facts"] > 0


def test_relevant_failures_rank_neighborhood_then_goal_producers() -> None:
    step = _step(from_=["f-direct"])
    prior = _step(id="s-prior", from_=["f-origin"], goal_id="g-root")
    facts = [
        Fact(id="f-origin", description="origin"),
        Fact(
            id="f-direct",
            description="direct failure",
            kind="negative_result",
            source_fact_ids=["f-ancestor"],
        ),
        Fact(id="f-ancestor", description="ancestor error", kind="execution_error"),
        Fact(
            id="f-reverse",
            description="downstream error",
            kind="execution_error",
            source_fact_ids=["f-direct"],
        ),
        Fact(
            id="f-goal",
            description="same-goal failure",
            kind="negative_result",
            producer_step_id="s-prior",
        ),
        Fact(id="f-unrelated", description="other", kind="execution_error"),
    ]
    project = _project(step=step, facts=facts).model_copy(update={"steps": [prior, step]})
    failures = _payload(_compose(project, step))["relevant_failures"]

    assert [(row["fact_id"], row["relevance_rank"]) for row in failures] == [
        ("f-direct", 0),
        ("f-ancestor", 1),
        ("f-reverse", 2),
        ("f-goal", 3),
    ]


def test_provenance_cycles_and_dangling_ids_degrade_with_diagnostics() -> None:
    step = _step(from_=["f-direct"])
    project = _project(
        step=step,
        facts=[
            Fact(
                id="f-direct",
                description="direct",
                source_fact_ids=["f-cycle", "f-missing"],
            ),
            Fact(id="f-cycle", description="cycle", source_fact_ids=["f-direct"]),
        ],
    )
    payload = _payload(_compose(project, step))

    assert "provenance_cycle" in payload["diagnostics"]
    assert "provenance_unresolved" in payload["diagnostics"]
    assert "f-missing" not in payload["raw_reread"]["fact_ids"]
    assert "f-missing" in payload["unresolved_fact_ids"]
    assert "f-missing" not in payload["advisory_fact_ids_not_in_frozen_graph"]


def test_missing_evidence_and_unresolved_goal_are_noncritical() -> None:
    step = _step(goal_id="g-missing")
    project = _project(step=step).model_copy(update={"goals": []})
    payload = _payload(_compose(project, step))

    assert payload["evidence"]["availability"] == "unavailable"
    assert payload["goals"] == []
    assert "goal_unresolved" in payload["diagnostics"]
    assert payload["current_step"]["goal_id"] == "g-missing"


def test_project_and_current_step_identity_fail_closed() -> None:
    step = _step()
    project = _project(step=step)
    blank_project = project.model_copy(
        update={"project": project.project.model_copy(update={"id": ""})},
    )
    with pytest.raises(ExecuteContextCriticalError, match="project identity"):
        _compose(blank_project, step)

    absent = project.model_copy(update={"steps": []})
    with pytest.raises(ExecuteContextCriticalError, match="absent"):
        _compose(absent, step)

    duplicate = project.model_copy(update={"steps": [step, step.model_copy()]})
    with pytest.raises(ExecuteContextCriticalError, match="duplicated"):
        _compose(duplicate, step)

    changed_instance = step.model_copy(update={"created_at": "2026-01-02T00:00:00Z"})
    with pytest.raises(ExecuteContextCriticalError, match="instance"):
        _compose(project, changed_instance)


def test_noncanonical_artifact_is_retained_but_not_claimed_readable() -> None:
    step = _step()
    project = _project(
        step=step,
        facts=[
            Fact(
                id="f-direct",
                description="direct",
                artifact_ids=["legacy/artifact", "art_" + "a" * 32],
            )
        ],
    )
    payload = _payload(_compose(project, step))
    artifacts = payload["raw_reread"]["artifacts"]

    assert artifacts == [
        {
            "canonical_id_syntax": True,
            "id": "art_" + "a" * 32,
            "managed_tool_available": False,
            "read_success_guaranteed": False,
        },
        {
            "canonical_id_syntax": False,
            "id": "legacy/artifact",
            "managed_tool_available": False,
            "read_success_guaranteed": False,
        },
    ]


def _validated_review_project(reason: str) -> tuple[ProjectDetail, Step]:
    data = _validated_detail("v2").model_dump(mode="json", by_alias=True)
    if reason == "confirmed_conflict":
        reviewed = next(row for row in data["steps"] if row["id"] == "s_reviewed")
        reviewed["from"] = ["f_current"]
        assessment = next(
            row for row in data["evidence"]["fact_assessments"]
            if row["fact_id"] == "f_current"
        )
        data["evidence"]["step_reviews"][0]["from_fact_id"] = "f_current"
        data["evidence"]["step_reviews"][0]["cause"] = assessment["review"]
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")
    return project, step


@pytest.mark.parametrize(
    ("reason", "required_commands"),
    [
        ("confirmed_conflict", {"conflict_candidate", "confirm_conflict"}),
        ("superseded", {"supersedes"}),
    ],
)
def test_validated_relation_derived_reviews_are_atomic_at_boundaries(
    reason: str, required_commands: set[str],
) -> None:
    project, step = _validated_review_project(reason)
    payload = _payload(_compose(project, step))
    commands = {row["command"] for row in payload["evidence"]["relations"]}
    assert required_commands <= commands
    [review] = payload["evidence"]["current_step_reviews"]
    assert review["cause"]["reason_code"] == reason
    rendered_fact_ids = {row["id"] for row in payload["facts"]}
    for relation in payload["evidence"]["relations"]:
        endpoints = (
            relation.get("fact_ids")
            or [relation["replaced_fact_id"], relation["replacement_fact_id"]]
        )
        assert set(endpoints) <= rendered_fact_ids
        assert "evidence_ref" in relation and "support_access" in relation
    if reason == "confirmed_conflict":
        confirmation = next(
            row for row in payload["evidence"]["relations"]
            if row["command"] == "confirm_conflict"
        )
        assert confirmation["candidate_event_seq"] in {
            row["audit"]["event_seq"]
            for row in payload["evidence"]["relations"]
            if row["command"] == "conflict_candidate"
        }

    unbounded = _compose(project, step)
    baseline_bytes = len(unbounded[unbounded.index("# Project hints"):].encode("utf-8"))
    saw_omitted_review = False
    for available in range(1000, 6000, 100):
        prompt = _compose(
            project,
            step,
            max_prompt_utf8_bytes=baseline_bytes + available,
        )
        if not prompt.startswith("# Execute working context"):
            continue
        bounded = _payload(prompt)
        bounded_commands = {
            row["command"] for row in bounded["evidence"]["relations"]
        }
        if "confirm_conflict" in bounded_commands:
            assert "conflict_candidate" in bounded_commands
        if bounded["evidence"]["current_step_reviews"]:
            assert required_commands <= bounded_commands
        elif bounded["omissions"]["reviews"]:
            saw_omitted_review = True
    assert saw_omitted_review


def test_long_direct_references_and_goal_lineage_keep_bounded_core() -> None:
    direct_ids = [f"fact-{index:02d}-" + "x" * 96 for index in range(64)]
    goals = [
        Goal(
            id=f"goal-{index:02d}",
            description=f"goal {index} " + "가" * 900,
            parent_goal_id=f"goal-{index - 1:02d}" if index else None,
            created_at=f"2026-01-01T00:00:{index:02d}Z",
        )
        for index in range(32)
    ]
    step = _step(from_=direct_ids, goal_id="goal-31")
    project = _project(
        step=step,
        facts=[Fact(id=fact_id, description="d" * 2000) for fact_id in direct_ids],
    ).model_copy(update={"goals": goals})

    prompt = _compose(project, step)
    payload = _payload(prompt)

    assert len(prompt[:prompt.index("# Project hints")].encode("utf-8")) <= MAX_WORKING_CONTEXT_UTF8_BYTES
    assert payload["current_step"]["id"] == step.id
    assert payload["current_step"]["from_total"] == 64
    assert len(payload["current_step"]["from"]) <= 16
    assert payload["current_step"]["from_omitted"] == 64 - len(payload["current_step"]["from"])
    assert payload["goals"][0]["id"] == "goal-31"
    goal_ids = [row["id"] for row in payload["goals"]]
    assert goal_ids == [f"goal-{index:02d}" for index in range(31, 31 - len(goal_ids), -1)]
    assert payload["omissions"]["goals"] == 32 - len(goal_ids)
    assert payload["entity_count"] <= MAX_WORKING_CONTEXT_ENTITIES


def test_frozen_graph_snapshot_controls_reread_not_advisory_projection() -> None:
    frozen_step = _step(from_=["f-direct"])
    frozen_project = _project(step=frozen_step)
    advisory_step = _step(from_=["f-advisory"])
    advisory_project = _project(
        step=advisory_step,
        facts=[Fact(id="f-advisory", description="newer advisory observation")],
    )

    payload = _payload(compose_execute_prompt(
        project=advisory_project,
        current_step=advisory_step,
        task_prompt="TASK\nFULL-GRAPH",
        full_graph=FullGraphReread(
            kind="staged",
            reference="read frozen graph fully",
            graph_yaml=serialize_graph(frozen_project).strip(),
        ),
    ))

    assert payload["facts"][0]["id"] == "f-advisory"
    assert payload["facts"][0]["frozen_graph_membership"] == "absent"
    assert payload["raw_reread"]["fact_ids"] == []
    assert payload["advisory_fact_ids_not_in_frozen_graph"] == ["f-advisory"]
    assert "advisory_fact_not_in_frozen_graph" in payload["diagnostics"]


def test_provenance_is_resolved_unique_deterministic_and_cycle_correct() -> None:
    facts = [
        Fact(id="D", description="direct", source_fact_ids=["B", "A"]),
        Fact(id="A", description="left", source_fact_ids=["C"]),
        Fact(id="B", description="right", source_fact_ids=["C"]),
        Fact(id="C", description="shared"),
        Fact(id="unrelated", description="not a neighbor", source_fact_ids=["missing"]),
    ]
    step = _step(from_=["D"])
    payload = _payload(_compose(_project(step=step, facts=facts), step))
    permuted = _payload(_compose(
        _project(
            step=step,
            facts=[facts[4], facts[2], facts[0].model_copy(update={"source_fact_ids": ["A", "B"]}), facts[3], facts[1]],
        ),
        step,
    ))

    assert "provenance_cycle" not in payload["diagnostics"]
    assert [row["id"] for row in payload["facts"]] == ["D", "A", "B", "C"]
    assert "unrelated" not in {row["id"] for row in payload["facts"]}
    assert payload == permuted

    cyclic = _project(
        step=step,
        facts=[
            Fact(id="D", description="direct", source_fact_ids=["A"]),
            Fact(id="A", description="left", source_fact_ids=["B"]),
            Fact(id="B", description="right", source_fact_ids=["A"]),
        ],
    )
    assert "provenance_cycle" in _payload(_compose(cyclic, step))["diagnostics"]


def test_relation_artifact_support_precedes_sixty_four_ordinary_fact_refs() -> None:
    project, step = _validated_review_project("confirmed_conflict")
    data = project.model_dump(mode="json", by_alias=True)
    current = next(row for row in data["facts"] if row["id"] == "f_current")
    source_ids = [f"ordinary-source-{index:02d}" for index in range(64)]
    current["source_fact_ids"] = source_ids
    assessment_template = next(
        row for row in data["evidence"]["fact_assessments"]
        if row["fact_id"] == "origin"
    )
    for fact_id in source_ids:
        data["facts"].append({
            "id": fact_id,
            "description": "ordinary source",
            "producer_step_id": None,
            "producer_execution_id": None,
            "kind": "observation",
            "created_at": "2026-02-03T04:30:00Z",
            "source_fact_ids": [],
            "artifact_ids": [],
        })
        data["evidence"]["fact_assessments"].append({
            **assessment_template, "fact_id": fact_id,
        })
    data["evidence"]["fact_assessments"].sort(key=lambda row: row["fact_id"])
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")

    payload = _payload(_compose(project, step))
    artifact_ids = [row["id"] for row in payload["raw_reread"]["artifacts"]]

    assert "artifact-relation-only" in artifact_ids
    assert len(payload["raw_reread"]["fact_ids"]) < 64
    candidate = next(
        row for row in payload["evidence"]["relations"]
        if row["command"] == "conflict_candidate"
    )
    assert candidate["support_access"]["id"] == "artifact-relation-only"
    assert candidate["support_access"]["read_success_guaranteed"] is False
    assert payload["omissions"]["raw_fact_refs"] > 0


def test_compact_fact_rows_survive_sixty_four_256_byte_source_ids() -> None:
    source_ids = [f"{index:02d}" + "x" * 254 for index in range(64)]
    direct = Fact(
        id="f-direct",
        description="retain this direct negative result",
        kind="negative_result",
        source_fact_ids=source_ids,
    )
    step = _step(from_=["f-direct"])
    project = _project(
        step=step,
        facts=[direct, *[Fact(id=fact_id, description="source") for fact_id in source_ids]],
    )

    payload = _payload(_compose(project, step))
    direct_row = next(row for row in payload["facts"] if row["id"] == "f-direct")

    assert payload["current_step"]["id"] == step.id
    assert payload["goals"][0]["id"] == "g-child"
    assert direct_row["description"] == "retain this direct negative result"
    assert direct_row["kind"] == "negative_result"
    assert direct_row["source_fact_ids_total"] == 64
    assert len(direct_row["source_fact_ids"]) == 4
    assert direct_row["source_fact_ids_omitted"] == 60
    assert payload["relevant_failures"][0]["fact_id"] == "f-direct"


def test_over_byte_multibyte_id_is_omitted_without_rewritten_prefix() -> None:
    over_byte_id = "가" * 256
    step = _step(from_=[over_byte_id, "f-direct"])
    project = _project(step=step)
    context = _context_text(_compose(project, step))
    payload = json.loads(context[context.index("{"):].strip())

    assert payload["current_step"]["from"] == ["f-direct"]
    assert payload["current_step"]["from_total"] == 2
    assert payload["current_step"]["from_omitted"] == 1
    assert over_byte_id not in context
    assert ("가" * 85) not in context
    assert payload["omissions"]["id_refs"] > 0


@pytest.mark.parametrize("graph_yaml", ["not-a-project-graph", "facts: [{id: 17}]"])
def test_unavailable_frozen_index_uses_unknown_not_absence(graph_yaml: str) -> None:
    step = _step()
    project = _project(step=step)
    payload = _payload(compose_execute_prompt(
        project=project,
        current_step=step,
        task_prompt="TASK",
        full_graph=FullGraphReread(
            kind="staged",
            reference="read graph",
            graph_yaml=graph_yaml,
        ),
    ))

    assert payload["facts"][0]["frozen_graph_membership"] == "unknown"
    assert payload["raw_reread"]["fact_ids"] == []
    assert payload["advisory_fact_ids_not_in_frozen_graph"] == []
    assert payload["frozen_graph_membership_unknown_fact_ids"] == ["f-direct"]
    assert "frozen_graph_index_unavailable" in payload["diagnostics"]


def test_double_digit_raw_omissions_fit_at_exact_boundary() -> None:
    source_ids = [f"source-{index:02d}" for index in range(64)]
    artifact_ids = [f"artifact-{index:02d}" for index in range(64)]
    step = _step()
    project = _project(
        step=step,
        facts=[
            Fact(
                id="f-direct",
                description="compact",
                source_fact_ids=source_ids,
                artifact_ids=artifact_ids,
            ),
            *[Fact(id=fact_id, description="source") for fact_id in source_ids],
        ],
    )
    baseline = operator_context(project) + "TASK\nFULL-GRAPH"
    baseline_bytes = len(baseline.encode("utf-8"))
    boundary = None
    previous = 1024
    for available in range(1024, 8193, 64):
        prompt = _compose(
            project, step, max_prompt_utf8_bytes=baseline_bytes + available,
        )
        if prompt.startswith("# Execute working context"):
            candidate = _payload(prompt)
            if candidate["omissions"]["artifact_refs"] >= 10:
                for exact_available in range(previous, available + 1):
                    exact = _compose(
                        project,
                        step,
                        max_prompt_utf8_bytes=baseline_bytes + exact_available,
                    )
                    if exact.startswith("# Execute working context") and (
                        _payload(exact)["omissions"]["artifact_refs"] >= 10
                    ):
                        boundary = exact_available
                        break
                break
        previous = available + 1
    assert boundary is not None
    exact_limit = baseline_bytes + boundary
    exact = _compose(project, step, max_prompt_utf8_bytes=exact_limit)
    payload = _payload(exact)

    assert exact.endswith(baseline)
    assert len(exact.encode("utf-8")) <= exact_limit
    assert payload["omissions"]["artifact_refs"] >= 10
    assert payload["current_step"]["id"] == step.id
    assert payload["facts"][0]["id"] == "f-direct"


def test_operator_project_owns_baseline_hints_near_transport_limit() -> None:
    step = _step()
    advisory = _project(step=step)
    latest_hint = "latest-authority-hint-" + "h" * 1000
    latest = advisory.model_copy(update={
        "hints": [Hint(
            id="latest-hint",
            content=latest_hint,
            creator="operator",
            created_at="2026-01-01T00:00:03Z",
        )],
    })
    task_prompt = "TASK\n" + "t" * 124_000
    baseline = operator_context(latest) + task_prompt

    prompt = compose_execute_prompt(
        project=advisory,
        operator_project=latest,
        current_step=step,
        task_prompt=task_prompt,
        full_graph=FullGraphReread(
            kind="staged",
            reference="read graph",
            graph_yaml=serialize_graph(latest).strip(),
        ),
        max_prompt_utf8_bytes=COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
    )

    assert prompt.endswith(baseline)
    assert latest_hint in prompt
    assert "keep the bounded scope" not in prompt
    assert len(prompt.encode("utf-8")) <= COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES


def _validated_project_with_unrelated_candidates() -> tuple[ProjectDetail, Step]:
    project, _step_value = _validated_review_project("confirmed_conflict")
    data = project.model_dump(mode="json", by_alias=True)
    relations = data["evidence"]["relations"]
    relations[0]["audit"]["event_seq"] = 20
    relations[1]["candidate_event_seq"] = 20
    relations[1]["audit"]["event_seq"] = 21
    relations[2]["audit"]["event_seq"] = 22
    assessment_template = next(
        row for row in data["evidence"]["fact_assessments"]
        if row["fact_id"] == "origin"
    )
    unrelated = []
    for index in range(9):
        first, second = f"u{index:02d}-a", f"u{index:02d}-b"
        for fact_id in (first, second):
            data["facts"].append({
                "id": fact_id,
                "description": "unrelated relation endpoint",
                "producer_step_id": None,
                "producer_execution_id": None,
                "kind": "observation",
                "created_at": "2026-02-03T04:30:00Z",
                "source_fact_ids": [],
                "artifact_ids": [],
            })
            assessment = dict(assessment_template)
            assessment.update({
                "fact_id": fact_id,
                "status": "needs_review",
                "reason_codes": ["conflict_candidate", "condition_never_bound"],
                "review": {
                    "reason_code": "conflict_candidate",
                    "root_fact_id": fact_id,
                    "path_fact_ids": [fact_id],
                },
            })
            data["evidence"]["fact_assessments"].append(assessment)
        unrelated.append({
            "command": "conflict_candidate",
            "fact_ids": [first, second],
            "evidence_ref": {"kind": "artifact", "artifact_id": f"unrelated-{index}"},
            "reason": "unrelated",
            "audit": {
                "event_seq": 6 + index,
                "event_type": "evidence.relation.conflict_candidate",
                "actor_id": "user:operator",
                "actor_kind": "operator",
                "authority": "operator_report",
                "created_at": "2026-02-03T04:30:00Z",
            },
        })
    data["evidence"]["relations"] = [*unrelated, *relations]
    validated = ProjectDetail.model_validate(data, strict=True)
    reviewed = next(row for row in validated.steps if row.id == "s_reviewed")
    return validated, reviewed


def test_unrelated_relation_roots_cannot_crowd_current_review() -> None:
    project, step = _validated_project_with_unrelated_candidates()
    payload = _payload(_compose(project, step))

    [review] = payload["evidence"]["current_step_reviews"]
    assert review["cause"]["reason_code"] == "confirmed_conflict"
    events = {row["audit"]["event_seq"] for row in payload["evidence"]["relations"]}
    assert {20, 21} <= events
    assert not events.intersection(range(6, 15))


def test_constrained_budget_protects_review_and_failure_before_ordinary_direct_facts() -> None:
    project, step = _validated_review_project("confirmed_conflict")
    data = project.model_dump(mode="json", by_alias=True)
    assessment_template = next(
        row for row in data["evidence"]["fact_assessments"]
        if row["fact_id"] == "origin"
    )

    def add_fact(fact_id: str, description: str, kind: str = "observation") -> None:
        data["facts"].append({
            "id": fact_id,
            "description": description,
            "producer_step_id": None,
            "producer_execution_id": None,
            "kind": kind,
            "created_at": "2026-02-03T04:30:00Z",
            "source_fact_ids": [],
            "artifact_ids": [],
        })
        data["evidence"]["fact_assessments"].append({
            **assessment_template, "fact_id": fact_id,
        })

    for fact_id in ("support-candidate", "support-confirmation"):
        add_fact(fact_id, "distinct relation support")
    data["evidence"]["relations"][0]["evidence_ref"] = {
        "kind": "fact", "fact_id": "support-candidate",
    }
    data["evidence"]["relations"][1]["evidence_ref"] = {
        "kind": "fact", "fact_id": "support-confirmation",
    }
    ordinary_ids = [f"ordinary-{index:02d}" for index in range(28)]
    for index, fact_id in enumerate(ordinary_ids):
        add_fact(fact_id, "L" * 1000 if index < 4 else "ordinary")
    add_fact("direct-negative", "direct negative", "negative_result")
    reviewed = next(row for row in data["steps"] if row["id"] == step.id)
    reviewed["from"] = [
        *ordinary_ids[:4], "f_current", *ordinary_ids[4:], "direct-negative",
    ]
    data["evidence"]["fact_assessments"].sort(key=lambda row: row["fact_id"])
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))

    payload = _payload(_compose(
        project, step, max_prompt_utf8_bytes=baseline_bytes + 7250,
    ))
    commands = {row["command"] for row in payload["evidence"]["relations"]}
    fact_ids = {row["id"] for row in payload["facts"]}

    assert {"conflict_candidate", "confirm_conflict"} <= commands
    assert {"support-candidate", "support-confirmation"} <= fact_ids
    assert payload["evidence"]["current_step_reviews"]
    assert payload["relevant_failures"][0]["fact_id"] == "direct-negative"
    assert "direct-negative" in fact_ids
    assert not fact_ids.intersection(ordinary_ids[:4])
    assert payload["omissions"]["facts"] >= 28


def test_tight_budget_keeps_compact_rank_zero_failure_before_shorter_rank_one() -> None:
    step = _step(from_=["f-top"], goal_id=None, description="s")
    project = _project(
        step=step,
        facts=[
            Fact(
                id="f-top",
                description="T" * 1024,
                kind="negative_result",
                source_fact_ids=["f-source"],
            ),
            Fact(id="f-source", description="short", kind="execution_error"),
        ],
    )
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))

    low, high = 1, 8000
    while low < high:
        available = (low + high) // 2
        prompt = _compose(
            project, step, max_prompt_utf8_bytes=baseline_bytes + available,
        )
        admitted = False
        if prompt.startswith("# Execute working context"):
            failures = _payload(prompt)["relevant_failures"]
            admitted = bool(failures) and failures[0]["fact_id"] == "f-top"
        if admitted:
            high = available
        else:
            low = available + 1

    payload = _payload(_compose(
        project, step, max_prompt_utf8_bytes=baseline_bytes + low,
    ))

    assert payload["relevant_failures"] == [{
        "fact_id": "f-top",
        "kind": "negative_result",
        "relevance_rank": 0,
    }]
    assert "f-top" not in {row["id"] for row in payload["facts"]}
    assert payload["omissions"]["failures"] == 1


def _compact_superseded_review_project() -> tuple[ProjectDetail, Step]:
    step = _step(from_=["a"], goal_id=None, description="s")
    project = _project(
        step=step,
        facts=[Fact(id="a", description="a"), Fact(id="b", description="b")],
    )
    data = project.model_dump(mode="json", by_alias=True)
    data["project"]["title"] = "p"
    data["goals"] = []
    data["hints"] = []
    data["evidence"] = {
        "policy": "rabbit:evidence-current-use:v2",
        "condition_heads": [],
        "fact_assessments": [
            {
                "fact_id": "a",
                "status": "superseded",
                "reason_codes": ["superseded", "condition_never_bound"],
                "bound_ref": None,
                "current_ref": None,
                "assertion_event": None,
                "review": {
                    "reason_code": "superseded",
                    "root_fact_id": "a",
                    "path_fact_ids": ["a"],
                },
            },
            {
                "fact_id": "b",
                "status": "condition_unrecorded",
                "reason_codes": ["condition_never_bound"],
                "bound_ref": None,
                "current_ref": None,
                "assertion_event": None,
                "review": None,
            },
        ],
        "step_reviews": [{
            "step_id": step.id,
            "from_fact_id": "a",
            "reason_code": "from_fact_needs_review",
            "cause": {
                "reason_code": "superseded",
                "root_fact_id": "a",
                "path_fact_ids": ["a"],
            },
        }],
        "relations": [{
            "command": "supersedes",
            "replaced_fact_id": "a",
            "replacement_fact_id": "b",
            "evidence_ref": {"kind": "artifact", "artifact_id": "x"},
            "reason": "r",
            "audit": {
                "event_seq": 1,
                "event_type": "evidence.relation.supersedes",
                "actor_id": "user:u",
                "actor_kind": "operator",
                "authority": "operator_correction",
                "created_at": "2026-01-01T00:00:00Z",
            },
        }],
        "condition_history": [],
    }
    validated = ProjectDetail.model_validate(data, strict=True)
    return validated, validated.steps[0]


def test_review_transaction_can_use_bytes_inside_old_fixed_reserve() -> None:
    project, step = _compact_superseded_review_project()
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))

    def threshold(*, require_review: bool) -> int:
        low, high = 1, 6000
        while low < high:
            available = (low + high) // 2
            prompt = _compose(
                project, step, max_prompt_utf8_bytes=baseline_bytes + available,
            )
            admitted = prompt.startswith("# Execute working context")
            if admitted and require_review:
                admitted = bool(_payload(prompt)["evidence"]["current_step_reviews"])
            if admitted:
                high = available
            else:
                low = available + 1
        return low

    core_threshold = threshold(require_review=False)
    review_threshold = threshold(require_review=True)
    payload = _payload(_compose(
        project, step,
        max_prompt_utf8_bytes=baseline_bytes + review_threshold,
    ))

    assert review_threshold < core_threshold + 2048
    assert payload["evidence"]["current_step_reviews"]
    assert {row["command"] for row in payload["evidence"]["relations"]} == {
        "supersedes"
    }
    assert {row["id"] for row in payload["facts"]} >= {"a", "b"}


def test_inherited_supersession_assessment_requires_root_relation_coverage() -> None:
    project, step = _validated_review_project("superseded")
    data = project.model_dump(mode="json", by_alias=True)
    data["evidence"]["step_reviews"] = []
    assessment_template = next(
        row for row in data["evidence"]["fact_assessments"]
        if row["fact_id"] == "origin"
    )
    for index in (1, 2):
        fact_id = f"f_new{index}"
        data["facts"].append({
            "id": fact_id,
            "description": "new local relation endpoint",
            "producer_step_id": None,
            "producer_execution_id": None,
            "kind": "observation",
            "created_at": "2026-02-03T04:30:00Z",
            "source_fact_ids": [],
            "artifact_ids": [],
        })
        data["evidence"]["fact_assessments"].append({
            **assessment_template,
            "fact_id": fact_id,
            "status": "needs_review",
            "reason_codes": ["conflict_candidate", "condition_never_bound"],
            "review": {
                "reason_code": "conflict_candidate",
                "root_fact_id": fact_id,
                "path_fact_ids": [fact_id],
            },
        })
    relations = data["evidence"]["relations"]
    relations[0]["audit"]["event_seq"] = 8
    relations[1]["audit"]["event_seq"] = 9
    relations[1]["candidate_event_seq"] = 8
    relations[2]["audit"]["event_seq"] = 6
    relations.append({
        "command": "conflict_candidate",
        "fact_ids": ["f_new1", "f_new2"],
        "evidence_ref": {"kind": "artifact", "artifact_id": "new-artifact"},
        "reason": "new local relation",
        "audit": {
            "event_seq": 10,
            "event_type": "evidence.relation.conflict_candidate",
            "actor_id": "user:operator",
            "actor_kind": "operator",
            "authority": "operator_report",
            "created_at": "2026-02-03T04:30:00Z",
        },
    })
    relations.sort(key=lambda row: row["audit"]["event_seq"])
    data["evidence"]["fact_assessments"].sort(key=lambda row: row["fact_id"])
    reviewed = next(row for row in data["steps"] if row["id"] == step.id)
    reviewed["from"] = ["f_infer", "f_error", "f_current", "f_new1"]
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")

    payload = _payload(_compose(project, step))
    relation_commands = [row["command"] for row in payload["evidence"]["relations"]]
    assessed_ids = {row["fact_id"] for row in payload["evidence"]["assessments"]}

    assert "supersedes" not in relation_commands
    assert "f_infer" not in assessed_ids
    assert "f_error" not in assessed_ids
    assert payload["omissions"]["relations"] == 1


def test_goal_lineage_is_contiguous_and_omitted_ids_are_explicit() -> None:
    oversized_parent = "가" * 100
    goals = [
        Goal(
            id=oversized_parent,
            description="P" * 5000,
            created_at="2026-01-01T00:00:00Z",
        ),
        Goal(
            id="g-child",
            description="child",
            parent_goal_id=oversized_parent,
            created_at="2026-01-01T00:00:01Z",
        ),
    ]
    step = _step(from_=[], goal_id="g-child")
    project = _project(step=step, facts=[]).model_copy(update={"goals": goals})
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))
    prompt = _compose(project, step, max_prompt_utf8_bytes=baseline_bytes + 3400)
    payload = _payload(prompt)

    goal_ids = [row["id"] for row in payload["goals"]]
    assert goal_ids in ([], ["g-child"])
    if payload["goals"]:
        child = payload["goals"][0]
        assert child["parent_goal_id"] is None
        assert child["parent_goal_id_omitted"] is True
        assert child["id_omitted"] is False
    assert payload["omissions"]["goals"] == 2 - len(payload["goals"])


def test_final_counter_growth_keeps_step_core_without_raw_rows() -> None:
    goals = [
        Goal(
            id=f"goal-{index:02d}",
            description="G" * 1000,
            parent_goal_id=f"goal-{index - 1:02d}" if index else None,
            created_at=f"2026-01-01T00:00:{index:02d}Z",
        )
        for index in range(12)
    ]
    step = _step(from_=[], goal_id="goal-11", description="S" * 2048)
    project = _project(step=step, facts=[]).model_copy(update={"goals": goals})
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))

    low, high = 1, 6000
    while low < high:
        available = (low + high) // 2
        prompt = _compose(
            project, step, max_prompt_utf8_bytes=baseline_bytes + available,
        )
        if prompt.startswith("# Execute working context"):
            high = available
        else:
            low = available + 1
    prompt = _compose(project, step, max_prompt_utf8_bytes=baseline_bytes + low)
    payload = _payload(prompt)

    assert len(prompt.encode("utf-8")) <= baseline_bytes + low
    assert payload["current_step"]["id"] == step.id
    assert payload["raw_reread"]["fact_ids"] == []
    assert payload["raw_reread"]["artifacts"] == []
    assert payload["omissions"]["goals"] == 12
    assert payload["current_step"]["description_omitted"] is True


def test_short_excerpt_boundary_accounts_for_large_final_omission_counts() -> None:
    facts = []
    for index in range(101):
        fact_id = "direct" if index == 0 else f"f-{index:03d}"
        source_ids = [] if index == 100 else [f"f-{index + 1:03d}"]
        facts.append(Fact(
            id=fact_id,
            description="x",
            kind="observation" if index == 0 else "negative_result",
            source_fact_ids=source_ids,
        ))
    step = _step(from_=["direct"], goal_id=None, description="s")
    project = _project(step=step, facts=facts).model_copy(update={
        "goals": [],
        "hints": [],
        "project": _project(step=step, facts=facts).project.model_copy(
            update={"title": "p"},
        ),
    })
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))

    low, high = 1, 5000
    while low < high:
        available = (low + high) // 2
        prompt = _compose(
            project, step, max_prompt_utf8_bytes=baseline_bytes + available,
        )
        if prompt.startswith("# Execute working context"):
            high = available
        else:
            low = available + 1
    prompt = _compose(
        project, step, max_prompt_utf8_bytes=baseline_bytes + low,
    )
    payload = _payload(prompt)

    assert not _compose(
        project, step, max_prompt_utf8_bytes=baseline_bytes + low - 1,
    ).startswith("# Execute working context")
    assert len(prompt.encode("utf-8")) <= baseline_bytes + low
    assert payload["current_step"]["id"] == step.id
    assert payload["current_step"]["description_omitted"] is True
    assert payload["omissions"]["facts"] == 101
    assert payload["omissions"]["failures"] == 100
    assert payload["raw_reread"]["fact_ids"] == []
    assert payload["raw_reread"]["artifacts"] == []


def test_shared_condition_head_is_not_omitted_when_later_assessment_emits_it() -> None:
    scope_id = "ecs_" + "a" * 32
    step = _step(
        from_=["a-large", "z-small"], goal_id=None, description="s",
    )
    project = _project(
        step=step,
        facts=[
            Fact(id="a-large", description="a"),
            Fact(id="z-small", description="z"),
        ],
    )
    data = project.model_dump(mode="json", by_alias=True)
    data["evidence"] = {
        "policy": "rabbit:evidence-current-use:v1",
        "condition_heads": [{
            "condition_ref": {"scope_id": scope_id, "generation": 2},
            "scope_label": "shared",
            "version_event": {
                "event_seq": 3,
                "event_type": "evidence.condition.advanced",
                "actor_id": "user:operator",
                "actor_kind": "operator",
                "created_at": "2026-01-01T00:00:03Z",
            },
        }],
        "fact_assessments": [
            {
                "fact_id": "a-large",
                "status": "needs_review",
                "reason_codes": ["bound_generation_stale"],
                "bound_ref": {"scope_id": scope_id, "generation": 1},
                "current_ref": {"scope_id": scope_id, "generation": 2},
                "assertion_event": {
                    "event_seq": 1,
                    "event_type": "evidence.condition.bound",
                    "actor_id": "x" * 256,
                    "actor_kind": "operator",
                    "created_at": "2026-01-01T00:00:01Z",
                },
                "review": None,
            },
            {
                "fact_id": "z-small",
                "status": "needs_review",
                "reason_codes": ["bound_generation_stale"],
                "bound_ref": {"scope_id": scope_id, "generation": 1},
                "current_ref": {"scope_id": scope_id, "generation": 2},
                "assertion_event": {
                    "event_seq": 2,
                    "event_type": "evidence.condition.bound",
                    "actor_id": "u",
                    "actor_kind": "operator",
                    "created_at": "2026-01-01T00:00:02Z",
                },
                "review": None,
            },
        ],
        "step_reviews": [],
    }
    project = ProjectDetail.model_validate(data, strict=True)
    baseline_bytes = len((operator_context(project) + "TASK\nFULL-GRAPH").encode("utf-8"))
    matching = None
    for available in range(4500, 5201):
        prompt = _compose(
            project, step, max_prompt_utf8_bytes=baseline_bytes + available,
        )
        if not prompt.startswith("# Execute working context"):
            continue
        payload = _payload(prompt)
        assessment_ids = [
            row["fact_id"] for row in payload["evidence"]["assessments"]
        ]
        if assessment_ids == ["z-small"] and payload["evidence"]["condition_heads"]:
            matching = payload
            break

    assert matching is not None
    assert matching["omissions"]["assessments"] == 1
    assert matching["omissions"]["condition_heads"] == 0
    assert matching["evidence"]["condition_heads"][0]["condition_ref"]["scope_id"] == scope_id


def test_thirty_direct_facts_cannot_crowd_top_failure_signal() -> None:
    direct_ids = [f"f-{index:02d}" for index in range(30)]
    facts = [Fact(id=fact_id, description="ordinary") for fact_id in direct_ids]
    facts[-1] = facts[-1].model_copy(update={
        "description": "top direct negative",
        "kind": "negative_result",
    })
    step = _step(from_=direct_ids)
    payload = _payload(_compose(_project(step=step, facts=facts), step))

    assert payload["relevant_failures"][0] == {
        "fact_id": direct_ids[-1],
        "kind": "negative_result",
        "relevance_rank": 0,
    }
    assert direct_ids[-1] in {row["id"] for row in payload["facts"]}


def test_long_goal_chain_cannot_crowd_current_review_or_failure() -> None:
    project, step = _validated_review_project("confirmed_conflict")
    data = project.model_dump(mode="json", by_alias=True)
    data["goals"] = [
        {
            "id": f"goal-{index:02d}",
            "description": f"goal {index}",
            "parent_goal_id": f"goal-{index - 1:02d}" if index else None,
            "status": "active",
            "priority": 0,
            "created_at": f"2026-02-03T04:30:{index:02d}Z",
            "completed_at": None,
            "completion_description": None,
            "completed_by": None,
            "from": [],
        }
        for index in range(32)
    ]
    next(row for row in data["steps"] if row["id"] == step.id)["goal_id"] = "goal-31"
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")
    payload = _payload(_compose(project, step))

    assert payload["goals"][0]["id"] == "goal-31"
    assert len(payload["goals"]) <= 4
    assert payload["evidence"]["current_step_reviews"]
    assert payload["relevant_failures"][0]["fact_id"] == "f_current"


def test_distinct_candidate_and_confirmation_fact_supports_are_atomic() -> None:
    project, step = _validated_review_project("confirmed_conflict")
    data = project.model_dump(mode="json", by_alias=True)
    template = next(
        row for row in data["evidence"]["fact_assessments"]
        if row["fact_id"] == "origin"
    )
    for fact_id in ("support-candidate", "support-confirmation"):
        data["facts"].append({
            "id": fact_id,
            "description": "distinct relation support",
            "producer_step_id": None,
            "producer_execution_id": None,
            "kind": "observation",
            "created_at": "2026-02-03T04:30:00Z",
            "source_fact_ids": [],
            "artifact_ids": [],
        })
        assessment = dict(template)
        assessment["fact_id"] = fact_id
        data["evidence"]["fact_assessments"].append(assessment)
    data["evidence"]["relations"][0]["evidence_ref"] = {
        "kind": "fact", "fact_id": "support-candidate",
    }
    data["evidence"]["relations"][1]["evidence_ref"] = {
        "kind": "fact", "fact_id": "support-confirmation",
    }
    project = ProjectDetail.model_validate(data, strict=True)
    step = next(row for row in project.steps if row.id == "s_reviewed")
    payload = _payload(_compose(project, step))

    rendered = {row["id"] for row in payload["facts"]}
    raw = set(payload["raw_reread"]["fact_ids"])
    assert {"support-candidate", "support-confirmation"} <= rendered
    assert {"support-candidate", "support-confirmation"} <= raw
    assert payload["evidence"]["current_step_reviews"]


def test_over_limit_compatibility_baseline_is_preserved_byte_for_byte() -> None:
    step = _step()
    project = _project(step=step)
    task_prompt = "TASK-MARKER\n" + "z" * COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
    baseline = operator_context(project) + task_prompt

    prompt = compose_execute_prompt(
        project=project,
        current_step=step,
        task_prompt=task_prompt,
        full_graph=FullGraphReread(
            kind="staged",
            reference="read graph",
            graph_yaml=serialize_graph(project).strip(),
        ),
        max_prompt_utf8_bytes=COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES,
    )

    assert len(baseline.encode("utf-8")) > COMPATIBILITY_PROMPT_ARG_MAX_UTF8_BYTES
    assert prompt == baseline


def test_sdk_near_limit_reduces_only_optional_context() -> None:
    step = _step()
    project = _project(step=step)
    baseline = compose_execute_prompt(
        project=project,
        current_step=step,
        task_prompt="T" * 2000,
        full_graph=FullGraphReread(
            kind="inline",
            reference="# Full immutable graph snapshot",
            graph_yaml=serialize_graph(project).strip(),
            managed_artifact_tool_available=True,
        ),
        max_prompt_utf8_bytes=1,
    )
    exact_limit = len(baseline.encode("utf-8"))
    result = compose_execute_prompt(
        project=project,
        current_step=step,
        task_prompt="T" * 2000,
        full_graph=FullGraphReread(
            kind="inline",
            reference="# Full immutable graph snapshot",
            graph_yaml=serialize_graph(project).strip(),
            managed_artifact_tool_available=True,
        ),
        max_prompt_utf8_bytes=exact_limit,
    )

    assert result == baseline
    assert result.endswith("T" * 2000)
    assert result.count("T" * 2000) == 1
