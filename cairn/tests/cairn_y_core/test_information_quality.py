from __future__ import annotations

from concurrent.futures import Future
import logging
from pathlib import Path
import re
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.prompting import (
    EXECUTE_CONTEXT_BYTE_LIMIT,
    build_decision_context,
    build_execute_context,
    fact_relevance_score,
    format_fact_ids,
    format_open_steps,
    load_prompt,
    render_prompt,
    serialize_graph,
)
from cairn.dispatcher.protocol.client import ApiResult, ExecuteIdentity
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks import execute as execute_task
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import Fact, Goal, Hint, ProjectDetail, ProjectMeta, Step
from cairn.server.services import utcnow
from conftest import configure_authenticated_test_client


COST_LINE = re.compile(r"cost component=([a-z_]+) size=(\d+) duration_ms=(\d+)")


@pytest.fixture
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "information-quality.db")
    with TestClient(app, headers=configure_authenticated_test_client(monkeypatch)) as value:
        yield value


def _create_project(client: TestClient) -> str:
    response = client.post(
        "/projects",
        json={"title": "quality", "origin": "synthetic origin", "goal": "verify information quality"},
    )
    assert response.status_code == 201
    return response.json()["project"]["id"]


def _project(facts: list[Fact], project_id: str = "project-quality") -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id=project_id,
            title="Information quality",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=facts,
        steps=[],
        goals=[
            Goal(
                id="g001",
                description="Preserve evidence",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def _fact(fact_id: str, description: str, **values) -> Fact:
    return Fact(id=fact_id, description=description, created_at="2026-01-01T00:00:00Z", **values)


def _decide_prompt(project: ProjectDetail, graph: str) -> str:
    return render_prompt(
        load_prompt("default", "decide.md"),
        {
            "decision_context_ref": graph,
            "graph_yaml": graph,
            "fact_count": str(len(project.facts)),
            "fact_ids": format_fact_ids([fact.id for fact in project.facts]),
            "active_goal_ids": format_fact_ids(
                [goal.id for goal in project.goals if goal.status == "active"]
            ),
            "open_steps": format_open_steps([]),
            "max_steps": "3",
        },
    )


def test_render_prompt_does_not_substitute_tokens_inside_injected_data():
    rendered = render_prompt(
        "Context: {decision_context_ref}\nLimit: {max_steps}",
        {
            "decision_context_ref": "Operator hint: preserve {max_steps} literally",
            "max_steps": "3",
        },
    )

    assert "Operator hint: preserve {max_steps} literally" in rendered
    assert "Limit: 3" in rendered


def _cost_entries(records: list[logging.LogRecord]) -> list[tuple[str, int, int]]:
    entries = []
    for record in records:
        message = record.getMessage()
        if not message.startswith("cost "):
            continue
        match = COST_LINE.fullmatch(message)
        assert match is not None, f"unparseable cost log: {message}"
        entries.append((match.group(1), int(match.group(2)), int(match.group(3))))
    return entries


def test_conditional_observation_preserves_condition_in_graph_and_decide_prompt():
    description = "Endpoint returned 403 when accessed without authentication"
    project = _project(
        [
            _fact("origin", "https://synthetic.invalid"),
            _fact(
                "f001",
                description,
                test_question="Does the endpoint require authentication?",
                test_method="Access the endpoint without credentials",
                test_condition_fact_ids=["origin"],
            ),
        ]
    )

    graph = serialize_graph(project)
    prompt = _decide_prompt(project, graph)

    assert description in graph
    assert "without authentication" in graph
    assert description in prompt
    assert "without authentication" in prompt


def test_conflicting_observations_remain_separate_in_graph_and_decide_context():
    project = _project(
        [
            _fact("origin", "synthetic service"),
            _fact("f001", "Service A is fast"),
            _fact("f002", "Service A is slow"),
        ]
    )

    graph = serialize_graph(project)
    prompt = _decide_prompt(project, graph)

    assert [fact.description for fact in project.facts[1:]] == [
        "Service A is fast",
        "Service A is slow",
    ]
    assert graph.count("Service A is fast") == 1
    assert graph.count("Service A is slow") == 1
    assert "Service A is fast" in prompt
    assert "Service A is slow" in prompt


def test_fact_relevance_uses_only_structural_signals():
    for description in (
        "Reusable username was acquired",
        "Bearer JWT was acquired",
        "The SSRF bypass succeeded",
        "Ordinary supported observation",
    ):
        assert fact_relevance_score(
            _fact("supported", description, test_result="supported"),
            [],
            [],
        ) == 50

    assert fact_relevance_score(
        _fact("error", "Runner failed", kind="execution_error", test_result="execution_error"),
        [],
        [],
    ) == -30
    referenced = _fact("referenced", "Referenced by an open step")
    open_step = SimpleNamespace(from_=[referenced.id])
    assert fact_relevance_score(referenced, [open_step], []) == 100

    goal_source = _fact("goal-source", "Goal provenance")
    goal = SimpleNamespace(from_=[goal_source.id])
    assert fact_relevance_score(goal_source, [], [goal]) == 2


def test_decision_context_includes_execute_worker_capacity():
    context = build_decision_context(
        _project([_fact("origin", "synthetic origin")]),
        worker_capacity=(2, 4),
        proposal_headroom=3,
    )

    assert "# Worker capacity: 2 of 4 execute slots free now" in context
    assert "proposal headroom: 3" in context


def test_execute_prompts_have_no_removed_conclude_phase_or_duplicate_step_sections():
    for group in ("default", "elite", "v2"):
        template = load_prompt(group, "execute.md")
        rendered = render_prompt(template, {"graph_yaml": "# Current Step: s001\nDescription: work"})

        assert "conclude-phase" not in rendered
        assert rendered.count("# Current Step: s001") == 1
        assert "## Current Step Description" not in rendered


def test_bounded_decision_context_prioritizes_supported_fact():
    supported_description = "Supported observation " + "s" * 300
    facts = [
        _fact("supported", supported_description, test_result="supported"),
        *[
            _fact(
                f"ordinary-{index}",
                f"Ordinary observation {index} " + "o" * 300,
            )
            for index in range(12)
        ],
    ]
    project = _project(facts)
    full_context = build_decision_context(project)

    bounded_context = build_decision_context(
        project,
        byte_limit=len(full_context.encode("utf-8")) // 2,
    )

    assert supported_description in bounded_context
    assert "Ordinary observation 0" not in bounded_context
    assert "additional facts omitted" in bounded_context


def test_default_prompts_put_static_prefix_before_dynamic_context():
    execute_template = load_prompt("default", "execute.md")
    assert (
        execute_template.index("# Execute")
        < execute_template.index("## Operating Guidelines")
        < execute_template.index("## Output Format")
        < execute_template.index("# Context")
        < execute_template.index("{graph_yaml}")
    )

    decide_template = load_prompt("default", "decide.md")
    assert (
        decide_template.index("# Decide")
        < decide_template.index("## Strategy")
        < decide_template.index("## Output Format")
        < decide_template.index("## Graph Context")
        < decide_template.index("{decision_context_ref}")
    )


def test_partial_verification_stays_inconclusive_attempt_in_api(client: TestClient):
    project_id = _create_project(client)
    with db.get_conn() as conn:
        conn.execute(
            "INSERT INTO facts(id,project_id,description,kind,test_result,created_at) "
            "VALUES(?,?,?,?,?,?)",
            ("f001", project_id, "Only part of the hypothesis was verified", "observation", "inconclusive", utcnow()),
        )

    response = client.get(f"/projects/{project_id}")
    assert response.status_code == 200
    payload = response.json()
    assert not [item for item in payload["facts"] if item["id"] == "f001"]
    fact = next(item for item in payload["attempts"] if item["id"] == "f001")
    assert fact["test_result"] == "inconclusive"
    assert fact["test_result"] not in {"supported", "not_observed"}


def test_execution_error_is_not_a_negative_result():
    execution_error = _fact(
        "f001",
        "The test failed to run because the synthetic runner exited before collecting output",
        kind="execution_error",
        test_result="execution_error",
    )
    negative_result = _fact(
        "f002",
        "The test ran and found nothing matching the synthetic check",
        kind="negative_result",
        test_result="not_observed",
    )

    assert execution_error.kind == "execution_error"
    assert execution_error.kind != "negative_result"
    assert "failed to run" in execution_error.description
    assert "ran and found nothing" in negative_result.description
    assert execution_error.description != negative_result.description


class _RecordingExecutor:
    def submit(self, *args, **kwargs):
        future: Future[str] = Future()
        return future


class _DecideClient:
    def __init__(self, project: ProjectDetail):
        self.project = project

    def list_projects(self):
        return [SimpleNamespace(id=self.project.project.id, status="active")]

    def get_project(self, project_id: str):
        assert project_id == self.project.project.id
        return self.project

    def list_capabilities(self, project_id: str):
        assert project_id == self.project.project.id
        return []

    def claim_decide(self, project_id: str, worker: str, trigger: str):
        return ApiResult(
            200,
            headers={
                "X-Rabbit-Execution-Id": "decision-1",
                "X-Rabbit-Project-Epoch": "1",
                "X-Rabbit-Generation": "1",
                "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
                "X-Rabbit-Knowledge-Revision": "1",
                "X-Rabbit-Planning-Revision": "1",
                "X-Rabbit-Event-Seq": "1",
                "X-Rabbit-Snapshot-SHA256": "synthetic",
            },
        )

    def get_decision_snapshot(self, project_id: str, identity):
        return {"project_id": project_id, "execution_id": identity.execution_id}


def _dispatch_for_graph_log(project: ProjectDetail) -> None:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = SimpleNamespace(
        runtime=SimpleNamespace(
            max_workers=1,
            max_running_projects=1,
            max_project_workers=1,
        ),
        workers=[
            WorkerConfig(
                name="mock-decider",
                type="mock",
                task_types=["decide"],
                max_running=1,
                priority=0,
            )
        ],
    )
    loop.client = _DecideClient(project)
    loop.manager = object()
    loop.executor = _RecordingExecutor()
    loop.futures = {}
    loop._dispatch()


def test_execute_context_includes_operator_hints():
    step = Step(
        id="s001",
        from_=[],
        description="Honor the operator constraint",
        creator="planner",
        created_at="2026-01-01T00:00:00Z",
    )
    project = _project([_fact("origin", "https://synthetic.invalid")]).model_copy(update={
        "steps": [step],
        "hints": [
            Hint(
                id="h001",
                content="Do not touch the excluded host",
                creator="operator",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
    })

    context = build_execute_context(project, step)

    assert "# Project hints" in context
    assert "Do not touch the excluded host" in context


def test_decision_context_exposes_open_step_failure_history():
    failed_step = Step(
        id="s001",
        from_=[],
        description="Retry with a different transport",
        creator="planner",
        created_at="2026-01-01T00:00:00Z",
        failure_count=2,
        failure_reason="no_progress_kill",
    )
    project = _project([_fact("origin", "https://synthetic.invalid")]).model_copy(
        update={"steps": [failed_step]}
    )

    context = build_decision_context(project)

    assert "failure_count: 2" in context
    assert "failure_reason: no_progress_kill" in context


def test_execute_context_is_bounded_and_keeps_step_relevant_facts():
    def timed_fact(fact_id: str, description: str, second: int, **values) -> Fact:
        return Fact(
            id=fact_id,
            description=description,
            created_at=f"2026-01-01T00:00:{second:02d}Z",
            **values,
        )

    facts = [
        timed_fact("origin", "synthetic origin", 0),
        timed_fact(
            "f001",
            "DIRECT prerequisite " + "d" * 1000,
            1,
            test_key="authentication-check",
        ),
        timed_fact(
            "f002",
            "SHARED check context " + "s" * 1000,
            2,
            test_key="authentication-check",
        ),
        timed_fact("f003", "UNRELATED old context " + "u" * 1000, 3),
    ]
    facts.extend(
        timed_fact(
            f"f{index:03d}",
            f"Synthetic observation {index} " + "x" * 1000,
            index,
        )
        for index in range(4, 50)
    )
    step = Step(
        id="s001",
        from_=["f001"],
        description="Use the authentication observation",
        goal_id="g001",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = _project(facts).model_copy(update={"steps": [step]})

    context = build_execute_context(project, step)

    assert len(context.encode("utf-8")) <= EXECUTE_CONTEXT_BYTE_LIMIT
    assert "# Goal: Preserve evidence" in context
    assert "# Current Step: s001" in context
    assert "DIRECT prerequisite" in context
    assert "SHARED check context" in context
    assert "Synthetic observation 49" in context
    assert "UNRELATED old context" not in context


def test_execute_context_includes_condition_fact_ancestors_up_to_two_hops():
    facts = [
        _fact("origin", "synthetic origin"),
        _fact("f001", "Grandparent exploit prerequisite"),
        _fact(
            "f002",
            "Immediate exploit prerequisite",
            test_condition_fact_ids=["f001"],
        ),
        _fact(
            "f003",
            "Direct step evidence",
            test_condition_fact_ids=["f002"],
        ),
    ]
    step = Step(
        id="s001",
        from_=["f003"],
        description="Continue from the conditional evidence",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = _project(facts).model_copy(update={"steps": [step]})

    context = build_execute_context(project, step)

    assert "Direct step evidence" in context
    assert "Immediate exploit prerequisite" in context
    assert "Grandparent exploit prerequisite" in context


def test_execute_context_uses_longer_description_limit_for_evidence_bearing_facts():
    from cairn.dispatcher.prompting import MAX_EVIDENCE_DESCRIPTION, MAX_NORMAL_DESCRIPTION

    supported_description = "s" * (MAX_EVIDENCE_DESCRIPTION + 200)
    artifact_description = "artifact-backed " + "k" * (MAX_EVIDENCE_DESCRIPTION + 200)
    normal_description = "n" * (MAX_NORMAL_DESCRIPTION + 200)
    negative_description = "found " + "x" * (MAX_EVIDENCE_DESCRIPTION + 200)
    keyword_only_description = "credential " + "o" * (MAX_NORMAL_DESCRIPTION + 200)
    facts = [
        _fact("origin", "synthetic origin"),
        _fact("f001", supported_description, test_result="supported"),
        _fact("f002", artifact_description, artifact_ids=["art_00000000000000000000000000000001"]),
        _fact("f003", normal_description),
        _fact(
            "f004",
            negative_description,
            kind="negative_result",
            test_result="not_observed",
        ),
        _fact("f005", keyword_only_description),
    ]
    step = Step(
        id="s001",
        from_=["f001", "f002", "f003", "f004", "f005"],
        description="Use the retained evidence",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = _project(facts).model_copy(update={"steps": [step]})

    context = build_execute_context(project, step)
    rendered_descriptions = {
        line.split(" ", 2)[1]: line.split("] ", 1)[1]
        for line in context.splitlines()
        if line.startswith("- f") and "] " in line
    }

    marker = "... [truncated]"
    assert rendered_descriptions["f001"] == supported_description[:MAX_EVIDENCE_DESCRIPTION - len(marker)] + marker
    assert rendered_descriptions["f002"] == artifact_description[:MAX_EVIDENCE_DESCRIPTION - len(marker)] + marker
    assert rendered_descriptions["f003"] == normal_description[:MAX_NORMAL_DESCRIPTION - len(marker)] + marker
    assert "f004" not in rendered_descriptions
    assert negative_description not in context
    assert rendered_descriptions["f005"] == keyword_only_description[:MAX_NORMAL_DESCRIPTION - len(marker)] + marker


def test_execute_context_remains_bounded_with_many_evidence_bearing_facts():
    facts = [_fact("origin", "synthetic origin")]
    facts.extend(
        _fact(
            f"f{index:03d}",
            f"Evidence {index} " + "e" * 3000,
            test_key="large-check",
            test_result="supported",
        )
        for index in range(1, 101)
    )
    step = Step(
        id="s001",
        from_=["f001"],
        description="Use the bounded evidence",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = _project(facts).model_copy(update={"steps": [step]})

    context = build_execute_context(project, step)

    assert len(context.encode("utf-8")) <= EXECUTE_CONTEXT_BYTE_LIMIT
    assert "Evidence 1" in context
    assert len([line for line in context.splitlines() if line.startswith("- f")]) < 100


def test_graph_growth_cost_is_observable(caplog: pytest.LogCaptureFixture):
    ten_facts = [_fact("origin", "synthetic origin")] + [
        _fact(f"f{index:03d}", f"Synthetic observation {index}") for index in range(1, 10)
    ]
    twenty_facts = ten_facts + [
        _fact(f"f{index:03d}", f"Synthetic observation {index}") for index in range(10, 20)
    ]
    project_with_ten = _project(ten_facts, "project-ten")
    project_with_twenty = _project(twenty_facts, "project-twenty")
    ten_size = len(build_decision_context(project_with_ten, worker_capacity=(0, 0), proposal_headroom=5).encode("utf-8"))
    twenty_size = len(build_decision_context(project_with_twenty, worker_capacity=(0, 0), proposal_headroom=5).encode("utf-8"))

    caplog.set_level(logging.INFO, logger="cairn.dispatcher.scheduler.loop")
    _dispatch_for_graph_log(project_with_ten)
    _dispatch_for_graph_log(project_with_twenty)

    graph_entries = [entry for entry in _cost_entries(caplog.records) if entry[0] == "graph"]
    assert twenty_size > ten_size
    assert graph_entries == [("graph", ten_size, 0), ("graph", twenty_size, 0)]


def test_cancellation_is_displayed_as_cancelled_and_releases_step(client: TestClient):
    project_id = _create_project(client)
    created = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "Run a mock task", "creator": "planner"},
    )
    step_id = created.json()["id"]
    claim = client.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        json={"worker": "mock-worker"},
    )
    identity_headers = {
        key: value for key, value in claim.headers.items() if key.lower().startswith("x-rabbit-")
    }
    started = client.post(
        f"/projects/{project_id}/steps/{step_id}/heartbeat",
        headers=identity_headers,
        json={"worker": "mock-worker"},
    )
    assert started.status_code == 200

    cancelled = client.post(
        f"/projects/{project_id}/steps/{step_id}/release",
        headers=identity_headers,
        json={"worker": "mock-worker"},
    )

    assert cancelled.status_code == 200
    assert cancelled.json()["worker"] is None
    assert cancelled.json()["last_heartbeat_at"] is None
    traces = client.get(f"/projects/{project_id}/execution-traces").json()
    execution = next(item for item in traces if item["step_id"] == step_id)
    assert execution["status"] == "cancelled"
    assert execution["status"] not in {"succeeded", "failed"}


def test_summary_serialization_preserves_long_description_and_condition_fields():
    description = (
        "Synthetic preface "
        + "x" * 2048
        + " CONDITION: only when the request is sent without authentication using an anonymous session"
    )
    project = _project(
        [
            _fact("origin", "synthetic origin"),
            _fact(
                "f001",
                description,
                test_question="Does anonymous access return a forbidden response?",
                test_method="Send an unauthenticated request with no session cookie",
                test_condition_fact_ids=["origin"],
            ),
        ]
    )

    graph = serialize_graph(project)

    assert "CONDITION" in graph
    assert "without authentication" in graph
    assert "anonymous" in graph and "session" in graph
    assert "test_question: Does anonymous access return a forbidden response?" in graph
    assert "test_method: Send an unauthenticated request with no session cookie" in graph
    assert "test_condition_fact_ids:" in graph
    assert "- origin" in graph


class _CompletedProcess:
    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(returncode=0, stdout='{"accepted": false}', stderr="")


class _ExecuteManager:
    def __init__(self):
        self.process = _CompletedProcess()

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs):
        return self.process


class _ExecuteDriver:
    def __init__(self):
        self.prompt = ""

    def prepare_session(self):
        return None

    def build_execute(self, worker, prompt: str, session):
        self.prompt = prompt
        return SimpleNamespace(argv=["mock-worker"])

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


def test_execute_cost_logging_is_single_line_and_parseable(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
):
    driver = _ExecuteDriver()
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: driver)
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(execute=SimpleNamespace(timeout=1)),
    )
    identity = ExecuteIdentity("execution-1", 1, 1, "2099-01-01T00:00:00Z")
    caplog.set_level(logging.INFO, logger="cairn.dispatcher.tasks.execute")

    outcome = execute_task.run_execute_task(
        config,
        SimpleNamespace(),
        _ExecuteManager(),
        SimpleNamespace(project=SimpleNamespace(id="project-1")),
        "facts: []\n",
        SimpleNamespace(id="step-1", description="Synthetic execution"),
        SimpleNamespace(type="mock", env={}, name="mock-worker"),
        identity=identity,
    )

    entries = _cost_entries(caplog.records)
    assert outcome == "rejected"
    assert [component for component, _, _ in entries] == [
        "prompt",
        "model",
        "result_processing",
    ]
    assert entries[0][1] == len(driver.prompt.encode("utf-8"))
    assert all(size >= 0 and duration >= 0 for _, size, duration in entries)
