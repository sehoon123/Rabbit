from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tasks import decide as decide_task
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step


SENTINEL_STDERR_SECRET = "https://admin:hunter2@example.invalid/?token=sentinel-secret"


class _DecideProcess:
    def __init__(self, answer: str | None = None) -> None:
        self.answer = answer or (
            '{"accepted":true,"data":{"sub_goals":['
            '{"action":"create","description":"Verify prerequisite",'
            '"parent_goal_id":"g001","priority":2},'
            '{"action":"delete","id":"g002"}]}}'
        )

    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(returncode=0, stdout=self.answer, stderr="")


class _DecideManager:
    def __init__(self, answer: str | None = None) -> None:
        self.answer = answer

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs) -> _DecideProcess:
        return _DecideProcess(self.answer)


class _FailedDecideProcess:
    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        return ProcessResult(
            returncode=129,
            stdout="",
            stderr="subprocess failed: " + SENTINEL_STDERR_SECRET,
        )


class _FailedDecideManager(_DecideManager):
    def build_exec_process(self, *args, **kwargs) -> _FailedDecideProcess:
        return _FailedDecideProcess()


class _DecideDriver:
    def prepare_session(self):
        return None

    def build_decide(self, worker, prompt: str, session):
        return SimpleNamespace(argv=["mock-worker"])

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


def _project_detail() -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="project-1",
            title="Synthetic",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[Fact(id="origin", description="https://synthetic.invalid")],
        goals=[
            Goal(id="g001", description="Root", created_at="2026-01-01T00:00:00Z"),
            Goal(
                id="g002",
                description="Old sub-goal",
                parent_goal_id="g001",
                created_at="2026-01-01T00:00:00Z",
            ),
        ],
        steps=[
            Step(
                id="s001",
                from_=[],
                description="Existing work",
                creator="planner",
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


class _DecideMutationClient:
    def __init__(self, failed_operation: str | None = None) -> None:
        self.failed_operation = failed_operation
        self.created: list[tuple] = []
        self.deleted: list[tuple] = []
        self.released: list[tuple] = []

    def _result(self, operation: str):
        failed = operation == self.failed_operation
        return SimpleNamespace(ok=not failed, status_code=409 if failed else 201)

    def complete_goal(self, *args):
        return self._result("complete_goal")

    def create_step(self, *args, **kwargs):
        return self._result("create_step")

    def update_step(self, *args, **kwargs):
        return self._result("update_step")

    def create_goal(self, *args, **kwargs):
        self.created.append((args, kwargs))
        return self._result("create_goal")

    def delete_goal(self, *args):
        self.deleted.append(args)
        return self._result("delete_goal")

    def release_decide(self, *args):
        self.released.append(args)
        return SimpleNamespace(ok=True)


def _run_decide_answer(
    monkeypatch, answer: str, client: _DecideMutationClient, driver=None,
    commit_stats: dict | None = None,
) -> str:
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=1, max_steps=3)),
    )
    worker = SimpleNamespace(type="mock", env={}, name="planner-1")
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot"
    )
    monkeypatch.setattr(decide_task, "get_driver",
                        lambda *args: driver if driver is not None else _DecideDriver())
    return decide_task.run_decide_task(
        config,
        client,
        _DecideManager(answer),
        _project_detail(),
        "graph",
        worker,
        identity=identity,
        commit_stats=commit_stats,
    )


def test_decide_applies_create_and_delete_sub_goal_mutations(
    monkeypatch, caplog: pytest.LogCaptureFixture,
):
    client = _DecideMutationClient()

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = _run_decide_answer(monkeypatch, _DecideProcess().answer, client)

    assert outcome == "success"
    assert not [
        record for record in caplog.records
        if record.message.startswith("decide mutation failed")
    ]
    assert client.created == [
        (
            ("project-1", "Verify prerequisite", "planner-1"),
            {"parent_goal_id": "g001", "priority": 2},
        )
    ]
    assert client.deleted == [("project-1", "g002")]
    assert client.released == [("project-1", "planner-1")]


def test_decide_graph_validation_failure_logs_bounded_reason(
    monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    answer = (
        '{"accepted":true,"data":{"steps":['
        '{"from":["unknown-fact"],"description":"' + SENTINEL_STDERR_SECRET + '"}]}}'
    )
    client = _DecideMutationClient()

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = _run_decide_answer(monkeypatch, answer, client)

    diagnostics = [
        record for record in caplog.records
        if record.message.startswith("decide mutation failed")
    ]
    assert outcome == "failed"
    assert len(diagnostics) == 1
    assert diagnostics[0].getMessage() == (
        "decide mutation failed project=project-1 op=validate_graph "
        "reason=step_references_unknown_facts"
    )
    assert SENTINEL_STDERR_SECRET not in caplog.text
    assert client.released == [("project-1", "planner-1")]


@pytest.mark.parametrize(
    ("operation", "answer", "expected_context"),
    [
        (
            "complete_goal",
            '{"accepted":true,"data":{"complete":{"goal_id":"g001","from":["origin"],'
            '"description":"credential-sentinel-secret"}}}',
            "goal_id=g001",
        ),
        (
            "create_step",
            '{"accepted":true,"data":{"steps":[{"from":["origin"],'
            '"description":"credential-sentinel-secret","goal_id":"g001"}]}}',
            "index=steps[0] goal_id=g001",
        ),
        (
            "update_step",
            '{"accepted":true,"data":{"step_updates":[{"id":"s001","priority":2}]}}',
            "index=step_updates[0] step_id=s001",
        ),
        (
            "create_goal",
            '{"accepted":true,"data":{"sub_goals":[{"action":"create",'
            '"description":"credential-sentinel-secret","parent_goal_id":"g001"}]}}',
            "index=sub_goals[0] parent_goal_id=g001",
        ),
        (
            "delete_goal",
            '{"accepted":true,"data":{"sub_goals":[{"action":"delete","id":"g002"}]}}',
            "index=sub_goals[0] goal_id=g002",
        ),
    ],
)
def test_decide_api_failure_logs_operation_anchor_and_status(
    monkeypatch,
    caplog: pytest.LogCaptureFixture,
    operation: str,
    answer: str,
    expected_context: str,
) -> None:
    client = _DecideMutationClient(failed_operation=operation)

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = _run_decide_answer(monkeypatch, answer, client)

    diagnostics = [
        record for record in caplog.records
        if record.message.startswith("decide mutation failed")
    ]
    assert outcome == "failed"
    assert len(diagnostics) == 1
    assert diagnostics[0].getMessage() == (
        f"decide mutation failed project=project-1 op={operation} "
        f"{expected_context} status=409"
    )
    assert "sentinel-secret" not in caplog.text
    assert client.released == [("project-1", "planner-1")]


def test_nonzero_decide_process_logs_bounded_diagnostics(
    monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        facts=[],
        goals=[],
        steps=[],
    )
    client = _DecideMutationClient()
    worker = SimpleNamespace(type="mock", env={}, name="planner-1")
    config = SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(decide=SimpleNamespace(timeout=1, max_steps=3)),
    )
    identity = DecisionIdentity(
        "decision-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "snapshot"
    )
    monkeypatch.setattr(decide_task, "get_driver", lambda *args: _DecideDriver())

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = decide_task.run_decide_task(
            config,
            client,
            _FailedDecideManager(),
            project,
            "graph",
            worker,
            identity=identity,
        )

    diagnostics = [
        record for record in caplog.records
        if record.message.startswith("worker subprocess failed")
    ]
    assert outcome == "failed"
    assert len(diagnostics) == 1
    message = diagnostics[0].getMessage()
    assert "task=decide project=project-1 step=- returncode=129" in message
    assert "timed_out=False cancelled=False" in message
    assert f"stderr_len={len('subprocess failed: ' + SENTINEL_STDERR_SECRET)}" in message
    assert SENTINEL_STDERR_SECRET not in message
    assert client.released == [("project-1", "planner-1")]


def test_mutation_diagnostic_bounds_model_supplied_ids():
    """A model-authored value must not reach the log through an id field.

    sub_goals have no graph validator and complete_goal returns before
    validation runs, so those ids are raw model output. Only the shapes this
    module emits may be echoed.
    """
    from cairn.dispatcher.tasks import decide as decide_task

    echo = decide_task._log_token
    for legitimate in ("g001", "s014", "f001", "proj_012", "steps[0]",
                       "step_updates[12]", "sub_goals[3]", "-"):
        assert echo(legitimate) == legitimate
    # \d is Unicode-aware, so Arabic-Indic and fullwidth digits match it.
    for hostile in ("password=hunter2", "https://user:pw@host/x",
                    "../../etc/passwd", "line\nbreak", "a" * 300, "",
                    "g\u0661\u0662\u0663", "g\uff11\uff12\uff13", "steps[\u0661]"):
        assert echo(hostile) == "<unexpected>"


def test_decide_does_not_log_exception_text(monkeypatch, caplog):
    """A ValueError carrying worker stderr or model keys must not reach the log.

    The pi driver embeds stderr in `Pi returned no assistant message: <stderr>`
    and the payload contract echoes unexpected model-authored keys, so the
    message text is untrusted. Only the type name may be logged.
    """
    from cairn.dispatcher.tasks import decide as decide_task

    poisoned = "Pi returned no assistant message: " + SENTINEL_STDERR_SECRET
    monkeypatch.setattr(decide_task, "parse_json_output",
                        lambda _answer: (_ for _ in ()).throw(ValueError(poisoned)))
    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = _run_decide_answer(monkeypatch, '{"accepted": true, "data": {}}',
                                     _DecideMutationClient())

    assert outcome == "failed"
    assert SENTINEL_STDERR_SECRET not in caplog.text
    rejected = [r for r in caplog.records if r.message.startswith("decide output rejected")]
    assert len(rejected) == 1
    assert rejected[0].getMessage() == "decide output rejected project=project-1 reason=ValueError"


def test_provider_error_text_never_reaches_the_log(monkeypatch, caplog):
    """Pi raises RuntimeError carrying the provider's own error text.

    That text is not ours, so it must not reach the log through the outer
    handler's traceback. Only the type name may be recorded.
    """
    from cairn.dispatcher.tasks import decide as decide_task

    class _RaisingDriver(_DecideDriver):
        def extract_response_text(self, stdout, stderr):
            raise RuntimeError("Pi assistant error: " + SENTINEL_STDERR_SECRET)

    with caplog.at_level(logging.WARNING, logger=decide_task.__name__):
        outcome = _run_decide_answer(
            monkeypatch, "", _DecideMutationClient(), driver=_RaisingDriver(),
        )

    assert outcome == "failed"
    assert SENTINEL_STDERR_SECRET not in caplog.text
    rejected = [r for r in caplog.records if r.message.startswith("decide output rejected")]
    assert len(rejected) == 1
    assert rejected[0].getMessage() == "decide output rejected project=project-1 reason=RuntimeError"


def test_dedupe_step_proposals_drops_exact_duplicates() -> None:
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        goals=[SimpleNamespace(id="g001", status="active")],
        steps=[
            SimpleNamespace(
                id="s001", to=None, abandoned=False, goal_id="g001",
                from_=["origin"], description="Enumerate /admin",
            ),
            SimpleNamespace(
                id="s002", to="f001", abandoned=False, goal_id="g001",
                from_=["origin"], description="Concluded work",
            ),
        ],
    )
    mutations = {"steps": [
        {"from": ["origin"], "description": "  Enumerate /admin  ", "goal_id": "g001"},  # dup of open s001 (outer whitespace only)
        {"from": ["f002"], "description": "Enumerate /admin", "goal_id": "g001"},  # different from-set
        {"from": ["origin"], "description": "Concluded work", "goal_id": "g001"},  # concluded -> allowed
        {"from": ["f002"], "description": "Enumerate /admin", "goal_id": "g001"},  # dup within batch
    ]}
    filtered = decide_task._dedupe_step_proposals(mutations, project)
    assert [s["description"] for s in filtered["steps"]] == [
        "Enumerate /admin",
        "Concluded work",
    ]
    assert filtered["steps"][0]["from"] == ["f002"]


def test_dedupe_step_proposals_preserves_case_and_internal_whitespace() -> None:
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        goals=[SimpleNamespace(id="g001", status="active")],
        steps=[
            SimpleNamespace(
                id="s001", to=None, abandoned=False, goal_id="g001",
                from_=["origin"], description="Enumerate /Admin",
            ),
        ],
    )
    mutations = {"steps": [
        {"from": ["origin"], "description": "enumerate /admin", "goal_id": "g001"},
        {"from": ["origin"], "description": "Enumerate  /Admin", "goal_id": "g001"},
    ]}
    filtered = decide_task._dedupe_step_proposals(mutations, project)
    assert len(filtered["steps"]) == 2


def test_dedupe_step_proposals_ignores_steps_abandoned_in_same_batch() -> None:
    project = SimpleNamespace(
        project=SimpleNamespace(id="project-1"),
        goals=[SimpleNamespace(id="g001", status="active")],
        steps=[
            SimpleNamespace(
                id="s001", to=None, abandoned=False, goal_id="g001",
                from_=["origin"], description="Enumerate /admin",
            ),
        ],
    )
    mutations = {
        "steps": [
            {"from": ["origin"], "description": "Enumerate /admin", "goal_id": "g001"},
        ],
        "step_updates": [{"id": "s001", "action": "abandon"}],
    }
    filtered = decide_task._dedupe_step_proposals(mutations, project)
    assert len(filtered["steps"]) == 1  # replacement allowed when s001 is abandoned in the same batch


def test_run_decide_task_reports_commit_stats_for_legacy_create_path(monkeypatch) -> None:
    client = _DecideMutationClient()
    answer = (
        '{"accepted":true,"data":{"steps":['
        '{"from":["origin"],"description":"Step one","goal_id":"g001"},'
        '{"from":["origin"],"description":"Step two","goal_id":"g001"}]}}'
    )
    stats: dict = {}
    outcome = _run_decide_answer(monkeypatch, answer, client, commit_stats=stats)
    assert outcome == "success"
    assert stats["created_steps"] == 2


def test_run_decide_task_reports_commit_stats_for_commit_path(monkeypatch) -> None:
    from cairn.dispatcher.protocol.client import ApiResult

    class _CommitClient:
        def __init__(self) -> None:
            self.committed: list[dict] = []

        def commit_decide(self, project_id, worker, mutations, identity=None):
            self.committed.append(mutations)
            return ApiResult(200, data={"created_steps": ["s002", "s003"], "created_goals": []})

        def release_decide(self, *args, **kwargs):
            return ApiResult(200)

    client = _CommitClient()
    answer = (
        '{"accepted":true,"data":{"steps":['
        '{"from":["origin"],"description":"Step one","goal_id":"g001"},'
        '{"from":["origin"],"description":"Step one","goal_id":"g001"}]}}'
    )
    stats: dict = {}
    outcome = _run_decide_answer(monkeypatch, answer, client, commit_stats=stats)
    assert outcome == "success"
    # In-batch duplicate was filtered before commit; commit response is authoritative.
    assert len(client.committed[0]["steps"]) == 1
    assert stats["created_steps"] == 2
