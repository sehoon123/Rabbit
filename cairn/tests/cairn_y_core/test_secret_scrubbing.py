from __future__ import annotations

from cairn.dispatcher.prompting import build_decision_context, build_execute_context
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step
from cairn.server.services import scrub_secrets, secret_scrubbing_enabled


def _project(fact_description: str, goal_description: str = "Inspect the target") -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="project-secrets",
            title="Raw evidence preservation",
            status="active",
            created_at="2026-01-01T00:00:00Z",
        ),
        facts=[
            Fact(
                id="origin",
                description="synthetic origin",
                created_at="2026-01-01T00:00:00Z",
            ),
            Fact(
                id="f001",
                description=fact_description,
                created_at="2026-01-01T00:00:01Z",
            ),
        ],
        steps=[],
        goals=[
            Goal(
                id="g001",
                description=goal_description,
                created_at="2026-01-01T00:00:00Z",
            )
        ],
        hints=[],
    )


def test_scrub_secrets_always_preserves_raw_text(monkeypatch):
    monkeypatch.setenv("CAIRN_SCRUB_SECRETS", "1")
    assert secret_scrubbing_enabled() is False

    samples = [
        "Extracted password: hunter2 for user carlos",
        "Observed eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.signature",
        "Recovered password: flag{the-deliverable}",
    ]
    for sample in samples:
        assert scrub_secrets(sample) == (sample, [])
        assert scrub_secrets(sample, goal_mode="ctf") == (sample, [])


def test_context_rendering_always_preserves_credentials_verbatim(monkeypatch):
    plaintext = "Extracted password: hunter2 for user carlos"
    project = _project(plaintext)
    step = Step(
        id="s001",
        **{"from": ["f001"]},
        description="Use the credential",
        goal_id="g001",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = project.model_copy(update={"steps": [step]})

    for env_val in (None, "1"):
        if env_val is None:
            monkeypatch.delenv("CAIRN_SCRUB_SECRETS", raising=False)
        else:
            monkeypatch.setenv("CAIRN_SCRUB_SECRETS", env_val)
        for context in (build_execute_context(project, step), build_decision_context(project)):
            assert "hunter2" in context
            assert "[secret:" not in context


def test_ctf_context_rendering_preserves_flag_values():
    plaintext = "Recovered password: flag{the-deliverable}"
    project = _project(plaintext, "Capture the flag")
    step = Step(
        id="s001",
        **{"from": ["f001"]},
        description="Submit the flag",
        goal_id="g001",
        creator="planner",
        created_at="2026-01-01T00:01:00Z",
    )
    project = project.model_copy(update={"steps": [step]})

    assert plaintext in build_execute_context(project, step)
    assert plaintext in build_decision_context(project)
