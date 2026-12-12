from __future__ import annotations

from cairn.dispatcher.prompting import build_decision_context, build_execute_context
from cairn.server.models import Fact, Goal, ProjectDetail, ProjectMeta, Step
from cairn.server.services import scrub_secrets


def _project(fact_description: str, goal_description: str = "Inspect the target") -> ProjectDetail:
    return ProjectDetail(
        project=ProjectMeta(
            id="project-secrets",
            title="Secret scrubbing",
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


def test_scrub_secrets_masks_password_and_returns_original_value():
    scrubbed, secrets = scrub_secrets("Extracted password: hunter2 for user carlos")

    assert scrubbed == "Extracted password: [secret:credential] for user carlos"
    assert secrets == [
        {
            "type": "credential",
            "value": "hunter2",
            "start": 20,
            "end": 27,
        }
    ]


def test_scrub_secrets_masks_jwt():
    token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.signature"

    scrubbed, secrets = scrub_secrets(f"Observed {token}")

    assert scrubbed == "Observed [secret:token]"
    assert secrets[0]["type"] == "token"
    assert secrets[0]["value"] == token


def test_scrub_secrets_uses_minimum_lengths_and_avoids_plain_words():
    assert scrub_secrets("password: abc") == ("password: abc", [])
    assert scrub_secrets("password: abcd")[0] == "password: [secret:credential]"
    assert scrub_secrets("Bearer abc") == ("Bearer abc", [])
    assert scrub_secrets("use a password manager") == ("use a password manager", [])


def test_scrub_secrets_exempts_ctf_flag_values():
    text = "Recovered password: flag{the-deliverable}"

    assert scrub_secrets(text, goal_mode="ctf") == (text, [])


def test_scrub_secrets_does_not_rescrub_existing_masks():
    text = "password: [secret:credential]"

    assert scrub_secrets(text) == (text, [])


def test_fact_context_rendering_preserves_credentials_by_default_and_scrubs_when_enabled(
    monkeypatch,
):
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

    monkeypatch.delenv("CAIRN_SCRUB_SECRETS", raising=False)
    for context in (build_execute_context(project, step), build_decision_context(project)):
        assert "hunter2" in context

    monkeypatch.setenv("CAIRN_SCRUB_SECRETS", "1")
    for context in (build_execute_context(project, step), build_decision_context(project)):
        assert "hunter2" not in context
        assert "Extracted password: [secret:credential]" in context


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
