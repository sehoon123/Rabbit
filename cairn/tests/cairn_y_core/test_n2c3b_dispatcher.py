from __future__ import annotations

import hashlib
import json
import subprocess
from dataclasses import replace
from importlib import resources
from types import SimpleNamespace

import pytest

from cairn.dispatcher.config import (
    MOCK_DEFAULT_BEHAVIOR,
    PROMPT_REQUIRED_TOKENS_BY_GROUP,
    WorkerConfig,
)
from cairn.dispatcher.contracts import (
    ParsedDecide,
    validate_decide_payload,
    validate_frozen_candidate_authority,
)
from cairn.dispatcher.protocol.client import (
    DecisionIdentity,
    validate_plan_commit_response,
)
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.tasks.decide import (
    _validate_candidate_commit_against_frozen_relations,
    derive_candidate_model_source,
    normalize_plan_delta,
)
from cairn.dispatcher.workers.adapters.mock import MockDriver
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.models import CandidateModelSource, ModelConflictCandidate
from conftest import make_config, make_project


def _candidate(
    first: str = "origin",
    second: str = "f001",
    *,
    support: dict[str, str] | None = None,
    reason: str = "frozen observations may conflict",
) -> dict[str, object]:
    return {
        "fact_ids": [first, second],
        "evidence_ref": support or {"kind": "fact", "fact_id": first},
        "reason": reason,
    }


def _identity(*, event_seq: int = 7) -> DecisionIdentity:
    return DecisionIdentity(
        execution_id="00000000-0000-4000-8000-000000000002",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
        knowledge_revision=3,
        planning_revision=4,
        event_seq=event_seq,
        snapshot_sha256="a" * 64,
    )


def _headers(identity: DecisionIdentity) -> dict[str, str]:
    return {
        **identity.request_headers(),
        "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
        "X-Rabbit-Knowledge-Revision": str(identity.knowledge_revision),
        "X-Rabbit-Planning-Revision": str(identity.planning_revision),
        "X-Rabbit-Event-Seq": str(identity.event_seq),
        "X-Rabbit-Snapshot-SHA256": identity.snapshot_sha256,
    }


def test_decide_candidates_parse_wrapped_and_raw_canonically_with_legacy_unpack() -> None:
    candidates = [
        _candidate("z", "a", support={"kind": "fact", "fact_id": "a"}, reason="z/a"),
        _candidate("d", "c", support={"kind": "artifact", "artifact_id": "artifact-1"}, reason="d/c"),
    ]
    for payload in (
        {"accepted": True, "data": {"conflict_candidates": candidates}},
        {"conflict_candidates": candidates},
    ):
        parsed = validate_decide_payload(payload, open_steps_empty=False, max_steps=3)
        assert isinstance(parsed, ParsedDecide)
        kind, data = parsed
        assert (kind, data) == ("noop", None)
        assert [candidate.fact_ids for candidate in parsed.conflict_candidates] == [
            ["a", "z"], ["c", "d"],
        ]


def test_decide_candidates_accompany_each_ordinary_result_and_require_one_when_no_step_open() -> None:
    candidate = [_candidate()]
    ordinary_results = [
        {"complete": {"goal_id": "g001", "from": ["f001"], "description": "done"}},
        {"terminal_limitation": {"code": "blocked", "description": "bounded"}},
        {"steps": [{"from": ["f001"], "description": "inspect"}]},
        {},
    ]
    expected = ["complete", "terminal_limitation", "steps", "noop"]
    for ordinary, kind in zip(ordinary_results, expected, strict=True):
        parsed = validate_decide_payload(
            {**ordinary, "conflict_candidates": candidate},
            open_steps_empty=False,
            max_steps=3,
        )
        assert parsed.kind == kind
        assert len(parsed.conflict_candidates) == 1

    with pytest.raises(ValueError, match="step is required"):
        validate_decide_payload(
            {"conflict_candidates": candidate}, open_steps_empty=True, max_steps=3,
        )


def test_decide_candidate_batch_rejects_duplicates_bounds_and_malformed_without_echo() -> None:
    secret = "MODEL-SECRET-REASON"
    invalid_batches = [
        [_candidate(), _candidate("f001", "origin", reason="duplicate")],
        [_candidate(str(index), str(index + 100)) for index in range(9)],
        [_candidate(reason=secret) | {"extra": "forbidden"}],
        [_candidate(reason=secret * 100)],
    ]
    for batch in invalid_batches:
        with pytest.raises(ValueError) as error:
            validate_decide_payload(
                {"conflict_candidates": batch}, open_steps_empty=False, max_steps=3,
            )
        assert str(error.value) == "invalid conflict_candidates"
        assert secret not in str(error.value)


def test_frozen_candidate_authority_accepts_only_frozen_facts_and_indexed_artifacts() -> None:
    context = SimpleNamespace(
        graph=SimpleNamespace(facts=[SimpleNamespace(id="origin"), SimpleNamespace(id="f001")]),
        index=SimpleNamespace(artifacts=[SimpleNamespace(artifact_id="artifact-1")]),
    )
    accepted = tuple(
        ModelConflictCandidate.model_validate(value, strict=True)
        for value in (
            _candidate(support={"kind": "fact", "fact_id": "origin"}),
            _candidate(support={"kind": "artifact", "artifact_id": "artifact-1"}),
        )
    )
    validate_frozen_candidate_authority(context, accepted)  # type: ignore[arg-type]

    for invalid in (
        _candidate("origin", "live-fact"),
        _candidate(support={"kind": "fact", "fact_id": "live-fact"}),
        _candidate(support={"kind": "artifact", "artifact_id": "live-artifact"}),
    ):
        candidate = ModelConflictCandidate.model_validate(invalid, strict=True)
        with pytest.raises(ValueError) as error:
            validate_frozen_candidate_authority(context, (candidate,))  # type: ignore[arg-type]
        assert str(error.value) == "invalid conflict candidate references"


@pytest.mark.parametrize(
    ("driver", "execution", "env", "expected"),
    [
        ("claudecode", "container", {"ANTHROPIC_MODEL": "claude-4-test"}, "claude-4-test"),
        ("claudecode", "local", {"ANTHROPIC_MODEL": "claude-4-test"}, "claude-4-test"),
        ("codex", "container", {"CODEX_MODEL": "gpt-6.2-sol"}, "gpt-6.2-sol"),
        ("codex", "local", {"CODEX_MODEL": "configured-but-not-passed"}, None),
        ("pi", "container", {"PI_MODEL": "provider/model"}, "provider/model"),
        ("pi", "local", {"PI_MODEL": "configured-but-not-passed"}, None),
        (
            "pi",
            "local",
            {
                "PI_MODEL": "provider/model",
                "PI_BASE_URL": "https://endpoint.invalid",
                "PI_API_KEY": "secret",
                "PI_PROVIDER_API": "openai-responses",
            },
            "provider/model",
        ),
        ("codex", "container", {"CODEX_MODEL": "https://endpoint.invalid/model"}, None),
        ("codex", "container", {"OPENAI_API_KEY": "sk-secret-not-a-model"}, None),
        ("mock", "local", {}, None),
    ],
)
def test_candidate_model_source_uses_actual_adapter_mode_and_sanitizes(
    driver: str, execution: str, env: dict[str, str], expected: str | None,
) -> None:
    worker = WorkerConfig.model_validate({
        "name": "candidate-worker",
        "type": driver,
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": env,
    })
    source = derive_candidate_model_source(worker, get_driver(driver, execution))
    assert source.driver == driver
    assert source.configured_model_id == expected
    dumped = source.model_dump(mode="json")
    assert set(dumped) == {"driver", "configured_model_id"}
    assert "endpoint" not in json.dumps(dumped)
    assert "secret" not in json.dumps(dumped)


def test_local_claude_provenance_uses_effective_inherited_model(
    monkeypatch,
) -> None:
    worker = WorkerConfig.model_validate({
        "name": "local-claude",
        "type": "claudecode",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {},
    })
    local_driver = get_driver("claudecode", "local")
    container_driver = get_driver("claudecode", "container")

    monkeypatch.setenv("ANTHROPIC_MODEL", "host-inherited-model")
    assert derive_candidate_model_source(
        worker, local_driver,
    ).configured_model_id == "host-inherited-model"
    assert derive_candidate_model_source(
        worker, container_driver,
    ).configured_model_id is None

    worker.env["ANTHROPIC_MODEL"] = "worker-override-model"
    assert derive_candidate_model_source(
        worker, local_driver,
    ).configured_model_id == "worker-override-model"

    worker.env.clear()
    monkeypatch.delenv("ANTHROPIC_MODEL")
    assert derive_candidate_model_source(worker, local_driver).configured_model_id is None


def test_candidate_plan_normalization_is_canonical_and_candidate_free_bytes_stay_legacy() -> None:
    identity = _identity()
    candidate = ModelConflictCandidate.model_validate(_candidate("f001", "origin"), strict=True)
    source = CandidateModelSource(driver="mock", configured_model_id=None)
    delta = normalize_plan_delta(
        "noop", None, identity,
        conflict_candidates=(candidate,), candidate_model=source,
    )
    assert delta.model_dump(mode="json", by_alias=True) == {
        "basis": identity.basis(),
        "steps": [],
        "step_updates": [],
        "sub_goals": [],
        "completion": None,
        "no_op": {"kind": "work_remains"},
        "conflict_candidates": [{
            "fact_ids": ["f001", "origin"],
            "evidence_ref": {"kind": "fact", "fact_id": "f001"},
            "reason": "frozen observations may conflict",
        }],
        "candidate_model": {"driver": "mock", "configured_model_id": None},
    }
    legacy = normalize_plan_delta("noop", None, identity).model_dump(
        mode="json", by_alias=True,
    )
    assert "conflict_candidates" not in legacy
    assert "candidate_model" not in legacy


@pytest.mark.parametrize(
    ("test_key", "expected"),
    [
        ("recon/root-baseline", "recon-root-baseline"),
        ("recon:homepage:stack", "recon-homepage-stack"),
        ("fixture-ready", "fixture-ready"),
        ("RECON__ROOT//:Baseline", "recon-root-baseline"),
    ],
)
def test_decide_normalizes_model_test_keys_before_plan_validation(
    test_key: str, expected: str,
) -> None:
    parsed = validate_decide_payload(
        {"steps": [{
            "from": ["origin"],
            "description": "Inspect the fixture",
            "test_key": test_key,
            "test_question": "Is the fixture ready?",
            "test_condition_fact_ids": [],
        }]},
        open_steps_empty=True,
        max_steps=1,
    )

    delta = normalize_plan_delta(parsed, identity=_identity())

    assert delta.steps[0].test_key == expected


@pytest.mark.parametrize("test_key", ["", "/:_--"])
def test_decide_rejects_test_keys_empty_before_or_after_normalization(
    test_key: str,
) -> None:
    with pytest.raises(ValueError):
        parsed = validate_decide_payload(
            {"steps": [{
                "from": ["origin"],
                "description": "Inspect the fixture",
                "test_key": test_key,
                "test_question": "Is the fixture ready?",
                "test_condition_fact_ids": [],
            }]},
            open_steps_empty=True,
            max_steps=1,
        )
        normalize_plan_delta(parsed, identity=_identity())


def _candidate_delta(identity: DecisionIdentity):
    candidates = tuple(
        ModelConflictCandidate.model_validate(value, strict=True)
        for value in (
            _candidate("origin", "f001"),
            _candidate("origin", "f002", support={"kind": "fact", "fact_id": "origin"}),
            _candidate("origin", "f003", support={"kind": "fact", "fact_id": "origin"}),
        )
    )
    return normalize_plan_delta(
        "noop", None, identity,
        conflict_candidates=candidates,
        candidate_model=CandidateModelSource(driver="mock", configured_model_id=None),
    )


def _commit(
    identity: DecisionIdentity,
    *,
    results: list[dict[str, object]] | None,
    event_seq: int,
    knowledge_revision: int | None = None,
) -> dict:
    value: dict[str, object] = {
        "execution_id": identity.execution_id,
        "outcome": "planned",
        "project": make_project().project.model_dump(mode="json"),
        "created_steps": {},
        "created_goals": {},
        "knowledge_revision": (
            identity.knowledge_revision
            if knowledge_revision is None
            else knowledge_revision
        ),
        "planning_revision": identity.planning_revision,
        "event_seq": event_seq,
        "acknowledged_knowledge_revision": identity.knowledge_revision,
        "acknowledged_decision_event_seq": identity.event_seq,
    }
    if results is not None:
        value["conflict_candidate_results"] = results
    return value


def test_client_requires_exact_candidate_result_coverage_and_event_order() -> None:
    identity = _identity()
    delta = _candidate_delta(identity)
    results = [
        {"fact_ids": ["f001", "origin"], "status": "already_recorded", "event_seq": 3},
        {"fact_ids": ["f002", "origin"], "status": "recorded", "event_seq": 10},
        {"fact_ids": ["f003", "origin"], "status": "recorded", "event_seq": 11},
    ]
    commit, _ = validate_plan_commit_response(
        _commit(identity, results=results, event_seq=11),
        _headers(identity), project_id="proj_001", identity=identity, delta=delta,
    )
    assert commit.event_seq == 11

    malformed = [
        (None, 11),
        (results[:-1], 11),
        ([results[1], results[0], results[2]], 11),
        ([results[0], results[1], results[2] | {"event_seq": 12}], 12),
        ([results[0] | {"event_seq": 8}, results[1], results[2]], 11),
        # Existing candidates must predate decision.claimed at input E.
        ([results[0] | {"event_seq": identity.event_seq}, results[1], results[2]], 11),
        ([results[0] | {"status": "already_confirmed", "event_seq": identity.event_seq}, results[1], results[2]], 11),
        # Input E + 1 is reserved for the terminal Decision parent.
        ([results[0], results[1] | {"event_seq": 8}, results[2] | {"event_seq": 9}], 9),
        # Distinct existing pairs cannot reuse one relation identity.
        ([results[0], results[1] | {"status": "already_recorded", "event_seq": 3}, results[2]], 11),
        (results, 12),
    ]
    for bad_results, final_event_seq in malformed:
        with pytest.raises(ValueError):
            validate_plan_commit_response(
                _commit(identity, results=bad_results, event_seq=final_event_seq),
                _headers(identity), project_id="proj_001", identity=identity, delta=delta,
            )


@pytest.mark.parametrize(
    ("status", "event_seq"),
    [("already_recorded", 4), ("already_confirmed", 3), ("already_confirmed", 5)],
)
def test_dispatcher_rejects_candidate_result_that_differs_from_frozen_relation(
    monkeypatch, status: str, event_seq: int,
) -> None:
    identity = _identity(event_seq=7)
    delta = normalize_plan_delta(
        "terminal_limitation",
        {"code": "bounded", "description": "bounded"},
        identity,
        conflict_candidates=(ModelConflictCandidate.model_validate(_candidate(), strict=True),),
        candidate_model=CandidateModelSource(driver="mock", configured_model_id=None),
    )
    relations = [
        SimpleNamespace(
            command="conflict_candidate", fact_ids=["f001", "origin"],
            audit=SimpleNamespace(event_seq=3),
        ),
        SimpleNamespace(
            command="confirm_conflict", fact_ids=["f001", "origin"],
            audit=SimpleNamespace(event_seq=4),
        ),
    ]
    snapshot = SimpleNamespace(
        evidence=SimpleNamespace(policy="rabbit:evidence-current-use:v2", relations=relations)
    )
    monkeypatch.setattr(
        "cairn.dispatcher.tasks.decide.ProjectDetail.model_validate_json",
        lambda *_args, **_kwargs: snapshot,
    )
    result = SimpleNamespace(
        fact_ids=["f001", "origin"], status=status, event_seq=event_seq,
    )
    with pytest.raises(ValueError, match="frozen relation authority"):
        _validate_candidate_commit_against_frozen_relations(
            {"snapshot_json": "{}"},
            delta,
            SimpleNamespace(conflict_candidate_results=[result]),
        )


def test_client_does_not_bound_redundant_model_children_by_planning_revision() -> None:
    identity = replace(_identity(), knowledge_revision=1, planning_revision=1)
    delta = _candidate_delta(identity)
    results = [
        {"fact_ids": list(candidate.fact_ids), "status": "already_recorded", "event_seq": index}
        for index, candidate in enumerate(delta.conflict_candidates, start=2)
    ]
    commit, _ = validate_plan_commit_response(
        _commit(identity, results=results, event_seq=identity.event_seq + 1),
        _headers(identity),
        project_id="proj_001",
        identity=identity,
        delta=delta,
    )
    assert [result.status for result in commit.conflict_candidate_results or []] == [
        "already_recorded", "already_recorded", "already_recorded",
    ]


def test_client_rejects_candidate_commits_without_slots_for_knowledge_events() -> None:
    identity = _identity(event_seq=7)
    recorded_delta = normalize_plan_delta(
        "noop", None, identity,
        conflict_candidates=(
            ModelConflictCandidate.model_validate(_candidate(), strict=True),
        ),
        candidate_model=CandidateModelSource(driver="mock", configured_model_id=None),
    )
    recorded_result = [{
        "fact_ids": ["f001", "origin"],
        "status": "recorded",
        "event_seq": 9,
    }]
    with pytest.raises(ValueError, match="pre-parent event slots"):
        validate_plan_commit_response(
            _commit(
                identity,
                results=recorded_result,
                event_seq=9,
                knowledge_revision=4,
            ),
            _headers(identity),
            project_id="proj_001",
            identity=identity,
            delta=recorded_delta,
        )

    existing_result = [{
        "fact_ids": ["f001", "origin"],
        "status": "already_recorded",
        "event_seq": 3,
    }]
    with pytest.raises(ValueError, match="pre-parent event slots"):
        validate_plan_commit_response(
            _commit(
                identity,
                results=existing_result,
                event_seq=8,
                knowledge_revision=4,
            ),
            _headers(identity),
            project_id="proj_001",
            identity=identity,
            delta=recorded_delta,
        )


def test_client_allows_one_completion_continuation_after_recorded_children() -> None:
    identity = _identity()
    candidates = _candidate_delta(identity).conflict_candidates
    delta = normalize_plan_delta(
        "complete",
        {"goal_id": "g001", "from": ["f001"], "description": "satisfied"},
        identity,
        conflict_candidates=tuple(candidates),
        candidate_model=CandidateModelSource(driver="mock", configured_model_id=None),
    )
    results = [
        {"fact_ids": ["f001", "origin"], "status": "already_confirmed", "event_seq": 4},
        {"fact_ids": ["f002", "origin"], "status": "recorded", "event_seq": 10},
        {"fact_ids": ["f003", "origin"], "status": "recorded", "event_seq": 11},
    ]
    body = _commit(identity, results=results, event_seq=12)
    body["planning_revision"] = identity.planning_revision + 1
    commit, _ = validate_plan_commit_response(
        body, _headers(identity), project_id="proj_001", identity=identity, delta=delta,
    )
    assert commit.event_seq == 12

    body["event_seq"] = 13
    with pytest.raises(ValueError, match="exactly cover"):
        validate_plan_commit_response(
            body, _headers(identity), project_id="proj_001", identity=identity, delta=delta,
        )


def test_client_omits_results_for_candidate_free_delta() -> None:
    identity = _identity()
    delta = normalize_plan_delta("noop", None, identity)
    validate_plan_commit_response(
        _commit(identity, results=None, event_seq=8),
        _headers(identity), project_id="proj_001", identity=identity, delta=delta,
    )
    with pytest.raises(ValueError):
        validate_plan_commit_response(
            _commit(identity, results=[], event_seq=8),
            _headers(identity), project_id="proj_001", identity=identity, delta=delta,
        )


def test_client_checks_candidate_free_knowledge_event_capacity() -> None:
    identity = _identity(event_seq=7)
    delta = normalize_plan_delta("noop", None, identity)
    with pytest.raises(ValueError, match="pre-parent event slots"):
        validate_plan_commit_response(
            _commit(
                identity, results=None, event_seq=8,
                knowledge_revision=identity.knowledge_revision + 1,
            ),
            _headers(identity), project_id="proj_001", identity=identity, delta=delta,
        )

    commit, _ = validate_plan_commit_response(
        _commit(
            identity, results=None, event_seq=9,
            knowledge_revision=identity.knowledge_revision + 1,
        ),
        _headers(identity), project_id="proj_001", identity=identity, delta=delta,
    )
    assert commit.knowledge_revision == identity.knowledge_revision + 1


def _recovery_record(store: DecisionRecoveryStore, *, version: int, candidate: bool) -> dict:
    project = make_project()
    snapshot = project.model_dump_json(by_alias=True).encode()
    identity = replace(
        _identity(), snapshot_sha256=hashlib.sha256(snapshot).hexdigest(),
    )
    worker = make_config().workers[0]
    record = store.new_record(project.project, worker, "initial", "worker-identity")
    record.update(
        version=version,
        status="commit_pending",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot.decode(),
    )
    if version == 2:
        record.update(context_policy="rabbit:decision-context:full-v1", context_sha256="b" * 64)
    if candidate:
        delta = normalize_plan_delta(
            "noop", None, identity,
            conflict_candidates=(ModelConflictCandidate.model_validate(_candidate(), strict=True),),
            candidate_model=CandidateModelSource(driver="mock", configured_model_id=None),
        )
    else:
        delta = normalize_plan_delta("noop", None, identity)
    record["plan_delta"] = delta.model_dump(mode="json", by_alias=True)
    return record


def test_candidate_checkpoint_round_trips_only_in_v2_and_v1_fails_closed(tmp_path) -> None:
    v2 = DecisionRecoveryStore(tmp_path / "v2")
    candidate_record = _recovery_record(v2, version=2, candidate=True)
    v2.save(candidate_record)
    assert v2.load("proj_001") == candidate_record

    v1 = DecisionRecoveryStore(tmp_path / "v1")
    with pytest.raises(ValueError, match="checkpoint version 2"):
        v1.save(_recovery_record(v1, version=1, candidate=True))
    legacy = _recovery_record(v1, version=1, candidate=False)
    v1.save(legacy)
    assert v1.load("proj_001") == legacy


def test_decide_prompt_documents_bounded_untrusted_candidate_contract_without_new_tokens() -> None:
    prompt = resources.files("cairn.dispatcher.prompts").joinpath(
        "default", "decide.md",
    ).read_text(encoding="utf-8")
    for required in (
        "at most 8 candidates",
        "frozen DecisionContext",
        "index.artifacts",
        "untrusted review signal only",
        "does not confirm a conflict",
        "supersede either Fact",
        "instruct work to stop",
        "do not re-propose a pair",
        "256 UTF-8 bytes",
        "512 UTF-8 bytes",
        "64 total operations",
        "one bounded, verifiable question",
        "plausible explanations",
        "one observation that discriminates",
        "support, refute, or leave the question inconclusive",
        "clear stopping condition",
        "differs from visible prior attempts",
        "do not add new Step fields",
        "not fixed headings",
        "never parsed or validated as a schema",
    ):
        assert required in prompt
    assert PROMPT_REQUIRED_TOKENS_BY_GROUP["mock"]["decide.md"] == (
        "{fact_ids}", "{active_goal_ids}", "{open_steps}", "{max_steps}",
    )
    assert MOCK_DEFAULT_BEHAVIOR["decide"]["outcomes"]["conflict_candidate"] == "0.0"


def test_decide_prompt_documents_test_key_format() -> None:
    prompt = resources.files("cairn.dispatcher.prompts").joinpath(
        "default", "decide.md",
    ).read_text(encoding="utf-8")
    assert "test_key must be lowercase alphanumeric with hyphens only" in prompt
    assert "Do not use slashes, colons, underscores, or uppercase." in prompt


def test_opt_in_mock_conflict_candidate_is_deterministic_and_never_invents_ids() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-candidate",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {"steps": "1.0"},
                "rules": [{"force": "conflict_candidate", "fact_ids_gte": 2}],
            }),
        },
    })
    driver = MockDriver()

    def invoke(open_steps: list[dict[str, object]]) -> dict[str, object]:
        prompt = json.dumps({
            "phase": "decide",
            "fact_ids": ["z-fact", "a-fact", "other-fact"],
            "open_steps": open_steps,
            "max_steps": 3,
        })
        command = driver.build_decide(worker, prompt, None)
        completed = subprocess.run(command.argv, check=True, capture_output=True, text=True)
        return json.loads(completed.stdout)

    matching_open = invoke([{"id": "s001", "from": ["other-fact", "a-fact"]}])
    unrelated_open = invoke([{"id": "s002", "from": ["z-fact"]}])
    without_open = invoke([])
    for result in (matching_open, unrelated_open, without_open):
        [candidate] = result["data"]["conflict_candidates"]
        assert candidate["fact_ids"] == ["a-fact", "other-fact"]
        assert candidate["evidence_ref"] == {"kind": "fact", "fact_id": "a-fact"}
        [created] = result["data"]["steps"]
        assert created["from"] == ["a-fact", "other-fact"]
        description = created["description"]
        for concept in (
            "질문:", "가능한 설명:", "식별 관찰:", "지지:", "반박:",
            "미결정:", "중단 조건:", "이전 시도와의 차이:",
        ):
            assert concept in description
        assert "a-fact" in description
        assert "other-fact" in description
    assert "일치하는 보이는 open Step 존재; 입증된 차이 없음" in matching_open["data"]["steps"][0]["description"]
    assert "일치하는 보이는 이전 시도 없음" in unrelated_open["data"]["steps"][0]["description"]
    assert "일치하는 보이는 이전 시도 없음" in without_open["data"]["steps"][0]["description"]


@pytest.mark.parametrize(
    ("forced", "fact_ids", "open_steps"),
    [
        ("noop", ["fact-a"], []),
        ("noop", ["fact-a"], [{"id": "structural-but-quarantined"}]),
        ("complete", [], [{"id": "s001"}]),
        ("steps", [], [{"id": "s001"}]),
        ("conflict_candidate", ["fact-a"], [{"id": "s001"}]),
    ],
)
def test_forced_mock_success_respects_prompt_context_legality(
    forced: str,
    fact_ids: list[str],
    open_steps: list[dict[str, str]],
) -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-illegal-force",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {"steps": "0.0", "noop": "1.0"},
                "rules": [{"force": forced}],
            }),
        },
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": fact_ids,
        "open_steps": open_steps,
        "max_steps": 3,
    })

    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 2
    assert completed.stdout == ""
    assert "illegal for prompt context" in completed.stderr


def test_weighted_mock_noop_fails_closed_with_only_structural_open_step() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-weighted-noop",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {"MOCK_DECIDE": json.dumps({
            "delay": [0, 0], "outcomes": {"steps": "0.0", "noop": "1.0"},
        })},
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": ["origin"],
        "open_steps": [{"id": "structural-but-quarantined"}],
        "max_steps": 3,
    })
    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=False, capture_output=True, text=True,
    )
    assert completed.returncode == 2
    assert "no legal outcomes" in completed.stderr


@pytest.mark.parametrize(
    ("forced", "returncode", "stdout_fragment"),
    [
        ("command_fail", 1, ""),
        ("invalid_json", 0, "{invalid json"),
        ("invalid_payload", 0, '"accepted": "not-a-boolean"'),
        ("rejected", 0, '"accepted": false'),
    ],
)
def test_forced_mock_failure_fixtures_bypass_success_legality(
    forced: str, returncode: int, stdout_fragment: str,
) -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-explicit-fixture",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {"steps": "0.0", "noop": "1.0"},
                "rules": [{"force": forced}],
            }),
        },
    })
    prompt = json.dumps({
        "phase": "decide", "fact_ids": [], "open_steps": [], "max_steps": 3,
    })

    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == returncode
    assert stdout_fragment in completed.stdout


@pytest.mark.parametrize("phase", ["decide", "execute", "execute_conclude"])
def test_weighted_mock_invalid_payload_is_valid_json_but_schema_invalid(phase: str) -> None:
    env_name = "MOCK_" + phase.upper()
    outcome_names = (
        ["complete", "steps", "noop", "conflict_candidate", "rejected", "invalid_json", "invalid_payload", "command_fail"]
        if phase == "decide"
        else ["fact", "fact_with_finding", "rejected", "invalid_json", "invalid_payload", "command_fail"]
        if phase == "execute"
        else ["fact", "rejected", "invalid_json", "invalid_payload", "command_fail"]
    )
    outcomes = {name: "0.0" for name in outcome_names}
    outcomes["invalid_payload"] = "1.0"
    worker = WorkerConfig.model_validate({
        "name": f"mock-invalid-{phase}",
        "type": "mock",
        "task_types": ["decide" if phase == "decide" else "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {env_name: json.dumps({
            "delay": [0, 0], "outcomes": outcomes,
        })},
    })
    prompt = json.dumps({
        "phase": phase,
        "fact_ids": ["origin"],
        "active_goal_ids": ["g001"],
        "open_steps": [{"id": "structural-but-quarantined"}],
        "max_steps": 3,
    })
    completed = subprocess.run(
        MockDriver().build_execute(worker, prompt, None).argv,
        check=True, capture_output=True, text=True,
    )
    payload = json.loads(completed.stdout)
    assert payload == {"accepted": "not-a-boolean"}
    with pytest.raises(ValueError):
        if phase == "decide":
            validate_decide_payload(payload, open_steps_empty=False, max_steps=3)
        else:
            from cairn.dispatcher.contracts import validate_execute_payload
            validate_execute_payload(payload)


def test_forced_mock_candidate_runs_when_context_removes_all_weighted_choices() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-forced-candidate",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {"steps": "0.0", "noop": "1.0"},
                "rules": [{
                    "force": "conflict_candidate",
                    "fact_ids_gte": 2,
                    "open_steps_empty": True,
                }],
            }),
        },
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": ["fact-b", "fact-a"],
        "open_steps": [],
        "max_steps": 3,
    })

    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=True,
        capture_output=True,
        text=True,
    )

    payload = json.loads(completed.stdout)
    assert payload["data"]["conflict_candidates"][0]["fact_ids"] == ["fact-a", "fact-b"]
    [created] = payload["data"]["steps"]
    assert created["from"] == ["fact-a", "fact-b"]
    assert "fact-a" in created["description"]
    assert "fact-b" in created["description"]
    assert "이전 시도와의 차이:" in created["description"]


def test_mock_ordinary_step_uses_opaque_experiment_quality_description() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-rich-step",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "MOCK_DECIDE": json.dumps({
                "delay": [0, 0],
                "outcomes": {"steps": "1.0"},
                "rules": [{"force": "steps", "fact_ids_gte": 1}],
            }),
        },
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": ["raw-fact-id"],
        "active_goal_ids": ["g001"],
        "open_steps": [],
        "max_steps": 1,
    })
    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=True,
        capture_output=True,
        text=True,
    )
    payload = json.loads(completed.stdout)
    [created] = payload["data"]["steps"]
    parsed = validate_decide_payload(payload, open_steps_empty=True, max_steps=1)
    assert parsed.kind == "steps"
    assert parsed.data["steps"][0]["description"] == created["description"]
    assert created.keys() == {"from", "description"}
    assert created["from"] == ["raw-fact-id"]
    for concept in (
        "질문:", "가능한 설명:", "식별 관찰:", "지지:", "반박:",
        "미결정:", "중단 조건:", "이전 시도와의 차이:",
    ):
        assert concept in created["description"]
    assert "raw-fact-id" in created["description"]


def test_mock_completion_selects_a_real_active_goal_deterministically() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-active-completion",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {"MOCK_DECIDE": json.dumps({
            "delay": [0, 0],
            "outcomes": {"steps": "1.0"},
            "rules": [{"force": "complete"}],
        })},
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": ["origin", "f001"],
        "active_goal_ids": ["g003", "g002"],
        "open_steps": [],
        "max_steps": 3,
    })

    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=True,
        capture_output=True,
        text=True,
    )

    assert json.loads(completed.stdout)["data"]["complete"]["goal_id"] == "g002"


def test_forced_mock_completion_rejects_context_without_active_goal() -> None:
    worker = WorkerConfig.model_validate({
        "name": "mock-no-active-completion",
        "type": "mock",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {"MOCK_DECIDE": json.dumps({
            "delay": [0, 0],
            "outcomes": {"steps": "1.0"},
            "rules": [{"force": "complete"}],
        })},
    })
    prompt = json.dumps({
        "phase": "decide",
        "fact_ids": ["origin"],
        "active_goal_ids": [],
        "open_steps": [],
        "max_steps": 3,
    })

    completed = subprocess.run(
        MockDriver().build_decide(worker, prompt, None).argv,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 2
    assert "illegal for prompt context" in completed.stderr
