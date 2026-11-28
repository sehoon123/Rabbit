from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from fastapi.testclient import TestClient
import pytest
import requests

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, DecisionIdentity, ExecuteIdentity
from cairn.dispatcher.sessions.pi_sdk import rabbit_call_id
from cairn.dispatcher.tools import (
    ArtifactDraft,
    ExecutionToolContext,
    FinishStepDraft,
    ObservationDraft,
    ToolCall,
    ToolDispatcher,
    ToolRecoveryStore,
)
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY
from cairn.objective_evaluator import (
    EvidenceLink,
    ManagedCallRecord,
    ObjectiveRunManifest,
    RedactedObjectiveTrace,
    RunBudgets,
    UsageRecord,
    canonical_bytes,
    derive_source_state,
    evaluate_run,
    run_evaluator_subprocess,
    session_bundle_sha256,
    strict_json_object,
    write_manifest,
    write_private_evidence,
    write_trace,
)
from cairn.server import db
from cairn.server.app import app
from conftest import configure_authenticated_test_client


SOURCE_ROOT = Path(__file__).resolve().parents[3]
WORKLOAD = b'{"case":"offline-exact-evidence-smoke","version":1}'
PROMPT = b"produce exact fixture evidence"
PROMPT_BUNDLE = b'{"context":"full_graph","prompt":"produce exact fixture evidence","system":"offline fixture"}'


def _digest(value: bytes) -> str:
    return "sha256:" + hashlib.sha256(value).hexdigest()


def _run_pins(run_dir: Path) -> dict[str, str]:
    return {
        "expected_manifest_sha256": _digest((run_dir / "manifest.json").read_bytes()),
        "expected_trace_sha256": _digest((run_dir / "trace.json").read_bytes()),
        "expected_evidence_bundle_sha256": _digest((run_dir / "evidence" / "bundle.json").read_bytes()),
    }


@pytest.fixture
def server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    context_root = tmp_path / "context"
    context_root.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context_root))
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as client:
        yield client


def _protocol(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    command_headers: dict[str, str] | None = None,
) -> CairnClient:
    protocol = CairnClient("http://in-process")

    def request(method, path, json, headers, **kwargs):
        if guard := kwargs.get("send_guard"):
            guard()
        response = server.request(method, path, json=json, headers=headers)
        if command_headers is not None and path.endswith("/finish") and response.status_code < 300:
            command_headers.update(response.headers)
        data = response.json() if response.headers.get("content-type", "").startswith("application/json") else None
        return ApiResult(response.status_code, data, response.text, response.headers)

    class Session(requests.Session):
        def send(self, request, **_kwargs):
            response = server.get(
                request.url.removeprefix("http://in-process"), headers=dict(request.headers),
            )
            response.iter_content = lambda chunk_size: (
                response.content[index:index + chunk_size]
                for index in range(0, len(response.content), chunk_size)
            )
            response.close = lambda: None
            return response

    monkeypatch.setattr(protocol, "_request_json", request)
    monkeypatch.setattr(protocol, "_session", lambda: Session())
    return protocol


def _manifest(
    run_id: str = "run-" + "1" * 32,
    *,
    wall_ms: int = 30_000,
    max_tool_calls: int = 4,
    max_tool_bytes: int = 4096,
    max_input_tokens: int = 1000,
) -> ObjectiveRunManifest:
    revision, clean = derive_source_state(SOURCE_ROOT)
    assert clean
    budgets = RunBudgets(
        wall_ms=wall_ms,
        max_input_tokens=max_input_tokens,
        max_output_tokens=1000,
        max_tool_calls=max_tool_calls,
        max_tool_bytes=max_tool_bytes,
        max_cost_microusd=1000,
        max_concurrency=1,
    )
    fields = {
        "provider": "offline",
        "model": "scripted",
        "integration": "offline_scripted",
        "prompt_sha256": _digest(PROMPT),
        "prompt_bundle_sha256": _digest(PROMPT_BUNDLE),
        "tool_registry_sha256": "sha256:" + DEFAULT_TOOL_REGISTRY.sha256,
        "redaction_policy_sha256": _digest(b"structural-redaction-v1"),
    }
    return ObjectiveRunManifest(
        schema_version="rabbit-objective-manifest/v1",
        run_id=run_id,
        source_revision=revision,
        source_tree_clean=clean,
        workload_id="offline-exact-evidence-smoke",
        workload_sha256=_digest(WORKLOAD),
        **fields,
        session_bundle_sha256=session_bundle_sha256(**fields, budgets=budgets),
        evaluator_contract="exact-evidence-v1",
        budgets=budgets,
    )


def _build_real_run(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    *,
    expected: bytes,
    elapsed_ms: int = 12,
    complete_after_snapshot: bool = False,
) -> tuple[Path, RedactedObjectiveTrace, str]:
    root.mkdir(parents=True, exist_ok=True)
    run_dir = root / "run"
    manifest = _manifest()
    forbidden = (b"SUPERSECRET-CANARY", expected)
    manifest_digest = write_manifest(
        run_dir, manifest, source_root=SOURCE_ROOT, forbidden_literals=forbidden,
    )
    assert (run_dir / "manifest.json").exists()  # persisted before Project/execution creation

    created = server.post(
        "/projects",
        headers={"Idempotency-Key": "objective-project"},
        json={"title": "objective", "origin": "origin", "goal": "finish"},
    )
    assert created.status_code == 201, created.text
    project_id = created.json()["project"]["id"]
    goal_id = created.json()["goals"][0]["id"]
    step = server.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": "produce exact evidence", "creator": "planner"},
    )
    assert step.status_code == 201, step.text
    step_id = step.json()["id"]
    claim = server.post(
        f"/projects/{project_id}/steps/{step_id}/claim",
        headers={"Idempotency-Key": "objective-execute"},
        json={"worker": "executor"},
    )
    assert claim.status_code == 200, claim.text
    identity = ExecuteIdentity.from_headers(claim.headers)
    finish_headers: dict[str, str] = {}
    protocol = _protocol(server, monkeypatch, finish_headers)
    context = ExecutionToolContext(
        project_id=project_id,
        step_id=step_id,
        identity=identity,
        deadline_monotonic=time.monotonic() + manifest.budgets.wall_ms / 1000,
        max_calls=4,
        max_artifact_bytes=4096,
        max_result_bytes=4096,
    )
    dispatcher = ToolDispatcher(protocol, context, ToolRecoveryStore(root / "tool-recovery.db"))
    publish_id = rabbit_call_id(identity.execution_id, "pi_" + "1" * 64)
    finish_id = rabbit_call_id(identity.execution_id, "pi_" + "2" * 64)
    actual = b"objective exact evidence\x00\xff"
    published = dispatcher.invoke(ToolCall(
        publish_id,
        "publish_observation",
        ObservationDraft(
            "structural evidence",
            ArtifactDraft(actual, "tool_output", "application/octet-stream", "none"),
        ),
    ))
    assert published.status == "success" and published.artifact and published.fact
    finished = dispatcher.invoke(ToolCall(
        finish_id, "finish_step", FinishStepDraft(published.fact.fact_id)
    ))
    assert finished.status == "success" and finished.step

    decision = server.post(
        f"/projects/{project_id}/decisions/claim",
        headers={"Idempotency-Key": "objective-next-decision"},
        json={"worker": "planner", "trigger": "event"},
    )
    assert decision.status_code == 200, decision.text
    decision_identity = DecisionIdentity.from_headers(decision.headers)
    snapshot = protocol.get_decision_snapshot(project_id, decision_identity)
    assert hashlib.sha256(snapshot).hexdigest() == decision_identity.snapshot_sha256
    recorded_finish = requests.structures.CaseInsensitiveDict(finish_headers)
    assert recorded_finish["X-Rabbit-Execution-Id"] == identity.execution_id
    artifact_response = server.get(
        f"/projects/{project_id}/artifacts/{published.artifact.artifact_id}/content"
    )
    assert artifact_response.status_code == 200 and artifact_response.content == actual

    trace = RedactedObjectiveTrace(
        schema_version="rabbit-objective-trace/v1",
        run_id=manifest.run_id,
        manifest_sha256=manifest_digest,
        elapsed_ms=elapsed_ms,
        timed_out=False,
        usage=UsageRecord(tool_call_count=2, tool_bytes=len(actual), observed_max_concurrency=1),
        linkage=EvidenceLink(
            project_id=project_id,
            step_id=step_id,
            execution_id=identity.execution_id,
            artifact_id=published.artifact.artifact_id,
            artifact_byte_length=len(actual),
            artifact_sha256=_digest(actual),
            fact_id=published.fact.fact_id,
            outcome_fact_id=published.fact.fact_id,
            finish_project_epoch=int(recorded_finish["X-Rabbit-Project-Epoch"]),
            finish_knowledge_revision=int(recorded_finish["X-Rabbit-Knowledge-Revision"]),
            finish_planning_revision=int(recorded_finish["X-Rabbit-Planning-Revision"]),
            finish_event_seq=int(recorded_finish["X-Rabbit-Event-Seq"]),
            next_decision_execution_id=decision_identity.execution_id,
            next_decision_project_epoch=decision_identity.project_epoch,
            next_decision_generation=decision_identity.generation,
            next_decision_knowledge_revision=decision_identity.knowledge_revision,
            next_decision_planning_revision=decision_identity.planning_revision,
            next_decision_event_seq=decision_identity.event_seq,
            next_snapshot_sha256=_digest(snapshot),
        ),
        managed_calls=(
            ManagedCallRecord(
                ordinal=1,
                call_id=publish_id,
                tool_name="publish_observation",
                status="success",
                charged_bytes=len(actual),
                artifact_id=published.artifact.artifact_id,
                fact_id=published.fact.fact_id,
            ),
            ManagedCallRecord(
                ordinal=2,
                call_id=finish_id,
                tool_name="finish_step",
                status="success",
                charged_bytes=0,
                step_id=step_id,
                outcome_fact_id=published.fact.fact_id,
            ),
        ),
    )
    trace_digest = write_trace(run_dir, trace, forbidden_literals=forbidden)
    write_private_evidence(
        run_dir,
        actual=actual,
        expected=expected,
        snapshot=snapshot,
        manifest_sha256=manifest_digest,
        trace_sha256=trace_digest,
    )
    if complete_after_snapshot:
        completed = server.post(
            f"/projects/{project_id}/goals/{goal_id}/complete",
            json={"from": [published.fact.fact_id], "description": "Rabbit says complete", "worker": "planner"},
        )
        assert completed.status_code == 200, completed.text
        assert server.get(f"/projects/{project_id}").json()["project"]["status"] == "completed"
    protocol.close()
    return run_dir, trace, project_id


def test_real_fastapi_exact_evidence_accepted_and_descriptor_subprocess_is_deterministic(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    expected = b"objective exact evidence\x00\xff"
    run_dir, trace, _project_id = _build_real_run(server, monkeypatch, tmp_path, expected=expected)

    pins = _run_pins(run_dir)
    first = run_evaluator_subprocess(
        run_dir.resolve(), (tmp_path / "result-a" / "result.json").resolve(), **pins,
    )
    second = run_evaluator_subprocess(
        run_dir.resolve(), (tmp_path / "result-b" / "result.json").resolve(), **pins,
    )

    assert first.verdict == "accepted" and first.solved and first.linkage_verified, first.reason_code
    assert first.usage.provider_input_tokens is None and first.usage.provider_cost_microusd is None
    assert [call.tool_name for call in trace.managed_calls] == ["publish_observation", "finish_step"]
    for forbidden_field, value in (
        ("project_status", "completed"),
        ("assistant_prose", "I solved it"),
        ("expected_sha256", _digest(expected)),
    ):
        with pytest.raises(ValueError):
            RedactedObjectiveTrace.model_validate(
                trace.model_dump() | {forbidden_field: value}
            )
    assert (tmp_path / "result-a" / "result.json").read_bytes() == (
        tmp_path / "result-b" / "result.json"
    ).read_bytes()
    public = b"".join((run_dir / name).read_bytes() for name in ("manifest.json", "trace.json"))
    public += (tmp_path / "result-a" / "result.json").read_bytes()
    assert expected not in public and b"SUPERSECRET-CANARY" not in public
    assert b"description" not in (run_dir / "trace.json").read_bytes()


def test_false_rabbit_completion_cannot_override_rejected_oracle(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, project_id = _build_real_run(
        server,
        monkeypatch,
        tmp_path,
        expected=b"different private oracle",
        complete_after_snapshot=True,
    )
    assert server.get(f"/projects/{project_id}").json()["project"]["status"] == "completed"

    result = run_evaluator_subprocess(
        run_dir.resolve(), (tmp_path / "rejected" / "result.json").resolve(),
        **_run_pins(run_dir),
    )
    assert result.verdict == "rejected" and not result.solved
    assert result.reason_code == "evidence_mismatch" and result.linkage_verified


def test_budget_excess_is_censored_with_null_provider_usage(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    expected = b"objective exact evidence\x00\xff"
    run_dir, _trace, _project_id = _build_real_run(
        server, monkeypatch, tmp_path, expected=expected, elapsed_ms=30_000
    )
    result = evaluate_run(run_dir)
    assert result.verdict == "censored" and result.reason_code == "wall_budget_exceeded"
    assert result.usage.provider_input_tokens is None


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"a":1}',
        b'{"a": 1}',
        b'{"a":1}\n',
        b'{"a":1.0}',
        b'{"a":NaN}',
        b'{"a":9007199254740992}',
        b'{"a":' + b'[' * 65 + b'0' + b']' * 65 + b'}',
    ],
)
def test_strict_parser_rejects_ambiguous_noncanonical_unsafe_or_deep_json(raw: bytes) -> None:
    with pytest.raises(ValueError):
        strict_json_object(raw, maximum_bytes=4096)


def test_parser_rejects_oversized_input_before_decoding() -> None:
    with pytest.raises(ValueError, match="oversized"):
        strict_json_object(b'{"a":1}', maximum_bytes=6)


def test_strict_models_reject_bool_as_int_and_public_extra_fields() -> None:
    manifest = _manifest().model_dump(mode="json")
    manifest["budgets"]["wall_ms"] = True
    with pytest.raises(ValueError):
        ObjectiveRunManifest.model_validate(manifest)
    manifest = _manifest().model_dump(mode="json")
    manifest["expected_sha256"] = _digest(b"oracle")
    with pytest.raises(ValueError):
        ObjectiveRunManifest.model_validate(manifest)


def _clone_run(source: Path, destination: Path) -> Path:
    shutil.copytree(source, destination)
    os.chmod(destination, 0o700)
    os.chmod(destination / "evidence", 0o700)
    return destination


@pytest.mark.parametrize(
    "relative",
    ["evidence/actual.bin", "evidence/expected.bin", "evidence/snapshot.json", "trace.json", "evidence/bundle.json"],
)
def test_one_byte_tamper_never_accepts(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    relative: str,
) -> None:
    source, _trace, _project_id = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / "tampered")
    target = run_dir / relative
    os.chmod(target, 0o600)
    raw = bytearray(target.read_bytes())
    raw[len(raw) // 2] ^= 1
    target.write_bytes(raw)
    os.chmod(target, 0o400)

    result = evaluate_run(run_dir)
    assert result.verdict == "invalid" and not result.solved


@pytest.mark.skipif(os.name != "posix", reason="POSIX descriptor and link boundary")
@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo"])
def test_unsafe_private_file_boundary_fails_without_reading_special_file(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kind: str,
) -> None:
    source, _trace, _project_id = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / kind)
    evidence = run_dir / "evidence"
    target = evidence / "expected.bin"
    target.unlink()
    if kind == "symlink":
        target.symlink_to("actual.bin")
    elif kind == "hardlink":
        os.link(evidence / "actual.bin", target)
    else:
        os.mkfifo(target)
    with pytest.raises((OSError, ValueError)):
        evaluate_run(run_dir)


def test_run_path_spoof_is_ignored_and_existing_output_is_fatal(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, _project_id = _build_real_run(
        server, monkeypatch, tmp_path, expected=b"objective exact evidence\x00\xff"
    )
    (run_dir / "result.json").write_bytes(b'{"spoof":true}')
    output = (tmp_path / "outside" / "result.json").resolve()
    pins = _run_pins(run_dir)
    result = run_evaluator_subprocess(run_dir.resolve(), output, **pins)
    assert result.verdict == "accepted" and output.read_bytes() != (run_dir / "result.json").read_bytes()
    with pytest.raises(FileExistsError):
        run_evaluator_subprocess(run_dir.resolve(), output, **pins)


def test_partial_child_output_is_never_promoted(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, _project_id = _build_real_run(
        server, monkeypatch, tmp_path, expected=b"objective exact evidence\x00\xff"
    )

    def partial(_command, **kwargs):
        os.write(kwargs["pass_fds"][0], b"{")
        return subprocess.CompletedProcess(_command, 0, b"", b"")

    monkeypatch.setattr("cairn.objective_evaluator.subprocess.run", partial)
    output = (tmp_path / "partial" / "result.json").resolve()
    with pytest.raises(ValueError):
        run_evaluator_subprocess(run_dir.resolve(), output, **_run_pins(run_dir))
    assert not output.exists()
