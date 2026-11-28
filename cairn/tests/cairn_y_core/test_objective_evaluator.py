from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import time

from fastapi.testclient import TestClient
import pytest
import requests
import rfc8785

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
    elapsed_ms: int | None = None,
    complete_after_snapshot: bool = False,
    manifest: ObjectiveRunManifest | None = None,
) -> tuple[Path, RedactedObjectiveTrace, str, dict[str, str]]:
    root.mkdir(parents=True, exist_ok=True)
    run_dir = root / "run"
    manifest = manifest or _manifest()
    forbidden = (b"SUPERSECRET-CANARY", expected)
    manifest_digest = write_manifest(
        run_dir, manifest, source_root=SOURCE_ROOT, forbidden_literals=forbidden,
    )
    assert (run_dir / "manifest.json").exists()  # persisted before Project/execution creation
    run_started = time.monotonic()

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
        deadline_monotonic=run_started + manifest.budgets.wall_ms / 1000,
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
        elapsed_ms=(
            elapsed_ms
            if elapsed_ms is not None
            else int((time.monotonic() - run_started) * 1000)
        ),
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
    bundle_digest = write_private_evidence(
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
    return run_dir, trace, project_id, {
        "expected_manifest_sha256": manifest_digest,
        "expected_trace_sha256": trace_digest,
        "expected_evidence_bundle_sha256": bundle_digest,
    }


def test_real_fastapi_exact_evidence_accepted_and_descriptor_subprocess_is_deterministic(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    expected = b"objective exact evidence\x00\xff"
    run_dir, trace, _project_id, pins = _build_real_run(
        server, monkeypatch, tmp_path, expected=expected,
    )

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
    assert stat.S_IMODE((tmp_path / "result-a").stat().st_mode) == 0o700
    assert stat.S_IMODE((tmp_path / "result-a" / "result.json").stat().st_mode) == 0o600
    public = b"".join((run_dir / name).read_bytes() for name in ("manifest.json", "trace.json"))
    public += (tmp_path / "result-a" / "result.json").read_bytes()
    assert expected not in public and b"SUPERSECRET-CANARY" not in public
    assert b"description" not in (run_dir / "trace.json").read_bytes()


def test_false_rabbit_completion_cannot_override_rejected_oracle(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, project_id, pins = _build_real_run(
        server,
        monkeypatch,
        tmp_path,
        expected=b"different private oracle",
        complete_after_snapshot=True,
    )
    assert server.get(f"/projects/{project_id}").json()["project"]["status"] == "completed"

    result = run_evaluator_subprocess(
        run_dir.resolve(), (tmp_path / "rejected" / "result.json").resolve(), **pins,
    )
    assert result.verdict == "rejected" and not result.solved
    assert result.reason_code == "evidence_mismatch" and result.linkage_verified


def test_budget_excess_is_censored_with_null_provider_usage(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    expected = b"objective exact evidence\x00\xff"
    run_dir, _trace, _project_id, _pins = _build_real_run(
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


def test_manifest_writer_verifies_candidate_head_and_session_bundle(tmp_path: Path) -> None:
    manifest = _manifest()
    revision, clean = derive_source_state(SOURCE_ROOT)
    assert clean and manifest.source_revision == revision
    wrong_revision = manifest.model_copy(update={"source_revision": "0" * 40})
    with pytest.raises(ValueError, match="source state"):
        write_manifest(
            (tmp_path / "wrong").resolve(), wrong_revision,
            source_root=SOURCE_ROOT, forbidden_literals=(),
        )
    wrong_session = manifest.model_dump(mode="json")
    wrong_session["session_bundle_sha256"] = "sha256:" + "0" * 64
    with pytest.raises(ValueError, match="session bundle"):
        ObjectiveRunManifest.model_validate(wrong_session, strict=True)


def test_manifest_writer_rejects_nonignored_untracked_worktree_input(tmp_path: Path) -> None:
    source_root = (tmp_path / "source").resolve()
    source_root.mkdir()
    (source_root / ".gitignore").write_text(".venv/\n")
    (source_root / "tracked.txt").write_text("tracked\n")
    for command in (
        ("git", "init", "-q"),
        ("git", "config", "user.name", "Objective Test"),
        ("git", "config", "user.email", "objective@example.invalid"),
        ("git", "add", ".gitignore", "tracked.txt"),
        ("git", "commit", "-qm", "fixture"),
    ):
        subprocess.run(command, cwd=source_root, check=True)

    ignored = source_root / ".venv"
    ignored.mkdir()
    (ignored / "cache").write_text("ignored\n")
    revision, clean = derive_source_state(source_root)
    assert clean

    prompt = source_root / "untracked-prompt.txt"
    prompt.write_text("runtime input\n")
    assert derive_source_state(source_root) == (revision, False)
    manifest = _manifest().model_copy(update={"source_revision": revision})
    with pytest.raises(ValueError, match="source state"):
        write_manifest(
            (tmp_path / "run").resolve(), manifest,
            source_root=source_root, forbidden_literals=(),
        )
    assert not (tmp_path / "run").exists()


def _clone_run(source: Path, destination: Path) -> Path:
    shutil.copytree(source, destination)
    os.chmod(destination, 0o700)
    return destination


def _reseal_run(
    run_dir: Path,
    *,
    mutate_manifest=None,
    mutate_trace=None,
    mutate_snapshot=None,
) -> None:
    evidence = run_dir / "evidence"
    os.chmod(evidence, 0o700)
    manifest_value = json.loads((run_dir / "manifest.json").read_bytes())
    trace_value = json.loads((run_dir / "trace.json").read_bytes())
    snapshot_value = json.loads((evidence / "snapshot.json").read_bytes())
    if mutate_manifest:
        mutate_manifest(manifest_value)
        budgets = RunBudgets.model_validate(manifest_value["budgets"], strict=True)
        manifest_value["session_bundle_sha256"] = session_bundle_sha256(
            provider=manifest_value["provider"],
            model=manifest_value["model"],
            integration=manifest_value["integration"],
            prompt_sha256=manifest_value["prompt_sha256"],
            prompt_bundle_sha256=manifest_value["prompt_bundle_sha256"],
            tool_registry_sha256=manifest_value["tool_registry_sha256"],
            redaction_policy_sha256=manifest_value["redaction_policy_sha256"],
            budgets=budgets,
        )
    if mutate_snapshot:
        mutate_snapshot(snapshot_value)
    snapshot_raw = rfc8785.dumps(snapshot_value)
    trace_value["manifest_sha256"] = _digest(rfc8785.dumps(manifest_value))
    trace_value["linkage"]["next_snapshot_sha256"] = _digest(snapshot_raw)
    if mutate_trace:
        mutate_trace(trace_value)
    manifest_raw = canonical_bytes(ObjectiveRunManifest.model_validate(manifest_value, strict=True))
    trace_value["managed_calls"] = tuple(trace_value["managed_calls"])
    trace_raw = canonical_bytes(RedactedObjectiveTrace.model_validate(trace_value, strict=True))
    for path, raw in (
        (run_dir / "manifest.json", manifest_raw),
        (run_dir / "trace.json", trace_raw),
        (evidence / "snapshot.json", snapshot_raw),
    ):
        os.chmod(path, 0o600)
        path.write_bytes(raw)
        os.chmod(path, 0o400)
    bundle_value = json.loads((evidence / "bundle.json").read_bytes())
    bundle_value["manifest_sha256"] = _digest(manifest_raw)
    bundle_value["trace_sha256"] = _digest(trace_raw)
    file_values = {
        "actual.bin": (evidence / "actual.bin").read_bytes(),
        "expected.bin": (evidence / "expected.bin").read_bytes(),
        "snapshot.json": snapshot_raw,
    }
    for record in bundle_value["files"]:
        raw = file_values[record["filename"]]
        record["byte_length"] = len(raw)
        record["sha256"] = _digest(raw)
    bundle_path = evidence / "bundle.json"
    os.chmod(bundle_path, 0o600)
    bundle_path.write_bytes(rfc8785.dumps(bundle_value))
    os.chmod(bundle_path, 0o400)
    os.chmod(evidence, 0o500)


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
    source, _trace, _project_id, _pins = _build_real_run(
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
    source, _trace, _project_id, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / kind)
    evidence = run_dir / "evidence"
    os.chmod(evidence, 0o700)
    target = evidence / "expected.bin"
    target.unlink()
    if kind == "symlink":
        target.symlink_to("actual.bin")
    elif kind == "hardlink":
        os.link(evidence / "actual.bin", target)
    else:
        os.mkfifo(target)
    os.chmod(evidence, 0o500)
    with pytest.raises((OSError, ValueError)):
        evaluate_run(run_dir)
    os.chmod(evidence, 0o700)


def test_run_path_spoof_is_ignored_and_existing_output_is_fatal(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, _project_id, _pins = _build_real_run(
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
    run_dir, _trace, _project_id, _pins = _build_real_run(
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


def test_derived_tool_budgets_censor_with_null_usage(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, _, _pins = _build_real_run(
        server,
        monkeypatch,
        tmp_path,
        expected=b"objective exact evidence\x00\xff",
        manifest=_manifest(max_tool_calls=1, max_tool_bytes=0),
    )
    _reseal_run(
        run_dir,
        mutate_trace=lambda value: value["usage"].update(
            {"tool_call_count": None, "tool_bytes": None}
        ),
    )
    result = evaluate_run(run_dir)
    assert result.verdict == "censored"
    assert result.reason_code == "tool_byte_budget_exceeded"
    assert not result.budget_observation_complete


def test_null_usage_call_count_alone_enforces_tool_call_cap(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    run_dir, _trace, _, _pins = _build_real_run(
        server,
        monkeypatch,
        tmp_path,
        expected=b"objective exact evidence\x00\xff",
        manifest=_manifest(max_tool_calls=1, max_tool_bytes=4096),
    )
    _reseal_run(
        run_dir,
        mutate_trace=lambda value: value["usage"].update(
            {"tool_call_count": None, "tool_bytes": None}
        ),
    )
    result = evaluate_run(run_dir)
    assert result.verdict == "censored"
    assert result.reason_code == "tool_call_budget_exceeded"
    assert not result.budget_observation_complete


def test_successful_read_requires_artifact_id() -> None:
    with pytest.raises(ValueError, match="successful read"):
        ManagedCallRecord(
            ordinal=1,
            call_id="pi1-" + "0" * 64,
            tool_name="read_artifact",
            status="success",
            charged_bytes=0,
        )


def test_trace_rejects_telemetry_that_disagrees_with_derived_charges() -> None:
    usage = UsageRecord(tool_call_count=2, tool_bytes=0)
    with pytest.raises(ValueError, match="tool_bytes"):
        RedactedObjectiveTrace(
            schema_version="rabbit-objective-trace/v1",
            run_id="run-" + "1" * 32,
            manifest_sha256="sha256:" + "0" * 64,
            elapsed_ms=0,
            timed_out=False,
            usage=usage,
            linkage=EvidenceLink(
                project_id="p", step_id="s",
                execution_id="00000000-0000-4000-8000-000000000001",
                artifact_id="art_" + "0" * 32, artifact_byte_length=1,
                artifact_sha256="sha256:" + "0" * 64,
                fact_id="f001", outcome_fact_id="f001",
                finish_project_epoch=0, finish_knowledge_revision=1,
                finish_planning_revision=1, finish_event_seq=1,
                next_decision_execution_id="00000000-0000-4000-8000-000000000002",
                next_decision_project_epoch=0, next_decision_generation=1,
                next_decision_knowledge_revision=1, next_decision_planning_revision=1,
                next_decision_event_seq=2, next_snapshot_sha256="sha256:" + "0" * 64,
            ),
            managed_calls=(
                ManagedCallRecord(
                    ordinal=1, call_id="pi1-" + "0" * 64,
                    tool_name="publish_observation", status="success", charged_bytes=1,
                    artifact_id="art_" + "0" * 32, fact_id="f001",
                ),
                ManagedCallRecord(
                    ordinal=2, call_id="pi1-" + "1" * 64,
                    tool_name="finish_step", status="success", charged_bytes=0,
                    step_id="s", outcome_fact_id="f001",
                ),
            ),
        )


@pytest.mark.parametrize("mutation", ["extra", "default_omission"])
def test_snapshot_must_be_exact_project_detail_projection(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    mutation: str,
) -> None:
    source, _trace, _, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / mutation)

    def mutate(snapshot):
        if mutation == "extra":
            snapshot["steps"][0]["ignored_extra"] = "coherently sealed"
        else:
            snapshot["project"].pop("project_epoch")

    _reseal_run(run_dir, mutate_snapshot=mutate)
    result = evaluate_run(run_dir)
    assert result.verdict == "invalid" and result.reason_code == "structural_linkage_invalid"


@pytest.mark.parametrize(
    "mutation",
    ["horizon", "post_finish", "selected_read_zero_charge", "uncertain", "multi_artifact"],
)
def test_coherently_rebuilt_false_managed_chain_is_invalid(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    mutation: str,
) -> None:
    source, _trace, _, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / mutation)

    def mutate_trace(value):
        if mutation == "horizon":
            value["linkage"]["next_decision_event_seq"] += 1
        elif mutation == "post_finish":
            artifact_bytes = value["linkage"]["artifact_byte_length"]
            value["managed_calls"].append({
                "ordinal": 3,
                "call_id": "pi1-" + "3" * 64,
                "tool_name": "read_artifact",
                "status": "success",
                "charged_bytes": artifact_bytes,
                "artifact_id": value["linkage"]["artifact_id"],
                "fact_id": None,
                "step_id": None,
                "outcome_fact_id": None,
            })
            value["usage"]["tool_call_count"] = 3
            value["usage"]["tool_bytes"] += artifact_bytes
        elif mutation == "selected_read_zero_charge":
            value["managed_calls"][1]["ordinal"] = 3
            value["managed_calls"].insert(1, {
                "ordinal": 2,
                "call_id": "pi1-" + "5" * 64,
                "tool_name": "read_artifact",
                "status": "success",
                "charged_bytes": 0,
                "artifact_id": value["linkage"]["artifact_id"],
                "fact_id": None,
                "step_id": None,
                "outcome_fact_id": None,
            })
            value["usage"]["tool_call_count"] = 3
        elif mutation == "uncertain":
            for record in value["managed_calls"]:
                record["ordinal"] += 1
            value["managed_calls"].insert(0, {
                "ordinal": 1,
                "call_id": "pi1-" + "4" * 64,
                "tool_name": "publish_observation",
                "status": "uncertain",
                "charged_bytes": 0,
                "artifact_id": None,
                "fact_id": None,
                "step_id": None,
                "outcome_fact_id": None,
            })
            value["usage"]["tool_call_count"] = 3

    def mutate_snapshot(value):
        if mutation == "multi_artifact":
            linked = next(fact for fact in value["facts"] if fact["producer_execution_id"])
            linked["artifact_ids"].append("art_" + "f" * 32)

    _reseal_run(
        run_dir,
        mutate_trace=mutate_trace,
        mutate_snapshot=mutate_snapshot,
    )
    result = evaluate_run(run_dir)
    assert result.verdict == "invalid" and result.reason_code == "structural_linkage_invalid"


def test_selected_artifact_read_refusal_with_zero_charge_remains_truthful(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    source, _trace, _, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    run_dir = _clone_run(source, tmp_path / "refused-read")

    def add_refused_read(value):
        value["managed_calls"][1]["ordinal"] = 3
        value["managed_calls"].insert(1, {
            "ordinal": 2,
            "call_id": "pi1-" + "6" * 64,
            "tool_name": "read_artifact",
            "status": "refusal",
            "charged_bytes": 0,
            "artifact_id": value["linkage"]["artifact_id"],
            "fact_id": None,
            "step_id": None,
            "outcome_fact_id": None,
        })
        value["usage"]["tool_call_count"] = 3

    _reseal_run(run_dir, mutate_trace=add_refused_read)

    result = evaluate_run(run_dir)
    assert result.verdict == "accepted" and result.reason_code == "evidence_match"


def test_wall_cutoff_and_known_cache_input_lower_bound_are_censored(
    server: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    source, _trace, _, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    wall = _clone_run(source, tmp_path / "wall")
    _reseal_run(wall, mutate_trace=lambda value: value.update({"elapsed_ms": 30_000, "timed_out": False}))
    wall_result = evaluate_run(wall)
    assert wall_result.reason_code == "wall_budget_exceeded" and wall_result.timed_out

    cache = _clone_run(source, tmp_path / "cache")
    _reseal_run(
        cache,
        mutate_manifest=lambda value: value["budgets"].update({"max_input_tokens": 5}),
        mutate_trace=lambda value: value["usage"].update({
            "provider_input_tokens": None, "provider_cache_input_tokens": 6,
        }),
    )
    cache_result = evaluate_run(cache)
    assert cache_result.reason_code == "input_token_budget_exceeded"
    assert not cache_result.budget_observation_complete


def test_subprocess_rejects_coherent_input_replacement_before_spawn(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    run_dir, _trace, _, pins = _build_real_run(
        server, monkeypatch, tmp_path, expected=b"objective exact evidence\x00\xff"
    )
    def change_elapsed(value):
        value["elapsed_ms"] += 1

    _reseal_run(run_dir, mutate_trace=change_elapsed)
    monkeypatch.setattr(
        "cairn.objective_evaluator.subprocess.run",
        lambda *_args, **_kwargs: pytest.fail("child must not spawn after pin mismatch"),
    )
    with pytest.raises(ValueError, match="retained"):
        run_evaluator_subprocess(
            run_dir, (tmp_path / "result" / "result.json").resolve(), **pins,
        )


def test_filesystem_modes_entries_and_path_aliases_are_rejected(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    source, _trace, _, _pins = _build_real_run(
        server, monkeypatch, tmp_path / "source", expected=b"objective exact evidence\x00\xff"
    )
    unexpected = _clone_run(source, tmp_path / "unexpected")
    evidence = unexpected / "evidence"
    os.chmod(evidence, 0o700)
    (evidence / "extra").write_bytes(b"")
    os.chmod(evidence / "extra", 0o400)
    os.chmod(evidence, 0o500)
    with pytest.raises(ValueError, match="unexpected entries"):
        evaluate_run(unexpected)

    wrong_mode = _clone_run(source, tmp_path / "wrong-mode")
    os.chmod(wrong_mode / "manifest.json", 0o600)
    with pytest.raises(ValueError, match="owner, mode"):
        evaluate_run(wrong_mode)

    alias = tmp_path / "run-alias"
    alias.symlink_to(source, target_is_directory=True)
    with pytest.raises(ValueError, match="canonical"):
        evaluate_run(alias)
    noncanonical_output = tmp_path / "out" / ".." / "other" / "result.json"
    with pytest.raises(ValueError, match="canonical"):
        run_evaluator_subprocess(source, noncanonical_output, **_run_pins(source))
    with pytest.raises(ValueError, match="disjoint"):
        run_evaluator_subprocess(
            source, source / "nested" / "result.json", **_run_pins(source),
        )


@pytest.mark.skipif(os.name != "posix", reason="POSIX descriptor and link boundary")
def test_staging_path_substitution_never_promotes_replacement(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    run_dir, _trace, _, pins = _build_real_run(
        server, monkeypatch, tmp_path / "fixture", expected=b"objective exact evidence\x00\xff"
    )
    output = tmp_path / "substituted-result" / "result.json"
    held_name = ".held-original-stage"
    original_link = os.link
    promotion_attempted = False

    def replace_staging_then_link(source, destination, *args, **kwargs):
        nonlocal promotion_attempted
        if (
            isinstance(source, str)
            and source.startswith(".result.")
            and destination == "result.json"
            and kwargs.get("src_dir_fd") == kwargs.get("dst_dir_fd")
        ):
            promotion_attempted = True
            directory_fd = kwargs["src_dir_fd"]
            os.rename(source, held_name, src_dir_fd=directory_fd, dst_dir_fd=directory_fd)
            replacement_fd = os.open(
                source, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory_fd,
            )
            try:
                os.write(replacement_fd, b'{"hostile":"replacement"}')
            finally:
                os.close(replacement_fd)
        return original_link(source, destination, *args, **kwargs)

    monkeypatch.setattr("cairn.objective_evaluator.os.link", replace_staging_then_link)
    with pytest.raises(ValueError, match="held staging inode"):
        run_evaluator_subprocess(run_dir, output, **pins)

    assert promotion_attempted
    assert (output.parent / held_name).is_file()
    assert not output.exists()


def test_result_directory_replacement_and_post_link_fsync_failure_do_not_publish(
    server: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    run_dir, _trace, _, pins = _build_real_run(
        server, monkeypatch, tmp_path / "fixture", expected=b"objective exact evidence\x00\xff"
    )
    original_run = subprocess.run
    result_dir = tmp_path / "race-result"

    def replace_directory(command, **kwargs):
        completed = original_run(command, **kwargs)
        result_dir.rename(tmp_path / "detached-result")
        result_dir.mkdir(mode=0o700)
        return completed

    monkeypatch.setattr("cairn.objective_evaluator.subprocess.run", replace_directory)
    output = result_dir / "result.json"
    with pytest.raises(ValueError, match="path changed"):
        run_evaluator_subprocess(run_dir, output, **pins)
    assert not output.exists()

    monkeypatch.setattr("cairn.objective_evaluator.subprocess.run", original_run)
    durable_dir = tmp_path / "durable-result"
    durable_output = durable_dir / "result.json"
    original_fsync = os.fsync

    def fail_result_dir_fsync(fd):
        if durable_output.exists() and stat.S_ISDIR(os.fstat(fd).st_mode):
            raise OSError("simulated result directory fsync failure")
        return original_fsync(fd)

    monkeypatch.setattr("cairn.objective_evaluator.os.fsync", fail_result_dir_fsync)
    with pytest.raises(OSError, match="simulated"):
        run_evaluator_subprocess(run_dir, durable_output, **pins)
    assert not durable_output.exists()
