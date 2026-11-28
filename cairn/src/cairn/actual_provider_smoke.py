"""Opt-in structural smoke through the real Pi provider adapter.

This module is intentionally not exported or wired into normal dispatch.  Its
public files contain only evaluator inputs and an allowlisted status summary;
all effect authority and raw model traffic remain in a fresh private capsule.
"""

from __future__ import annotations

import argparse
from contextlib import closing, suppress
from dataclasses import dataclass
import hashlib
import math
import os
from pathlib import Path
import secrets
import selectors
import shutil
import stat
import subprocess
import time
from typing import Sequence

from fastapi.testclient import TestClient
import requests
import rfc8785

from cairn.dispatcher.config import WorkerConfig
from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionClaim,
    DecisionIdentity,
    ExecuteIdentity,
    validate_execute_command_headers,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.sessions.pi_sdk import PiSdkRunResult, run_pi_sdk_execute
from cairn.dispatcher.tools import (
    ExecutionToolContext,
    FinishStepDraft,
    ObservationDraft,
    ToolCall,
    ToolDispatcher,
    ToolExecutionAudit,
    ToolRecoveryStore,
    ToolResult,
)
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY
from cairn.objective_evaluator import (
    EvidenceLink,
    ManagedCallRecord,
    ObjectiveEvaluationResult,
    ObjectiveRunManifest,
    RedactedObjectiveTrace,
    RunBudgets,
    UsageRecord,
    atomic_create_new,
    derive_source_state,
    run_evaluator_subprocess,
    session_bundle_sha256,
    write_manifest,
    write_private_evidence,
    write_trace,
)
from cairn.server import db
from cairn.server.app import app
from cairn.server.models import ProjectDetail

_EXPECTED = b"R"
_DESCRIPTION = "one-byte structural evidence"
_PROMPT = (
    "Publish exactly one observation described as 'one-byte structural evidence' containing "
    "the single byte base64 Ug== with kind "
    "tool_output, media type application/octet-stream, and redaction none. Then call "
    "finish_step exactly once with the returned Fact ID. Do not read an Artifact. "
    "Assistant prose has no authority."
)
_PROMPT_BUNDLE = rfc8785.dumps({
    "objective": "one-byte-structural-smoke-v1",
    "prompt": _PROMPT,
    "tool_sequence": ["publish_observation", "finish_step"],
})
_WORKLOAD = rfc8785.dumps({"case": "actual-provider-structural-smoke", "version": 1})
_REDACTION_POLICY = b"actual-provider-public-allowlist-v1"
_IJSON_MAX = 2**53 - 1
_FORBIDDEN_FIELDS = (
    b"assistant_prose", b"tool_arguments", b"internal_token", b"db_path",
    b"expected_bytes", b"X-Rabbit-", b"X-Cairn-Internal-Token",
    b"CAIRN_INTERNAL_TOKEN", b"PI_API_KEY",
)
_SUPPORTED_PROVIDER_MODEL = ("openai", "gpt-daybreak-blue-latest")


class SmokePreflightError(ValueError):
    pass


class SmokeCredentialError(RuntimeError):
    pass


class SmokeRunError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ActualProviderSmokeOptions:
    provider: str
    model: str
    budgets: RunBudgets
    source_root: Path
    scratch_root: Path
    run_root: Path
    result_root: Path


@dataclass(frozen=True, slots=True)
class ActualProviderSmokeOutcome:
    status: str
    exit_code: int
    run_id: str | None = None
    verdict: str | None = None


@dataclass(frozen=True, slots=True)
class RecordedToolInvocation:
    call: ToolCall
    result: ToolResult


class RecordingToolDispatcher:
    """Trusted synchronous assertions; call IDs/revisions are rechecked by recovery audit."""

    def __init__(self, inner: ToolDispatcher) -> None:
        self._inner = inner
        self._records: list[RecordedToolInvocation] = []
        self._authority_closed = False

    @property
    def context(self) -> ExecutionToolContext:
        return self._inner.context

    def invoke(self, call: ToolCall) -> ToolResult:
        expected_publish = (
            not self._records
            and call.name == "publish_observation"
            and isinstance(call.arguments, ObservationDraft)
            and call.arguments.description == _DESCRIPTION
            and call.arguments.kind == "observation"
            and call.arguments.source_fact_ids == ()
            and call.arguments.artifact.content == _EXPECTED
            and call.arguments.artifact.kind == "tool_output"
            and call.arguments.artifact.media_type == "application/octet-stream"
            and call.arguments.artifact.redaction == "none"
            and call.arguments.artifact.provenance is None
        )
        first = self._records[0] if len(self._records) == 1 else None
        expected_finish = (
            first is not None
            and first.result.status == "success"
            and first.result.fact is not None
            and call.name == "finish_step"
            and isinstance(call.arguments, FinishStepDraft)
            and call.arguments.outcome_fact_id == first.result.fact.fact_id
        )
        if self._authority_closed or not (expected_publish or expected_finish):
            self._authority_closed = True
            result = ToolResult(call.call_id, call.name, "refusal", "smoke objective refused")
        else:
            result = self._inner.invoke(call)
            if result.status != "success":
                self._authority_closed = True
        self._records.append(RecordedToolInvocation(call, result))
        if len(self._records) >= 2:
            self._authority_closed = True
        return result

    @property
    def records(self) -> tuple[RecordedToolInvocation, ...]:
        return tuple(self._records)


@dataclass(frozen=True, slots=True)
class _Preflight:
    options: ActualProviderSmokeOptions
    revision: str
    credential_executable: str
    adapter_argv: tuple[str, ...] | None


@dataclass(slots=True)
class _SuccessorCapture:
    outcome_fact_id: str | None = None
    identity: DecisionIdentity | None = None
    snapshot: bytes | None = None
    failed: bool = False


def _digest(raw: bytes) -> str:
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def _identifier(value: str, *, model: bool = False) -> bool:
    if not 1 <= len(value) <= (256 if model else 128) or not value.isascii():
        return False
    allowed = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_.:-"
    if model:
        allowed += "/"
    return all(character in allowed for character in value)


def _private_root(path: Path, source_root: Path) -> Path:
    try:
        resolved = path.resolve(strict=True)
        info = resolved.stat()
    except OSError as exc:
        raise SmokePreflightError("unsafe_root") from exc
    if path != resolved or not path.is_absolute():
        raise SmokePreflightError("unsafe_root")
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o700
        or resolved == source_root
        or resolved in source_root.parents
        or source_root in resolved.parents
    ):
        raise SmokePreflightError("unsafe_root")
    return resolved


def _resolve_executable(value: str) -> str:
    resolved = shutil.which(value)
    if resolved is None:
        raise SmokePreflightError("executable_unavailable")
    try:
        path = Path(resolved).resolve(strict=True)
    except OSError as exc:
        raise SmokePreflightError("executable_unavailable") from exc
    if not path.is_file() or not os.access(path, os.X_OK):
        raise SmokePreflightError("executable_unavailable")
    return str(path)


def _preflight(
    options: ActualProviderSmokeOptions,
    *,
    credential_executable: str,
    adapter_argv: Sequence[str] | None,
) -> _Preflight:
    if db._db_path is not None:
        raise SmokePreflightError("database_already_configured")
    if not _identifier(options.provider) or not _identifier(options.model, model=True):
        raise SmokePreflightError("invalid_provider_or_model")
    if (options.provider, options.model) != _SUPPORTED_PROVIDER_MODEL:
        raise SmokePreflightError("unsupported_provider_model")
    budget = options.budgets
    if (
        budget.max_tool_calls != 2
        or budget.max_tool_bytes != 1
        or budget.max_concurrency != 1
        or budget.max_cost_microusd < 1
    ):
        raise SmokePreflightError("invalid_budget")
    source = options.source_root.resolve(strict=True)
    implementation_root = Path(__file__).resolve().parents[3]
    if source != options.source_root or source != implementation_root or not source.is_dir():
        raise SmokePreflightError("invalid_source")
    revision, clean = derive_source_state(source)
    if not clean:
        raise SmokePreflightError("dirty_source")
    roots = tuple(_private_root(path, source) for path in (
        options.scratch_root, options.run_root, options.result_root,
    ))
    for index, left in enumerate(roots):
        left_info = left.stat()
        for right in roots[index + 1:]:
            right_info = right.stat()
            if (
                (left_info.st_dev, left_info.st_ino) == (right_info.st_dev, right_info.st_ino)
                or left in right.parents
                or right in left.parents
            ):
                raise SmokePreflightError("roots_not_disjoint")
    credential = _resolve_executable(credential_executable)
    resolved_adapter: tuple[str, ...] | None = None
    if adapter_argv is None:
        _resolve_executable("node")  # Resolve only. Version/package checks happen after the manifest.
        adapter = Path(__file__).resolve().parents[2] / "pi-sdk" / "adapter.mjs"
        if not adapter.is_file():
            raise SmokePreflightError("adapter_unavailable")
    else:
        if not adapter_argv:
            raise SmokePreflightError("adapter_unavailable")
        resolved_adapter = (_resolve_executable(adapter_argv[0]), *adapter_argv[1:])
    normalized = ActualProviderSmokeOptions(
        provider=options.provider,
        model=options.model,
        budgets=options.budgets,
        source_root=source,
        scratch_root=roots[0],
        run_root=roots[1],
        result_root=roots[2],
    )
    return _Preflight(normalized, revision, credential, resolved_adapter)


def acquire_oauth_bearer(
    *,
    executable: str,
    provider: str,
    model: str,
    wall_ms: int,
    deadline_monotonic: float,
    max_stdout_bytes: int = 16 * 1024,
) -> str:
    if (
        not _identifier(provider)
        or not _identifier(model, model=True)
        or wall_ms < 1
        or max_stdout_bytes < 1
    ):
        raise SmokeCredentialError("credential_refused")
    minutes = math.ceil(wall_ms / 60_000) + 5
    argv = (
        executable, "auth", "print-bearer-token", "--provider", provider,
        "--model", model, "--min-expiry", f"{minutes}m",
    )
    process: subprocess.Popen[bytes] | None = None
    selector: selectors.BaseSelector | None = None
    stdout = None
    output = bytearray()
    eof = False
    returncode: int | None = None
    try:
        process = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            shell=False,
            close_fds=True,
        )
        stdout = process.stdout
        assert stdout is not None
        os.set_blocking(stdout.fileno(), False)
        selector = selectors.DefaultSelector()
        selector.register(stdout, selectors.EVENT_READ)
        while not (eof and returncode is not None):
            remaining = deadline_monotonic - time.monotonic()
            if remaining <= 0:
                raise SmokeCredentialError("credential_timeout")
            for key, _mask in selector.select(min(remaining, 0.1)):
                while True:
                    try:
                        chunk = os.read(key.fd, 4096)
                    except BlockingIOError:
                        break
                    if not chunk:
                        eof = True
                        selector.unregister(stdout)
                        break
                    output.extend(chunk)
                    if len(output) > max_stdout_bytes:
                        raise SmokeCredentialError("credential_oversize")
            returncode = process.poll()
        if time.monotonic() >= deadline_monotonic:
            raise SmokeCredentialError("credential_timeout")
        if len(output) > max_stdout_bytes:
            raise SmokeCredentialError("credential_oversize")
    except OSError as exc:
        raise SmokeCredentialError("credential_unavailable") from exc
    finally:
        if selector is not None:
            selector.close()
        if stdout is not None:
            stdout.close()
        if process is not None and process.poll() is None:
            with suppress(OSError):
                process.kill()
        if process is not None:
            try:
                process.wait(timeout=0.5)
            except (OSError, subprocess.TimeoutExpired):
                pass
    if returncode != 0:
        raise SmokeCredentialError("credential_failed")
    if not output.endswith(b"\n"):
        raise SmokeCredentialError("credential_invalid")
    raw_token = bytes(output[:-1])
    if (
        not raw_token
        or b"\x00" in raw_token
        or any(byte in b" \t\n\r\v\f" for byte in raw_token)
    ):
        raise SmokeCredentialError("credential_invalid")
    try:
        return raw_token.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        raise SmokeCredentialError("credential_invalid") from None


def _manifest(options: ActualProviderSmokeOptions, run_id: str, revision: str) -> ObjectiveRunManifest:
    fields = {
        "provider": options.provider,
        "model": options.model,
        "integration": "pi_sdk",
        "prompt_sha256": _digest(_PROMPT.encode()),
        "prompt_bundle_sha256": _digest(_PROMPT_BUNDLE),
        "tool_registry_sha256": "sha256:" + DEFAULT_TOOL_REGISTRY.sha256,
        "redaction_policy_sha256": _digest(_REDACTION_POLICY),
    }
    return ObjectiveRunManifest(
        schema_version="rabbit-objective-manifest/v1",
        run_id=run_id,
        source_revision=revision,
        source_tree_clean=True,
        workload_id="actual-provider-structural-smoke-v1",
        workload_sha256=_digest(_WORKLOAD),
        **fields,
        session_bundle_sha256=session_bundle_sha256(**fields, budgets=options.budgets),
        evaluator_contract="exact-evidence-v1",
        budgets=options.budgets,
    )


def _new_run_id(options: ActualProviderSmokeOptions) -> str:
    for _attempt in range(16):
        run_id = "run-" + secrets.token_hex(16)
        if not any((root / run_id).exists() for root in (
            options.scratch_root, options.run_root, options.result_root,
        )):
            return run_id
    raise SmokeRunError("run_identity_unavailable")


def _mkdir_private(path: Path) -> None:
    path.mkdir(mode=0o700, parents=False, exist_ok=False)
    if stat.S_IMODE(path.stat().st_mode) != 0o700:
        raise SmokeRunError("private_directory_failed")


def _protocol(server: TestClient, finish_headers: dict[str, str]) -> CairnClient:
    protocol = CairnClient("http://in-process")

    def request(method, path, json, headers, **kwargs):
        if guard := kwargs.get("send_guard"):
            guard()
        response = server.request(method, path, json=json, headers=headers)
        if path.endswith("/finish") and response.status_code < 300:
            finish_headers.clear()
            finish_headers.update(response.headers)
        data = (
            response.json()
            if response.headers.get("content-type", "").startswith("application/json")
            else None
        )
        return ApiResult(response.status_code, data, "", response.headers)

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

        def get(self, url, **kwargs):
            response = server.get(
                url.removeprefix("http://in-process"), headers=kwargs.get("headers"),
            )
            response.iter_content = lambda chunk_size: (
                response.content[index:index + chunk_size]
                for index in range(0, len(response.content), chunk_size)
            )
            response.close = lambda: None
            return response

    protocol._request_json = request  # type: ignore[method-assign]
    protocol._session = lambda: Session()  # type: ignore[method-assign]
    return protocol


def _worker(provider: str, model: str, bearer: str) -> WorkerConfig:
    return WorkerConfig.model_validate({
        "name": "actual-provider-smoke",
        "type": "pi",
        "pi_execute_backend": "sdk",
        "task_types": ["execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_PROVIDER": provider, "PI_MODEL": model, "PI_API_KEY": bearer},
    })


def _usage_record(result: PiSdkRunResult, audit: ToolExecutionAudit) -> UsageRecord:
    counts = dict(result.usage_field_counts)
    turns = result.provider_turn_count
    usage = result.usage or {}
    integral_fields = set(result.usage_integral_fields)

    def integral(name: str) -> int | None:
        value = usage.get(name)
        if (
            counts.get(name, 0) != turns
            or turns == 0
            or name not in integral_fields
            or type(value) is not int
        ):
            return None
        return value if 0 <= value <= _IJSON_MAX else None

    cache_read = integral("cacheRead")
    cache_write = integral("cacheWrite")
    cache = None
    if cache_read is not None and cache_write is not None:
        cache = cache_read + cache_write
        if cache > _IJSON_MAX:
            cache = None
    cost_value = result.cost_microusd_lower_bound
    if (
        counts.get("cost.total", 0) != turns
        or turns == 0
        or cost_value is None
        or not 0 <= cost_value <= _IJSON_MAX
    ):
        cost_value = None
    return UsageRecord(
        provider_input_tokens=integral("input"),
        provider_cache_input_tokens=cache,
        provider_output_tokens=integral("output"),
        provider_cost_microusd=cost_value,
        tool_call_count=audit.charged_calls,
        tool_failure_count=0,
        tool_timeout_count=0,
        tool_bytes=audit.charged_artifact_bytes + audit.charged_result_bytes,
        observed_max_concurrency=None,
    )


def _require_known_usage_within_caps(
    result: PiSdkRunResult, budgets: RunBudgets,
) -> None:
    counts = dict(result.usage_field_counts)
    usage = result.usage or {}
    integral_fields = set(result.usage_integral_fields)

    def known(name: str) -> int | None:
        if counts.get(name, 0) == 0:
            return None
        value = usage.get(name)
        if name not in integral_fields or type(value) is not int or value < 0:
            raise SmokeRunError("provider_usage_invalid")
        return value

    input_parts = [
        value for name in ("input", "cacheRead", "cacheWrite")
        if (value := known(name)) is not None
    ]
    known_input = sum(input_parts)
    output = known("output")
    cost = result.cost_microusd_lower_bound
    if (
        known_input > _IJSON_MAX
        or (output is not None and output > _IJSON_MAX)
        or (cost is not None and cost > _IJSON_MAX)
    ):
        raise SmokeRunError("provider_usage_overflow")
    if (
        (input_parts and known_input > budgets.max_input_tokens)
        or (output is not None and output > budgets.max_output_tokens)
        or (cost is not None and cost > budgets.max_cost_microusd)
    ):
        raise SmokeRunError("provider_usage_budget_exceeded")


def _require_bridge_success(result: PiSdkRunResult, outcome_fact_id: str) -> None:
    if not (
        result.domain_finished
        and result.outcome_fact_id == outcome_fact_id
        and result.agent_settled
        and not result.aborted
        and result.terminal_validated
        and result.terminal_outcome == "domain_finished"
        and result.protocol_eof_clean
        and result.host_error_code is None
        and result.process.returncode == 0
        and result.process.reaped
        and result.process.pipes_drained
        and result.process.processes_remaining is None
        and not result.process.timed_out
        and not result.process.cancelled
        and (result.tool_call_count, result.tool_start_count, result.tool_end_count) == (2, 2, 2)
    ):
        raise SmokeRunError("bridge_not_settled")


def _reconcile(
    *,
    recorder: RecordingToolDispatcher,
    recovery: ToolRecoveryStore,
    context: ExecutionToolContext,
    finish_headers: dict[str, str],
    capture: _SuccessorCapture,
    protocol: CairnClient,
) -> tuple[ToolExecutionAudit, bytes, bytes, EvidenceLink, tuple[ManagedCallRecord, ...]]:
    records = recorder.records
    if len(records) != 2 or [item.call.name for item in records] != [
        "publish_observation", "finish_step",
    ] or any(item.result.status != "success" for item in records):
        raise SmokeRunError("managed_call_mismatch")
    publish, finish = records
    if (
        not isinstance(publish.call.arguments, ObservationDraft)
        or publish.call.arguments.description != _DESCRIPTION
        or publish.call.arguments.kind != "observation"
        or publish.call.arguments.source_fact_ids != ()
        or publish.call.arguments.artifact.content != _EXPECTED
        or publish.call.arguments.artifact.kind != "tool_output"
        or publish.call.arguments.artifact.media_type != "application/octet-stream"
        or publish.call.arguments.artifact.redaction != "none"
        or publish.call.arguments.artifact.provenance is not None
        or not isinstance(finish.call.arguments, FinishStepDraft)
        or publish.result.artifact is None
        or publish.result.fact is None
        or finish.result.step is None
        or finish.result.step.step_id != context.step_id
        or finish.call.arguments.outcome_fact_id != publish.result.fact.fact_id
        or finish.result.step.outcome_fact_id != publish.result.fact.fact_id
        or type(publish.result.artifact.key) is not str
        or not publish.result.artifact.key
        or type(publish.result.fact.key) is not str
        or not publish.result.fact.key
        or type(finish.result.step.key) is not str
        or not finish.result.step.key
        or publish.result.artifact.key != publish.result.artifact_key
        or publish.result.fact.key != publish.result.fact_key
        or finish.result.step.key != finish.result.step_key
    ):
        raise SmokeRunError("managed_result_mismatch")
    audit = recovery.audit_execution(context)
    by_hash = {item.call_hash: item for item in audit.calls}
    publish_audit = by_hash.get(recovery.call_hash(publish.call.call_id))
    finish_audit = by_hash.get(recovery.call_hash(finish.call.call_id))
    if (
        len(audit.calls) != 2
        or (audit.charged_calls, audit.charged_artifact_bytes, audit.charged_result_bytes) != (2, 1, 0)
        or audit.max_calls != 2
        or audit.max_artifact_bytes != 1
        or publish_audit is None
        or publish_audit.tool_name != "publish_observation"
        or publish_audit.artifact_bytes != 1
        or publish_audit.result_bytes is not None
        or publish_audit.stages != (("artifact", "confirmed"), ("fact", "confirmed"))
        or finish_audit is None
        or finish_audit.tool_name != "finish_step"
        or finish_audit.artifact_bytes is not None
        or finish_audit.result_bytes is not None
        or finish_audit.stages != (("finish", "confirmed"),)
    ):
        raise SmokeRunError("recovery_audit_mismatch")
    revisions, returned = validate_execute_command_headers(finish_headers, context.identity)
    knowledge, planning, event_seq = revisions
    decision = capture.identity
    snapshot = capture.snapshot
    if (
        capture.failed
        or capture.outcome_fact_id != publish.result.fact.fact_id
        or decision is None
        or snapshot is None
        or returned.project_epoch != decision.project_epoch
        or knowledge != decision.knowledge_revision
        or planning != decision.planning_revision
        or event_seq + 1 != decision.event_seq
        or hashlib.sha256(snapshot).hexdigest() != decision.snapshot_sha256
    ):
        raise SmokeRunError("successor_mismatch")
    detail = ProjectDetail.model_validate_json(snapshot, strict=True)
    facts = [item for item in detail.facts if item.id == publish.result.fact.fact_id]
    steps = [item for item in detail.steps if item.id == context.step_id]
    if (
        len(facts) != 1
        or len(steps) != 1
        or facts[0].description != _DESCRIPTION
        or facts[0].kind != "observation"
        or facts[0].source_fact_ids != []
        or facts[0].artifact_ids != [publish.result.artifact.artifact_id]
        or facts[0].producer_step_id != context.step_id
        or facts[0].producer_execution_id != context.identity.execution_id
        or steps[0].to != publish.result.fact.fact_id
    ):
        raise SmokeRunError("snapshot_mismatch")
    metadata = protocol.get_artifact_metadata(
        context.project_id, publish.result.artifact.artifact_id,
    )
    actual = protocol.get_artifact_content(
        context.project_id, publish.result.artifact.artifact_id,
        expected_metadata=metadata,
    )
    if (
        actual != _EXPECTED
        or metadata.byte_length != 1
        or metadata.sha256 != hashlib.sha256(_EXPECTED).hexdigest()
        or metadata.artifact_id != publish.result.artifact.artifact_id
        or metadata.execution_id != context.identity.execution_id
        or metadata.kind != "tool_output"
        or metadata.media_type != "application/octet-stream"
        or metadata.redaction != "none"
        or publish.result.artifact.byte_length != 1
        or publish.result.artifact.kind != metadata.kind
        or publish.result.artifact.media_type != metadata.media_type
        or publish.result.artifact.sha256 != metadata.sha256
    ):
        raise SmokeRunError("artifact_mismatch")
    linkage = EvidenceLink(
        project_id=context.project_id,
        step_id=context.step_id,
        execution_id=context.identity.execution_id,
        artifact_id=metadata.artifact_id,
        artifact_byte_length=1,
        artifact_sha256=_digest(actual),
        fact_id=publish.result.fact.fact_id,
        outcome_fact_id=publish.result.fact.fact_id,
        finish_project_epoch=returned.project_epoch,
        finish_knowledge_revision=knowledge,
        finish_planning_revision=planning,
        finish_event_seq=event_seq,
        next_decision_execution_id=decision.execution_id,
        next_decision_project_epoch=decision.project_epoch,
        next_decision_generation=decision.generation,
        next_decision_knowledge_revision=decision.knowledge_revision,
        next_decision_planning_revision=decision.planning_revision,
        next_decision_event_seq=decision.event_seq,
        next_snapshot_sha256=_digest(snapshot),
    )
    managed = (
        ManagedCallRecord(
            ordinal=1,
            call_id=publish.call.call_id,
            tool_name="publish_observation",
            status="success",
            charged_bytes=1,
            artifact_id=metadata.artifact_id,
            fact_id=publish.result.fact.fact_id,
        ),
        ManagedCallRecord(
            ordinal=2,
            call_id=finish.call.call_id,
            tool_name="finish_step",
            status="success",
            charged_bytes=0,
            step_id=context.step_id,
            outcome_fact_id=publish.result.fact.fact_id,
        ),
    )
    return audit, actual, snapshot, linkage, managed


def _scan_public_bytes(raw: bytes, forbidden: Sequence[bytes]) -> None:
    for literal in (*_FORBIDDEN_FIELDS, *forbidden):
        if literal and literal in raw:
            raise SmokeRunError("public_leakage_detected")


def _public_scan(paths: Sequence[Path], forbidden: Sequence[bytes]) -> None:
    for path in paths:
        _scan_public_bytes(path.read_bytes(), forbidden)


def _pins_bytes(run_id: str, manifest: str, trace: str, bundle: str) -> bytes:
    return rfc8785.dumps({
        "schema_version": "rabbit-actual-provider-pins/v1",
        "run_id": run_id,
        "manifest_sha256": manifest,
        "trace_sha256": trace,
        "evidence_bundle_sha256": bundle,
    })


def _summary_bytes(
    options: ActualProviderSmokeOptions,
    run_id: str,
    bridge: PiSdkRunResult,
    evaluation: ObjectiveEvaluationResult,
) -> bytes:
    return rfc8785.dumps({
        "schema_version": "rabbit-actual-provider-summary/v1",
        "run_id": run_id,
        "provider": options.provider,
        "model": options.model,
        "budgets": options.budgets.model_dump(mode="json"),
        "command": {
            "provider": options.provider,
            "model": options.model,
            "scratch_root": "<redacted>",
            "run_root": "<redacted>",
            "result_root": "<redacted>",
        },
        "status": "evaluated",
        "evaluator_verdict": evaluation.verdict,
        "evaluator_reason": evaluation.reason_code,
        "configured_concurrency": 1,
        "provider_turn_count": bridge.provider_turn_count,
        "usage_bearing_turn_count": bridge.usage_bearing_turn_count,
        "provider_usage_complete_for_emitted_turns": bridge.emitted_usage_complete,
        "provider_usage_all_attempts": False,
        "agent_end_count": bridge.agent_end_count,
        "retry_count": bridge.retry_count,
        "tool_call_count": bridge.tool_call_count,
        "tool_start_count": bridge.tool_start_count,
        "tool_end_count": bridge.tool_end_count,
        "cleanup_confirmed": None,
    })


def run_actual_provider_smoke(
    options: ActualProviderSmokeOptions,
    *,
    credential_executable: str = "pi",
    adapter_argv: Sequence[str] | None = None,
) -> ActualProviderSmokeOutcome:
    try:
        prepared = _preflight(
            options,
            credential_executable=credential_executable,
            adapter_argv=adapter_argv,
        )
    except Exception:
        return ActualProviderSmokeOutcome("preflight_refused", 64)
    options = prepared.options
    run_id = _new_run_id(options)
    run_dir = options.run_root / run_id
    manifest = _manifest(options, run_id, prepared.revision)
    public_forbidden = (_PROMPT.encode(), _PROMPT_BUNDLE, b"Ug==")
    try:
        manifest_digest = write_manifest(
            run_dir,
            manifest,
            source_root=options.source_root,
            forbidden_literals=public_forbidden,
        )
    except Exception:
        return ActualProviderSmokeOutcome("preflight_refused", 64)
    run_started = time.monotonic()
    deadline = run_started + options.budgets.wall_ms / 1000
    try:
        bearer = acquire_oauth_bearer(
            executable=prepared.credential_executable,
            provider=options.provider,
            model=options.model,
            wall_ms=options.budgets.wall_ms,
            deadline_monotonic=deadline,
        )
    except Exception:
        return ActualProviderSmokeOutcome("credential_failed", 65, run_id)

    capsule = options.scratch_root / run_id
    static_forbidden = (
        bearer.encode(), *_FORBIDDEN_FIELDS, _PROMPT.encode(), _PROMPT_BUNDLE, b"Ug==",
        _DESCRIPTION.encode(), b"tool_output", b"application/octet-stream",
        *(str(path).encode() for path in (
            options.scratch_root, options.run_root, options.result_root, run_dir, capsule,
        )),
    )
    try:
        _public_scan([run_dir / "manifest.json"], static_forbidden)
    except Exception:
        return ActualProviderSmokeOutcome("run_incomplete", 70, run_id)

    protocol: CairnClient | None = None
    bridge: PiSdkRunResult | None = None
    original_context_root = os.environ.get("CAIRN_PROJECT_CONTEXT_ROOT")
    original_internal_token = os.environ.get("CAIRN_INTERNAL_TOKEN")
    internal_token = secrets.token_urlsafe(32)
    try:
        _mkdir_private(capsule)
        db_dir, workspace, context_root = (
            capsule / "db", capsule / "workspace", capsule / "context",
        )
        for path in (db_dir, workspace, context_root):
            _mkdir_private(path)
        os.environ["CAIRN_PROJECT_CONTEXT_ROOT"] = str(context_root)
        os.environ["CAIRN_INTERNAL_TOKEN"] = internal_token
        db.migrate(db_dir / "rabbit.sqlite")
        headers = {"X-Cairn-Internal-Token": internal_token}
        finish_headers: dict[str, str] = {}
        with closing(TestClient(app, headers=headers)) as server:
            created = server.post(
                "/projects",
                headers={"Idempotency-Key": run_id + "-project"},
                json={"title": "structural smoke", "origin": "origin", "goal": "publish R"},
            )
            if created.status_code != 201:
                raise SmokeRunError("project_create_failed")
            project_id = created.json()["project"]["id"]
            made_step = server.post(
                f"/projects/{project_id}/steps",
                json={
                    "from": ["origin"],
                    "description": "publish one-byte structural evidence",
                    "creator": "actual-provider-smoke",
                },
            )
            if made_step.status_code != 201:
                raise SmokeRunError("step_create_failed")
            step_id = made_step.json()["id"]
            protocol = _protocol(server, finish_headers)
            claim = protocol.claim_step(
                project_id, step_id, "actual-provider-smoke", run_id + "-execute",
            )
            if not claim.ok or claim.uncertain:
                raise SmokeRunError("execute_claim_failed")
            identity = ExecuteIdentity.from_headers(claim.headers)
            cancellation = TaskCancellation()
            context = ExecutionToolContext(
                project_id=project_id,
                step_id=step_id,
                identity=identity,
                deadline_monotonic=deadline,
                max_calls=2,
                max_artifact_bytes=1,
                max_result_bytes=0,
                cancellation=cancellation,
            )
            recovery = ToolRecoveryStore(
                db_dir / "tool-recovery.sqlite", deadline_monotonic=deadline,
            )
            recorder = RecordingToolDispatcher(ToolDispatcher(protocol, context, recovery))
            capture = _SuccessorCapture()

            def on_finish(outcome_fact_id: str) -> None:
                capture.outcome_fact_id = outcome_fact_id
                try:
                    claimed = protocol.claim_decision(
                        project_id,
                        "actual-provider-smoke",
                        "event",
                        run_id + "-successor",
                    )
                    if not claimed.ok or claimed.uncertain or not isinstance(claimed.data, DecisionClaim):
                        raise SmokeRunError("decision_claim_failed")
                    capture.identity = claimed.data.identity
                    capture.snapshot = protocol.get_decision_snapshot(project_id, capture.identity)
                except Exception:
                    capture.failed = True

            # Exactly one model session is authorized.  No exception path invokes this again.
            bridge = run_pi_sdk_execute(
                worker=_worker(options.provider, options.model, bearer),
                prompt=_PROMPT,
                cwd=workspace,
                dispatcher=recorder,  # type: ignore[arg-type]
                cancellation=cancellation,
                deadline_monotonic=deadline,
                on_domain_finish=on_finish,
                adapter_argv=prepared.adapter_argv,
            )
            outcome = capture.outcome_fact_id or ""
            _require_bridge_success(bridge, outcome)
            audit, actual, snapshot, linkage, managed = _reconcile(
                recorder=recorder,
                recovery=recovery,
                context=context,
                finish_headers=finish_headers,
                capture=capture,
                protocol=protocol,
            )
            _require_known_usage_within_caps(bridge, options.budgets)
            elapsed_ms = math.ceil((time.monotonic() - run_started) * 1000)
            trace = RedactedObjectiveTrace(
                schema_version="rabbit-objective-trace/v1",
                run_id=run_id,
                manifest_sha256=manifest_digest,
                elapsed_ms=elapsed_ms,
                timed_out=time.monotonic() >= deadline,
                usage=_usage_record(bridge, audit),
                linkage=linkage,
                managed_calls=managed,
            )
            forbidden = (
                *static_forbidden, internal_token.encode(),
                str(db_dir / "rabbit.sqlite").encode(), str(workspace).encode(),
            )
            trace_digest = write_trace(run_dir, trace, forbidden_literals=forbidden)
            bundle_digest = write_private_evidence(
                run_dir,
                actual=actual,
                expected=_EXPECTED,
                snapshot=snapshot,
                manifest_sha256=manifest_digest,
                trace_sha256=trace_digest,
            )
            result_dir = options.result_root / run_id
            _mkdir_private(result_dir)
            pins_path = result_dir / "pins.json"
            atomic_create_new(
                pins_path,
                _pins_bytes(run_id, manifest_digest, trace_digest, bundle_digest),
                mode=0o400,
                forbidden_literals=forbidden,
            )
            _public_scan(
                [run_dir / "manifest.json", run_dir / "trace.json", pins_path], forbidden,
            )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise SmokeRunError("evaluator_deadline")
            summary_path = result_dir / "summary.json"

            def write_summary_before_result(evaluation: ObjectiveEvaluationResult) -> None:
                summary = _summary_bytes(options, run_id, bridge, evaluation)
                _scan_public_bytes(summary, forbidden)
                atomic_create_new(
                    summary_path, summary, mode=0o400, forbidden_literals=forbidden,
                )

            evaluation = run_evaluator_subprocess(
                run_dir,
                result_dir / "result.json",
                expected_manifest_sha256=manifest_digest,
                expected_trace_sha256=trace_digest,
                expected_evidence_bundle_sha256=bundle_digest,
                timeout_seconds=remaining,
                forbidden_literals=forbidden,
                before_publish=write_summary_before_result,
            )
            _public_scan(
                [
                    run_dir / "manifest.json", run_dir / "trace.json", pins_path,
                    result_dir / "result.json", summary_path,
                ],
                forbidden,
            )
            exit_code = 0 if evaluation.verdict == "accepted" else 71
            status = "accepted" if exit_code == 0 else "evaluator_not_accepted"
            return ActualProviderSmokeOutcome(status, exit_code, run_id, evaluation.verdict)
    except Exception:
        return ActualProviderSmokeOutcome("run_incomplete", 70, run_id)
    finally:
        if protocol is not None:
            protocol.close()
        db._db_path = None
        if original_context_root is None:
            os.environ.pop("CAIRN_PROJECT_CONTEXT_ROOT", None)
        else:
            os.environ["CAIRN_PROJECT_CONTEXT_ROOT"] = original_context_root
        if original_internal_token is None:
            os.environ.pop("CAIRN_INTERNAL_TOKEN", None)
        else:
            os.environ["CAIRN_INTERNAL_TOKEN"] = original_internal_token
        bearer = ""
        internal_token = ""


class _QuietParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise ValueError("invalid arguments")


def _parser() -> argparse.ArgumentParser:
    parser = _QuietParser(prog="python -m cairn.actual_provider_smoke", add_help=False)
    parser.add_argument("--provider", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--wall-ms", required=True, type=int)
    parser.add_argument("--max-input-tokens", required=True, type=int)
    parser.add_argument("--max-output-tokens", required=True, type=int)
    parser.add_argument("--max-cost-microusd", required=True, type=int)
    parser.add_argument("--max-tool-calls", required=True, type=int)
    parser.add_argument("--max-tool-bytes", required=True, type=int)
    parser.add_argument("--scratch-root", required=True)
    parser.add_argument("--run-root", required=True)
    parser.add_argument("--result-root", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    try:
        arguments = _parser().parse_args(argv)
        budgets = RunBudgets(
            wall_ms=arguments.wall_ms,
            max_input_tokens=arguments.max_input_tokens,
            max_output_tokens=arguments.max_output_tokens,
            max_tool_calls=arguments.max_tool_calls,
            max_tool_bytes=arguments.max_tool_bytes,
            max_cost_microusd=arguments.max_cost_microusd,
            max_concurrency=1,
        )
        options = ActualProviderSmokeOptions(
            provider=arguments.provider,
            model=arguments.model,
            budgets=budgets,
            source_root=Path(__file__).resolve().parents[3],
            scratch_root=Path(arguments.scratch_root),
            run_root=Path(arguments.run_root),
            result_root=Path(arguments.result_root),
        )
    except (SystemExit, ValueError, TypeError):
        print("preflight_refused")
        return 64
    outcome = run_actual_provider_smoke(options)
    print(outcome.status)
    return outcome.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
