from __future__ import annotations

from dataclasses import dataclass
import base64
import hashlib
import json
import math
import re
import threading
import time
from collections.abc import Callable

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity, ProtocolError
from cairn.dispatcher.tools.domain import (
    ArtifactDraft,
    ArtifactRef,
    ExecutionToolContext,
    FactRef,
    FinishStepDraft,
    ObservationDraft,
    ReadArtifactDraft,
    StepRef,
    ToolCall,
    ToolResult,
)
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY, ToolRegistry
from cairn.server.models import (
    ArtifactMetadata,
    Fact,
    FinishStepRequest,
    PublishFactRequest,
    RegisterArtifactRequest,
    Step,
)

_CALL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ARTIFACT_ID = re.compile(r"^art_[0-9a-f]{32}$")
_MAX_DIAGNOSTIC_BYTES = 512


@dataclass(slots=True)
class _CallState:
    fingerprint: str
    artifact_bytes: int = 0
    artifact_reserved: bool = False
    result_bytes: int = 0
    result_reserved: bool = False


def _diagnostic(value: str) -> str:
    encoded = value.encode("utf-8", errors="replace")
    if len(encoded) <= _MAX_DIAGNOSTIC_BYTES:
        return value
    return encoded[:_MAX_DIAGNOSTIC_BYTES].decode("utf-8", errors="ignore")


class ToolDispatcher:
    """Serialized, execution-scoped authority for the initial managed tool set."""

    def __init__(
        self,
        client: CairnClient,
        context: ExecutionToolContext,
        *,
        registry: ToolRegistry = DEFAULT_TOOL_REGISTRY,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._validate_context(context)
        self._client = client
        self.context = context
        self.registry = registry
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._calls: dict[str, _CallState] = {}
        self._artifact_bytes = 0
        self._result_bytes = 0

    @staticmethod
    def _validate_context(context: ExecutionToolContext) -> None:
        if (
            type(context) is not ExecutionToolContext
            or type(context.project_id) is not str
            or not context.project_id.strip()
            or len(context.project_id) > 256
            or type(context.step_id) is not str
            or not context.step_id.strip()
            or len(context.step_id) > 256
            or type(context.identity) is not ExecuteIdentity
            or type(context.deadline_monotonic) not in {int, float}
            or not math.isfinite(context.deadline_monotonic)
            or type(context.max_calls) is not int
            or type(context.max_artifact_bytes) is not int
            or type(context.max_result_bytes) is not int
            or context.max_calls < 0
            or context.max_artifact_bytes < 0
            or context.max_result_bytes < 0
        ):
            raise ValueError("Execution tool context is invalid")
        try:
            parsed = ExecuteIdentity.from_headers(
                context.identity.request_headers()
                | {"X-Rabbit-Lease-Expires-At": context.identity.lease_expires_at}
            )
        except (TypeError, ValueError):
            raise ValueError("Execution tool context is invalid") from None
        if parsed != context.identity:
            raise ValueError("Execution tool context is invalid")

    def invoke(self, call: ToolCall) -> ToolResult:
        with self._lock:
            try:
                return self._invoke(call)
            except Exception:
                # Client/content/credential exception text is deliberately not surfaced.
                return self._result(call, "uncertain", "unexpected managed tool failure")

    def _invoke(self, call: ToolCall) -> ToolResult:
        if type(call) is not ToolCall:
            return ToolResult("invalid", "invalid", "refusal", "malformed tool call")
        if self._stopped():
            return self._result(call, "refusal", "execution tool context is no longer active")
        if type(call.call_id) is not str or _CALL_ID.fullmatch(call.call_id) is None:
            return self._result(call, "refusal", "call_id is invalid")
        if type(call.name) is not str:
            return self._result(call, "refusal", "tool name is invalid")
        spec = self.registry.get(call.name)
        if spec is None:
            return self._result(call, "refusal", "tool is not registered")
        try:
            arguments = spec.validate(call.arguments)
            canonical = self._canonical_input(call.name, arguments)
            fingerprint = hashlib.sha256(canonical).hexdigest()
        except (TypeError, ValueError, UnicodeError):
            return self._result(call, "refusal", "tool input is invalid")

        state = self._calls.get(call.call_id)
        if state is not None and state.fingerprint != fingerprint:
            keys: dict[str, str] = {}
            if call.name == "publish_observation":
                keys = {
                    "artifact_key": self._key(call.call_id, "artifact"),
                    "fact_key": self._key(call.call_id, "fact"),
                }
            elif call.name == "finish_step":
                keys = {"step_key": self._key(call.call_id, "finish")}
            return self._result(
                call, "refusal", "call_id was already bound to different input", **keys,
            )
        if state is None:
            if len(self._calls) >= self.context.max_calls:
                return self._result(call, "refusal", "execution tool call budget is exhausted")
            state = _CallState(fingerprint=fingerprint)
            self._calls[call.call_id] = state

        if call.name == "publish_observation":
            assert isinstance(arguments, ObservationDraft)
            return self._publish(call, arguments, state)
        if call.name == "finish_step":
            assert isinstance(arguments, FinishStepDraft)
            return self._finish(call, arguments)
        assert isinstance(arguments, ReadArtifactDraft)
        return self._read(call, arguments, state)

    def _publish(
        self,
        call: ToolCall,
        draft: ObservationDraft,
        state: _CallState,
    ) -> ToolResult:
        artifact_key = self._key(call.call_id, "artifact")
        fact_key = self._key(call.call_id, "fact")
        try:
            artifact_request, fact_request = self._validate_observation(draft)
        except (TypeError, ValueError, UnicodeError):
            return self._result(
                call, "refusal", "observation is invalid",
                artifact_key=artifact_key, fact_key=fact_key,
            )
        content = draft.artifact.content
        if not state.artifact_reserved:
            if self._artifact_bytes + len(content) > self.context.max_artifact_bytes:
                return self._result(
                    call, "refusal", "execution Artifact byte budget would be exceeded",
                    artifact_key=artifact_key, fact_key=fact_key,
                )
            self._artifact_bytes += len(content)
            state.artifact_bytes = len(content)
            state.artifact_reserved = True
        if self._stopped():
            return self._result(
                call, "refusal", "execution tool context is no longer active",
                artifact_key=artifact_key, fact_key=fact_key,
            )

        try:
            artifact_result = self._client.register_artifact(
                self.context.project_id,
                artifact_request.kind,
                artifact_request.media_type,
                content,
                artifact_request.redaction,
                None,
                self.context.identity,
                artifact_key,
            )
        except Exception:
            return self._result(
                call, "uncertain", "Artifact registration raised an unexpected client failure",
                artifact_key=artifact_key, fact_key=fact_key,
            )
        artifact = self._accepted(artifact_result, ArtifactMetadata)
        if artifact is None:
            status, diagnostic = self._command_failure(artifact_result, "Artifact registration")
            return self._result(
                call, status, diagnostic, artifact_key=artifact_key, fact_key=fact_key,
            )
        if not self._artifact_matches_registration(artifact, artifact_request, content):
            return self._result(
                call, "uncertain", "Artifact registration response is unreadable",
                artifact_key=artifact_key, fact_key=fact_key,
            )
        artifact_ref = self._artifact_ref(artifact, artifact_key)

        if self._stopped():
            return self._result(
                call, "refusal", "Fact publication was not started because the context stopped",
                artifact=artifact_ref, artifact_key=artifact_key, fact_key=fact_key,
            )
        try:
            fact_result = self._client.publish_fact(
                self.context.project_id,
                self.context.step_id,
                fact_request.description,
                fact_request.kind,
                list(fact_request.source_fact_ids),
                [artifact.artifact_id],
                self.context.identity,
                fact_key,
            )
        except Exception:
            return self._result(
                call,
                "uncertain",
                "Fact publication raised an unexpected client failure",
                artifact=artifact_ref,
                artifact_key=artifact_key,
                fact_key=fact_key,
            )
        fact = self._accepted(fact_result, Fact)
        if fact is None:
            status, diagnostic = self._command_failure(fact_result, "Fact publication")
            return self._result(
                call,
                status,
                diagnostic,
                artifact=artifact_ref,
                artifact_key=artifact_key,
                fact_key=fact_key,
            )
        if not self._fact_matches_publication(fact, fact_request, artifact.artifact_id):
            return self._result(
                call,
                "uncertain",
                "Fact publication response is unreadable",
                artifact=artifact_ref,
                artifact_key=artifact_key,
                fact_key=fact_key,
            )
        return self._result(
            call,
            "success",
            "observation published",
            artifact=artifact_ref,
            fact=FactRef(fact.id, fact_key),
            artifact_key=artifact_key,
            fact_key=fact_key,
        )

    def _finish(self, call: ToolCall, draft: FinishStepDraft) -> ToolResult:
        step_key = self._key(call.call_id, "finish")
        try:
            finish = FinishStepRequest.model_validate(
                {"outcome_fact_id": draft.outcome_fact_id}, strict=True,
            )
        except (TypeError, ValueError, UnicodeError):
            return self._result(call, "refusal", "finish input is invalid", step_key=step_key)
        if self._stopped():
            return self._result(
                call, "refusal", "execution tool context is no longer active", step_key=step_key,
            )
        try:
            response = self._client.finish_step(
                self.context.project_id,
                self.context.step_id,
                finish.outcome_fact_id,
                self.context.identity,
                step_key,
            )
        except Exception:
            return self._result(
                call, "uncertain", "Step finish raised an unexpected client failure",
                step_key=step_key,
            )
        step = self._accepted(response, Step)
        if step is None:
            status, diagnostic = self._command_failure(response, "Step finish")
            return self._result(call, status, diagnostic, step_key=step_key)
        if (
            step.id != self.context.step_id
            or step.to != finish.outcome_fact_id
            or step.concluded_at is None
            or step.last_heartbeat_at != step.concluded_at
            or step.abandoned is not False
            or step.worker is None
            or not step.worker.strip()
        ):
            return self._result(
                call, "uncertain", "Step finish response is unreadable", step_key=step_key,
            )
        return self._result(
            call,
            "success",
            "step finished",
            step=StepRef(step.id, finish.outcome_fact_id, step_key),
            step_key=step_key,
        )

    def _read(
        self, call: ToolCall, draft: ReadArtifactDraft, state: _CallState,
    ) -> ToolResult:
        if type(draft.artifact_id) is not str or _ARTIFACT_ID.fullmatch(draft.artifact_id) is None:
            return self._result(call, "refusal", "Artifact ID is invalid")
        try:
            metadata = self._client.get_artifact_metadata(
                self.context.project_id, draft.artifact_id,
            )
        except ProtocolError as exc:
            return self._read_failure(call, exc, "Artifact metadata read")
        except Exception:
            return self._result(
                call, "uncertain", "Artifact metadata read raised an unexpected client failure",
            )
        if (
            type(metadata) is not ArtifactMetadata
            or metadata.artifact_id != draft.artifact_id
            or metadata.project_id != self.context.project_id
        ):
            return self._result(call, "uncertain", "Artifact metadata response is unreadable")
        artifact_ref = self._artifact_ref(metadata, None)
        if not state.result_reserved:
            if self._result_bytes + metadata.byte_length > self.context.max_result_bytes:
                return self._result(
                    call,
                    "refusal",
                    "complete Artifact exceeds the remaining result byte budget",
                    artifact=artifact_ref,
                )
            self._result_bytes += metadata.byte_length
            state.result_bytes = metadata.byte_length
            state.result_reserved = True
        if self._stopped():
            return self._result(
                call, "refusal", "execution tool context is no longer active", artifact=artifact_ref,
            )
        try:
            content = self._client.get_artifact_content(
                self.context.project_id, draft.artifact_id,
            )
        except ProtocolError as exc:
            return self._read_failure(call, exc, "Artifact content read", artifact_ref)
        except Exception:
            return self._result(
                call, "uncertain", "Artifact content read raised an unexpected client failure",
                artifact=artifact_ref,
            )
        if type(content) is not bytes:
            return self._result(
                call, "uncertain", "Artifact content response is unreadable", artifact=artifact_ref,
            )
        if len(content) != metadata.byte_length or hashlib.sha256(content).hexdigest() != metadata.sha256:
            return self._result(
                call, "uncertain", "Artifact content response failed integrity validation",
                artifact=artifact_ref,
            )
        return self._result(
            call, "success", "Artifact read in full", artifact=artifact_ref, content=content,
        )

    @staticmethod
    def _validate_observation(
        draft: ObservationDraft,
    ) -> tuple[RegisterArtifactRequest, PublishFactRequest]:
        artifact = draft.artifact
        if (
            type(artifact) is not ArtifactDraft
            or type(artifact.content) is not bytes
            or artifact.provenance is not None
        ):
            raise ValueError("invalid Artifact draft")
        registration = RegisterArtifactRequest.model_validate(
            {
                "kind": artifact.kind,
                "media_type": artifact.media_type,
                "content_base64": base64.b64encode(artifact.content).decode("ascii"),
                "redaction": artifact.redaction,
                "provenance": None,
            },
            strict=True,
        )
        fact = PublishFactRequest.model_validate(
            {
                "description": draft.description,
                "kind": draft.kind,
                "source_fact_ids": list(draft.source_fact_ids),
                "artifact_ids": ["art_" + "0" * 32],
            },
            strict=True,
        )
        return registration, fact

    def _artifact_matches_registration(
        self,
        artifact: ArtifactMetadata,
        request: RegisterArtifactRequest,
        content: bytes,
    ) -> bool:
        return (
            artifact.project_id == self.context.project_id
            and artifact.execution_id == self.context.identity.execution_id
            and artifact.kind == request.kind
            and artifact.media_type == request.media_type
            and artifact.byte_length == len(content)
            and artifact.sha256 == hashlib.sha256(content).hexdigest()
            and artifact.redaction == request.redaction
            and artifact.provenance is None
        )

    def _fact_matches_publication(
        self,
        fact: Fact,
        request: PublishFactRequest,
        artifact_id: str,
    ) -> bool:
        return (
            bool(fact.id.strip())
            and fact.producer_step_id == self.context.step_id
            and fact.producer_execution_id == self.context.identity.execution_id
            and fact.description == request.description
            and fact.kind == request.kind
            and fact.source_fact_ids == sorted(request.source_fact_ids)
            and fact.artifact_ids == [artifact_id]
            and fact.created_at is not None
        )

    @staticmethod
    def _accepted(result: object, expected: type[object]) -> object | None:
        if type(result) is not ApiResult or not result.ok or type(result.data) is not expected:
            return None
        return result.data

    @staticmethod
    def _command_failure(result: object, operation: str) -> tuple[str, str]:
        if type(result) is ApiResult and 400 <= result.status_code < 500 and not result.uncertain:
            return "refusal", f"{operation} was definitively rejected ({result.status_code})"
        return "uncertain", f"{operation} outcome is uncertain"

    def _read_failure(
        self,
        call: ToolCall,
        error: ProtocolError,
        operation: str,
        artifact: ArtifactRef | None = None,
    ) -> ToolResult:
        if 400 <= error.status_code < 500:
            return self._result(
                call, "refusal", f"{operation} was definitively rejected ({error.status_code})",
                artifact=artifact,
            )
        return self._result(call, "uncertain", f"{operation} outcome is uncertain", artifact=artifact)

    def _stopped(self) -> bool:
        if self._monotonic() >= self.context.deadline_monotonic:
            return True
        cancellation = self.context.cancellation
        if cancellation is None:
            return False
        if callable(cancellation):
            return bool(cancellation())
        is_set = getattr(cancellation, "is_set", None)
        if callable(is_set):
            return bool(is_set())
        return bool(getattr(cancellation, "is_cancelled", False))

    @staticmethod
    def _canonical_input(name: str, arguments: object) -> bytes:
        if type(arguments) is ObservationDraft:
            artifact = arguments.artifact
            value: dict[str, object] = {
                "name": name,
                "description": arguments.description,
                "kind": arguments.kind,
                "source_fact_ids": list(arguments.source_fact_ids),
                "artifact": {
                    "kind": artifact.kind,
                    "media_type": artifact.media_type,
                    "redaction": artifact.redaction,
                    "byte_length": len(artifact.content),
                    "sha256": hashlib.sha256(artifact.content).hexdigest(),
                },
            }
        elif type(arguments) is FinishStepDraft:
            value = {"name": name, "outcome_fact_id": arguments.outcome_fact_id}
        elif type(arguments) is ReadArtifactDraft:
            value = {"name": name, "artifact_id": arguments.artifact_id}
        else:
            raise ValueError("unsupported arguments")
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")

    def _key(self, call_id: str, stage: str) -> str:
        execution = hashlib.sha256(self.context.identity.execution_id.encode("ascii")).hexdigest()[:16]
        call = hashlib.sha256(call_id.encode("ascii")).hexdigest()[:16]
        # call_id is the logical command identity. Input changes keep the same
        # receipt key so the Server request hash rejects them after restart.
        key = f"td1-{execution}-{call}-{stage}"
        if len(key) > 128:
            raise ValueError("generated key exceeds protocol limit")
        return key

    @staticmethod
    def _artifact_ref(metadata: ArtifactMetadata, key: str | None) -> ArtifactRef:
        return ArtifactRef(
            artifact_id=metadata.artifact_id,
            kind=metadata.kind,
            media_type=metadata.media_type,
            byte_length=metadata.byte_length,
            sha256=metadata.sha256,
            key=key,
        )

    @staticmethod
    def _result(
        call: ToolCall,
        status: str,
        diagnostic: str,
        *,
        artifact: ArtifactRef | None = None,
        fact: FactRef | None = None,
        step: StepRef | None = None,
        content: bytes | None = None,
        artifact_key: str | None = None,
        fact_key: str | None = None,
        step_key: str | None = None,
    ) -> ToolResult:
        return ToolResult(
            call_id=getattr(call, "call_id", "invalid"),
            name=getattr(call, "name", "invalid"),
            status=status,  # type: ignore[arg-type]
            diagnostic=_diagnostic(diagnostic),
            artifact=artifact,
            fact=fact,
            step=step,
            content=content,
            artifact_key=artifact_key,
            fact_key=fact_key,
            step_key=step_key,
        )
