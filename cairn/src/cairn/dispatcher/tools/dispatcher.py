from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import re
import threading
import time
from collections.abc import Callable

from cairn.dispatcher.protocol.client import ApiResult, CairnClient, ExecuteIdentity, ProtocolError
from cairn.dispatcher.tools.domain import (
    ArtifactDraft,
    ArtifactRef,
    CaptureLocalObservationDraft,
    ExecutionToolContext,
    FactRef,
    FinishStepDraft,
    HostObservationResource,
    ObservationDraft,
    PublishArtifactObservationDraft,
    ReadArtifactDraft,
    StepRef,
    ToolCall,
    ToolResult,
)
from cairn.dispatcher.tools.recovery import (
    CallReservation,
    ToolRecoveryConflict,
    ToolRecoveryLimitExceeded,
    ToolRecoveryStore,
    ToolRecoveryUnavailable,
)
from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY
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
_SERVER_FACT_ID = re.compile(r"^f[0-9]{3,19}$")
_SQLITE_MAX_INTEGER = 2**63 - 1
_MAX_ARTIFACT_BYTES = 8 * 1024 * 1024
_LOCK_POLL_SECONDS = 0.01
_MAX_DIAGNOSTIC_BYTES = 512
_SUPPORTED_NAMES = frozenset({
    "capture_local_observation", "publish_artifact_observation",
    "publish_observation", "finish_step", "read_artifact",
})


def _valid_server_fact_id(value: str) -> bool:
    if _SERVER_FACT_ID.fullmatch(value) is None:
        return False
    counter = int(value[1:])
    return 1 <= counter <= _SQLITE_MAX_INTEGER and value == f"f{counter:03d}"


def _diagnostic(value: str) -> str:
    encoded = value.encode("utf-8", errors="replace")
    if len(encoded) <= _MAX_DIAGNOSTIC_BYTES:
        return value
    return encoded[:_MAX_DIAGNOSTIC_BYTES].decode("utf-8", errors="ignore")


class _SendStopped(Exception):
    pass


class _MissingResource(Exception):
    pass


class ToolDispatcher:
    """Serialized, execution-scoped authority for the initial managed tool set."""

    def __init__(
        self,
        client: CairnClient,
        context: ExecutionToolContext,
        recovery: ToolRecoveryStore,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._validate_context(context)
        if type(recovery) is not ToolRecoveryStore:
            raise TypeError("ToolDispatcher requires a ToolRecoveryStore")
        recovery.open_execution(context)
        self._client = client
        self._context = context
        self._recovery = recovery
        self._monotonic = monotonic
        self._lock = threading.Lock()

    @property
    def context(self) -> ExecutionToolContext:
        return self._context

    @property
    def registry(self):
        return DEFAULT_TOOL_REGISTRY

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
            or type(context.observation_resources) is not tuple
        ):
            raise ValueError("Execution tool context is invalid")
        resource_ids: set[str] = set()
        for resource in context.observation_resources:
            try:
                resource_id_size = (
                    len(resource.resource_id.encode("utf-8"))
                    if type(resource) is HostObservationResource
                    and type(resource.resource_id) is str
                    else -1
                )
            except UnicodeError:
                raise ValueError("Execution tool context is invalid") from None
            if (
                type(resource) is not HostObservationResource
                or type(resource.resource_id) is not str
                or resource.resource_id != "task-input"
                or resource_id_size != len("task-input")
                or resource.resource_id in resource_ids
                or type(resource.content) is not bytes
                or type(resource.kind) is not str
                or resource.kind not in {
                    "tool_output", "http_request", "http_response", "screenshot", "diagnostic",
                }
                or type(resource.media_type) is not str
                or type(resource.redaction) is not str
                or resource.redaction not in {"none", "credentials_removed"}
                or type(resource.max_length) is not int
                or not 0 <= resource.max_length <= 64 * 1024
                or len(resource.content) > resource.max_length
                or resource.provenance is not None
            ):
                raise ValueError("Execution tool context is invalid")
            try:
                RegisterArtifactRequest.model_validate(
                    {
                        "kind": resource.kind,
                        "media_type": resource.media_type,
                        "content_base64": base64.b64encode(resource.content).decode("ascii"),
                        "redaction": resource.redaction,
                        "provenance": None,
                    },
                    strict=True,
                )
            except (TypeError, ValueError, UnicodeError):
                raise ValueError("Execution tool context is invalid") from None
            resource_ids.add(resource.resource_id)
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
        try:
            acquired = self._acquire_thread_lock()
        except Exception:
            keys = self._keys(call) if type(call) is ToolCall else {}
            return self._result(
                call, "uncertain", "execution lock outcome could not be checked", **keys,
            )
        if not acquired:
            return self._lock_stopped_result(call)
        lock_fd: int | None = None
        try:
            try:
                lock_fd = self._acquire_execution_lock()
                if lock_fd is None:
                    return self._lock_stopped_result(call)
                result = self._invoke(call)
            except Exception:
                # Client/content/credential exception text is deliberately not surfaced.
                result = self._result(call, "uncertain", "unexpected managed tool failure")
            if lock_fd is not None:
                try:
                    self._release_execution_lock(lock_fd)
                except Exception:
                    pass
                lock_fd = None
            return result
        finally:
            if lock_fd is not None:
                try:
                    self._release_execution_lock(lock_fd)
                except Exception:
                    pass
            self._lock.release()

    def _acquire_thread_lock(self) -> bool:
        while not self._lock.acquire(blocking=False):
            if self._stopped():
                return False
            time.sleep(_LOCK_POLL_SECONDS)
        return True

    def _acquire_execution_lock(self) -> int | None:
        path = self._recovery.lock_path(self.context)
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
        acquired = False
        try:
            if os.name == "nt":
                import msvcrt

                if os.fstat(fd).st_size == 0:
                    os.write(fd, b"0")
                while True:
                    try:
                        os.lseek(fd, 0, os.SEEK_SET)
                        msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                        acquired = True
                        return fd
                    except OSError:
                        if self._stopped():
                            return None
                        time.sleep(_LOCK_POLL_SECONDS)
            else:
                import fcntl

                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        acquired = True
                        return fd
                    except BlockingIOError:
                        if self._stopped():
                            return None
                        time.sleep(_LOCK_POLL_SECONDS)
        finally:
            if not acquired:
                try:
                    os.close(fd)
                except OSError:
                    pass

    @staticmethod
    def _release_execution_lock(fd: int) -> None:
        try:
            if os.name == "nt":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def _invoke(self, call: ToolCall) -> ToolResult:
        if type(call) is not ToolCall:
            return ToolResult("invalid", "invalid", "refusal", "malformed tool call")
        if type(call.call_id) is not str or _CALL_ID.fullmatch(call.call_id) is None:
            return self._result(call, "refusal", "call_id is invalid")
        if type(call.name) is not str or call.name not in _SUPPORTED_NAMES:
            return self._result(call, "refusal", "tool is not registered")
        spec = DEFAULT_TOOL_REGISTRY.get(call.name)
        if spec is None:
            return self._result(call, "refusal", "tool is not registered")
        try:
            arguments = spec.validate(call.arguments)
            artifact_bytes = self._cheap_artifact_length(arguments)
            result_bytes = (
                artifact_bytes if type(arguments) is CaptureLocalObservationDraft else None
            )
            self._recovery.preflight_call(
                self.context, call.call_id, artifact_bytes, result_bytes,
            )
            if self._stopped():
                fingerprint = hashlib.sha256(
                    self._canonical_input(call.name, arguments)
                ).hexdigest()
                return self._stopped_replay(call, fingerprint)
            canonical = self._canonical_input(call.name, arguments)
            fingerprint = hashlib.sha256(canonical).hexdigest()
            reservation = self._recovery.admit_call(
                self.context, call.call_id, call.name, fingerprint, artifact_bytes,
                result_bytes,
            )
        except ToolRecoveryConflict:
            return self._bound_conflict(call)
        except ToolRecoveryLimitExceeded as exc:
            return self._result(call, "refusal", str(exc), **self._keys(call))
        except ToolRecoveryUnavailable:
            return self._result(call, "uncertain", "durable tool recovery is unavailable")
        except _MissingResource:
            return self._result(call, "refusal", "host observation resource is unavailable")
        except (TypeError, ValueError, UnicodeError):
            return self._result(call, "refusal", "tool input is invalid")

        if call.name == "capture_local_observation":
            assert isinstance(arguments, CaptureLocalObservationDraft)
            return self._capture(call, arguments, reservation)
        if call.name == "publish_artifact_observation":
            assert isinstance(arguments, PublishArtifactObservationDraft)
            return self._publish_existing(call, arguments, reservation)
        if call.name == "publish_observation":
            assert isinstance(arguments, ObservationDraft)
            return self._publish(call, arguments, reservation)
        if call.name == "finish_step":
            assert isinstance(arguments, FinishStepDraft)
            return self._finish(call, arguments, reservation)
        if call.name == "read_artifact":
            assert isinstance(arguments, ReadArtifactDraft)
            return self._read(call, arguments, reservation)
        return self._result(call, "refusal", "tool is not registered")

    def _cheap_artifact_length(self, arguments: object) -> int | None:
        if type(arguments) is CaptureLocalObservationDraft:
            if type(arguments.resource_id) is not str:
                raise ValueError("invalid resource ID")
            resource = self._resource(arguments.resource_id)
            if resource is None:
                raise _MissingResource
            byte_length = len(resource.content)
            if byte_length > self.context.max_artifact_bytes:
                raise ToolRecoveryLimitExceeded("execution Artifact byte budget would be exceeded")
            return byte_length
        if type(arguments) is not ObservationDraft:
            return None
        artifact = arguments.artifact
        if (
            type(artifact) is not ArtifactDraft
            or type(artifact.content) is not bytes
            or artifact.provenance is not None
        ):
            raise ValueError("invalid Artifact draft")
        byte_length = len(artifact.content)
        if byte_length > _MAX_ARTIFACT_BYTES:
            raise ValueError("Artifact exceeds 8 MiB")
        if byte_length > self.context.max_artifact_bytes:
            raise ToolRecoveryLimitExceeded("execution Artifact byte budget would be exceeded")
        return byte_length

    def _resource(self, resource_id: str) -> HostObservationResource | None:
        return next(
            (item for item in self.context.observation_resources if item.resource_id == resource_id),
            None,
        )

    def _capture(
        self, call: ToolCall, draft: CaptureLocalObservationDraft, reservation: CallReservation,
    ) -> ToolResult:
        artifact_key = self._key(call.call_id, "artifact")
        resource = self._resource(draft.resource_id)
        if resource is None:
            return self._result(
                call, "refusal", "host observation resource is unavailable", artifact_key=artifact_key,
            )
        content = resource.content
        if self._stopped():
            return self._result(
                call, "refusal", "execution tool context is no longer active", artifact_key=artifact_key,
            )
        request = RegisterArtifactRequest.model_validate(
            {
                "kind": resource.kind,
                "media_type": resource.media_type,
                "content_base64": base64.b64encode(content).decode("ascii"),
                "redaction": resource.redaction,
                "provenance": None,
            },
            strict=True,
        )
        artifact_state = self._recovery.stage_state(
            self.context, reservation.call_hash, "artifact",
        )
        if artifact_state == "rejected":
            return self._result(
                call, "refusal", "Artifact registration was definitively rejected",
                artifact_key=artifact_key,
            )
        prior_uncertain = artifact_state in {"possibly_sent", "confirmed"}
        for attempt in range(2):
            timeout = self._next_timeout("capture_local_observation")
            if timeout is None:
                return self._result(
                    call, "uncertain" if prior_uncertain else "refusal",
                    "Artifact registration outcome is uncertain" if prior_uncertain
                    else "execution tool context is no longer active",
                    artifact_key=artifact_key,
                )
            try:
                response = self._client.register_artifact(
                    self.context.project_id, request.kind, request.media_type, content,
                    request.redaction, None, self.context.identity, artifact_key,
                    transport_attempts=1, timeout=timeout,
                    send_guard=lambda: self._before_send(
                        "capture_local_observation", reservation.call_hash, "artifact",
                    ),
                    allow_redirects=False,
                )
            except _SendStopped:
                state = self._recovery.stage_state(
                    self.context, reservation.call_hash, "artifact",
                )
                return self._result(
                    call, "uncertain" if prior_uncertain or state is not None else "refusal",
                    "Artifact registration outcome is uncertain"
                    if prior_uncertain or state is not None
                    else "execution tool context is no longer active",
                    artifact_key=artifact_key,
                )
            except Exception:
                response = None
            accepted = self._accepted(response, ArtifactMetadata)
            if accepted is not None and self._artifact_matches_registration(
                accepted, request, content,
            ):
                self._recovery.confirm_stage(
                    self.context, reservation.call_hash, "artifact", accepted.artifact_id,
                )
                if self._stopped():
                    return self._result(
                        call, "uncertain",
                        "Artifact registration was confirmed but content was withheld after stop",
                        artifact_key=artifact_key,
                    )
                return self._result(
                    call, "success", "host observation captured",
                    artifact=self._artifact_ref(accepted, artifact_key), content=content,
                    artifact_key=artifact_key,
                )
            if self._definitive_rejection(response) and self._recovery.resolve_stage_rejection(
                self.context, reservation.call_hash, "artifact",
                had_prior_uncertainty=prior_uncertain,
            ):
                return self._result(
                    call, "refusal",
                    f"Artifact registration was definitively rejected ({response.status_code})",
                    artifact_key=artifact_key,
                )
            prior_uncertain = True
            if attempt == 1:
                return self._result(
                    call, "uncertain", "Artifact registration outcome is uncertain",
                    artifact_key=artifact_key,
                )
        raise AssertionError("unreachable")

    def _publish_existing(
        self, call: ToolCall, draft: PublishArtifactObservationDraft,
        reservation: CallReservation,
    ) -> ToolResult:
        fact_key = self._key(call.call_id, "fact")
        try:
            request = PublishFactRequest.model_validate(
                {
                    "description": draft.description,
                    "kind": draft.kind,
                    "source_fact_ids": list(draft.source_fact_ids),
                    "artifact_ids": [draft.artifact_id],
                },
                strict=True,
            )
        except (TypeError, ValueError, UnicodeError):
            return self._result(
                call, "refusal", "observation is invalid", fact_key=fact_key,
            )
        if _ARTIFACT_ID.fullmatch(draft.artifact_id) is None:
            return self._result(call, "refusal", "Artifact ID is invalid", fact_key=fact_key)
        fact_state = self._recovery.stage_state(self.context, reservation.call_hash, "fact")
        if fact_state == "rejected":
            return self._result(
                call, "refusal", "Fact publication was definitively rejected", fact_key=fact_key,
            )
        prior_uncertain = fact_state in {"possibly_sent", "confirmed"}
        if not self._recovery.has_confirmed_output(
            self.context,
            "capture_local_observation",
            "artifact",
            draft.artifact_id,
        ):
            return self._result(
                call,
                "uncertain" if prior_uncertain else "refusal",
                "Fact publication outcome is uncertain" if prior_uncertain
                else "Artifact is not a confirmed capture output in this execution",
                fact_key=fact_key,
            )
        timeout = self._next_timeout("publish_artifact_observation")
        if timeout is None:
            return self._result(
                call,
                "uncertain" if prior_uncertain else "refusal",
                "Fact publication outcome is uncertain" if prior_uncertain
                else "execution tool context is no longer active",
                fact_key=fact_key,
            )
        try:
            metadata = self._client.get_artifact_metadata(
                self.context.project_id, draft.artifact_id, timeout=timeout,
                allow_redirects=False,
                send_guard=lambda: self._before_read("publish_artifact_observation"),
            )
        except _SendStopped:
            return self._result(
                call,
                "uncertain" if prior_uncertain else "refusal",
                "Fact publication outcome is uncertain" if prior_uncertain
                else "execution tool context is no longer active",
                fact_key=fact_key,
            )
        except ProtocolError as exc:
            if prior_uncertain:
                return self._result(
                    call, "uncertain", "Fact publication outcome is uncertain", fact_key=fact_key,
                )
            if 400 <= exc.status_code < 500:
                return self._result(
                    call, "refusal",
                    f"Artifact metadata read was definitively rejected ({exc.status_code})",
                    fact_key=fact_key,
                )
            return self._result(
                call, "uncertain", "Artifact metadata read outcome is uncertain",
                fact_key=fact_key,
            )
        except Exception:
            return self._result(
                call, "uncertain", "Artifact metadata read raised an unexpected client failure",
                fact_key=fact_key,
            )
        if (
            type(metadata) is not ArtifactMetadata
            or metadata.artifact_id != draft.artifact_id
            or metadata.project_id != self.context.project_id
        ):
            return self._result(
                call, "uncertain", "Artifact metadata response is unreadable", fact_key=fact_key,
            )
        if metadata.execution_id != self.context.identity.execution_id:
            return self._result(
                call,
                "uncertain" if prior_uncertain else "refusal",
                "Fact publication outcome is uncertain" if prior_uncertain
                else "Artifact is not owned by this execution",
                fact_key=fact_key,
            )
        for attempt in range(2):
            timeout = self._next_timeout("publish_artifact_observation")
            if timeout is None:
                return self._result(
                    call, "uncertain" if prior_uncertain else "refusal",
                    "Fact publication outcome is uncertain" if prior_uncertain
                    else "Fact publication was not started because the context stopped",
                    fact_key=fact_key,
                )
            try:
                response = self._client.publish_fact(
                    self.context.project_id, self.context.step_id, request.description,
                    request.kind, list(request.source_fact_ids), [draft.artifact_id],
                    self.context.identity, fact_key, transport_attempts=1, timeout=timeout,
                    send_guard=lambda: self._before_send(
                        "publish_artifact_observation", reservation.call_hash, "fact",
                    ),
                    allow_redirects=False,
                )
            except _SendStopped:
                state = self._recovery.stage_state(self.context, reservation.call_hash, "fact")
                return self._result(
                    call, "uncertain" if prior_uncertain or state is not None else "refusal",
                    "Fact publication outcome is uncertain"
                    if prior_uncertain or state is not None
                    else "Fact publication was not started because the context stopped",
                    fact_key=fact_key,
                )
            except Exception:
                response = None
            accepted = self._accepted(response, Fact)
            if accepted is not None and self._fact_matches_publication(
                accepted, request, draft.artifact_id,
            ):
                self._recovery.confirm_stage(
                    self.context, reservation.call_hash, "fact", accepted.id,
                )
                return self._result(
                    call, "success", "Artifact observation published",
                    fact=FactRef(accepted.id, fact_key), fact_key=fact_key,
                )
            if self._definitive_rejection(response) and self._recovery.resolve_stage_rejection(
                self.context, reservation.call_hash, "fact",
                had_prior_uncertainty=prior_uncertain,
            ):
                return self._result(
                    call, "refusal",
                    f"Fact publication was definitively rejected ({response.status_code})",
                    fact_key=fact_key,
                )
            prior_uncertain = True
            if attempt == 1:
                return self._result(
                    call, "uncertain", "Fact publication outcome is uncertain", fact_key=fact_key,
                )
        raise AssertionError("unreachable")

    def _publish(
        self, call: ToolCall, draft: ObservationDraft, reservation: CallReservation,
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

        artifact_state = self._recovery.stage_state(
            self.context, reservation.call_hash, "artifact",
        )
        if artifact_state == "rejected":
            return self._result(
                call, "refusal", "Artifact registration was definitively rejected",
                artifact_key=artifact_key, fact_key=fact_key,
            )
        artifact: ArtifactMetadata | None = None
        prior_uncertain = artifact_state in {"possibly_sent", "confirmed"}
        for attempt in range(2):
            timeout = self._next_timeout("publish_observation")
            if timeout is None:
                return self._result(
                    call,
                    "uncertain" if prior_uncertain else "refusal",
                    "Artifact registration outcome is uncertain" if prior_uncertain
                    else "execution tool context is no longer active",
                    artifact_key=artifact_key,
                    fact_key=fact_key,
                )
            try:
                response = self._client.register_artifact(
                    self.context.project_id,
                    artifact_request.kind,
                    artifact_request.media_type,
                    content,
                    artifact_request.redaction,
                    None,
                    self.context.identity,
                    artifact_key,
                    transport_attempts=1,
                    timeout=timeout,
                    send_guard=lambda: self._before_send(
                        "publish_observation", reservation.call_hash, "artifact",
                    ),
                    allow_redirects=False,
                )
            except _SendStopped:
                state = self._recovery.stage_state(
                    self.context, reservation.call_hash, "artifact",
                )
                return self._result(
                    call,
                    "uncertain" if prior_uncertain or state is not None else "refusal",
                    "Artifact registration outcome is uncertain"
                    if prior_uncertain or state is not None
                    else "execution tool context is no longer active",
                    artifact_key=artifact_key,
                    fact_key=fact_key,
                )
            except Exception:
                response = None
            accepted = self._accepted(response, ArtifactMetadata)
            if accepted is not None and self._artifact_matches_registration(
                accepted, artifact_request, content,
            ):
                self._recovery.confirm_stage(
                    self.context, reservation.call_hash, "artifact",
                )
                artifact = accepted
                break
            if self._definitive_rejection(response):
                if self._recovery.resolve_stage_rejection(
                    self.context,
                    reservation.call_hash,
                    "artifact",
                    had_prior_uncertainty=prior_uncertain,
                ):
                    return self._result(
                        call, "refusal",
                        f"Artifact registration was definitively rejected ({response.status_code})",
                        artifact_key=artifact_key, fact_key=fact_key,
                    )
            prior_uncertain = True
            if attempt == 1:
                return self._result(
                    call, "uncertain", "Artifact registration outcome is uncertain",
                    artifact_key=artifact_key, fact_key=fact_key,
                )
        assert artifact is not None
        artifact_ref = self._artifact_ref(artifact, artifact_key)

        fact_state = self._recovery.stage_state(self.context, reservation.call_hash, "fact")
        if fact_state == "rejected":
            return self._result(
                call, "refusal", "Fact publication was definitively rejected",
                artifact=artifact_ref, artifact_key=artifact_key, fact_key=fact_key,
            )
        prior_uncertain = fact_state in {"possibly_sent", "confirmed"}
        for attempt in range(2):
            timeout = self._next_timeout("publish_observation")
            if timeout is None:
                return self._result(
                    call,
                    "uncertain" if prior_uncertain else "refusal",
                    "Fact publication outcome is uncertain" if prior_uncertain
                    else "Fact publication was not started because the context stopped",
                    artifact=artifact_ref,
                    artifact_key=artifact_key,
                    fact_key=fact_key,
                )
            try:
                response = self._client.publish_fact(
                    self.context.project_id,
                    self.context.step_id,
                    fact_request.description,
                    fact_request.kind,
                    list(fact_request.source_fact_ids),
                    [artifact.artifact_id],
                    self.context.identity,
                    fact_key,
                    transport_attempts=1,
                    timeout=timeout,
                    send_guard=lambda: self._before_send(
                        "publish_observation", reservation.call_hash, "fact",
                    ),
                    allow_redirects=False,
                )
            except _SendStopped:
                state = self._recovery.stage_state(self.context, reservation.call_hash, "fact")
                return self._result(
                    call,
                    "uncertain" if prior_uncertain or state is not None else "refusal",
                    "Fact publication outcome is uncertain"
                    if prior_uncertain or state is not None
                    else "Fact publication was not started because the context stopped",
                    artifact=artifact_ref,
                    artifact_key=artifact_key,
                    fact_key=fact_key,
                )
            except Exception:
                response = None
            accepted = self._accepted(response, Fact)
            if accepted is not None and self._fact_matches_publication(
                accepted, fact_request, artifact.artifact_id,
            ):
                self._recovery.confirm_stage(self.context, reservation.call_hash, "fact")
                return self._result(
                    call,
                    "success",
                    "observation published",
                    artifact=artifact_ref,
                    fact=FactRef(accepted.id, fact_key),
                    artifact_key=artifact_key,
                    fact_key=fact_key,
                )
            if self._definitive_rejection(response):
                if self._recovery.resolve_stage_rejection(
                    self.context,
                    reservation.call_hash,
                    "fact",
                    had_prior_uncertainty=prior_uncertain,
                ):
                    return self._result(
                        call, "refusal",
                        f"Fact publication was definitively rejected ({response.status_code})",
                        artifact=artifact_ref, artifact_key=artifact_key, fact_key=fact_key,
                    )
            prior_uncertain = True
            if attempt == 1:
                return self._result(
                    call, "uncertain", "Fact publication outcome is uncertain",
                    artifact=artifact_ref, artifact_key=artifact_key, fact_key=fact_key,
                )
        raise AssertionError("unreachable")

    def _finish(
        self, call: ToolCall, draft: FinishStepDraft, reservation: CallReservation,
    ) -> ToolResult:
        step_key = self._key(call.call_id, "finish")
        try:
            finish = FinishStepRequest.model_validate(
                {"outcome_fact_id": draft.outcome_fact_id}, strict=True,
            )
        except (TypeError, ValueError, UnicodeError):
            return self._result(call, "refusal", "finish input is invalid", step_key=step_key)
        finish_state = self._recovery.stage_state(
            self.context, reservation.call_hash, "finish",
        )
        if finish_state == "rejected":
            return self._result(
                call, "refusal", "Step finish was definitively rejected", step_key=step_key,
            )
        prior_uncertain = finish_state in {"possibly_sent", "confirmed"}
        if self.context.observation_resources and not self._recovery.has_confirmed_output(
            self.context,
            "publish_artifact_observation",
            "fact",
            finish.outcome_fact_id,
        ):
            return self._result(
                call,
                "uncertain" if prior_uncertain else "refusal",
                "Step finish outcome is uncertain" if prior_uncertain
                else "resource-backed finish requires its confirmed publication Fact",
                step_key=step_key,
            )
        for attempt in range(2):
            timeout = self._next_timeout("finish_step")
            if timeout is None:
                return self._result(
                    call,
                    "uncertain" if prior_uncertain else "refusal",
                    "Step finish outcome is uncertain" if prior_uncertain
                    else "execution tool context is no longer active",
                    step_key=step_key,
                )
            try:
                response = self._client.finish_step(
                    self.context.project_id,
                    self.context.step_id,
                    finish.outcome_fact_id,
                    self.context.identity,
                    step_key,
                    transport_attempts=1,
                    timeout=timeout,
                    send_guard=lambda: self._before_send(
                        "finish_step", reservation.call_hash, "finish",
                    ),
                    allow_redirects=False,
                )
            except _SendStopped:
                state = self._recovery.stage_state(
                    self.context, reservation.call_hash, "finish",
                )
                return self._result(
                    call,
                    "uncertain" if prior_uncertain or state is not None else "refusal",
                    "Step finish outcome is uncertain"
                    if prior_uncertain or state is not None
                    else "execution tool context is no longer active",
                    step_key=step_key,
                )
            except Exception:
                response = None
            accepted = self._accepted(response, Step)
            if accepted is not None and self._step_matches_finish(accepted, finish):
                self._recovery.confirm_stage(self.context, reservation.call_hash, "finish")
                return self._result(
                    call,
                    "success",
                    "step finished",
                    step=StepRef(accepted.id, finish.outcome_fact_id, step_key),
                    step_key=step_key,
                )
            if self._definitive_rejection(response):
                if self._recovery.resolve_stage_rejection(
                    self.context,
                    reservation.call_hash,
                    "finish",
                    had_prior_uncertainty=prior_uncertain,
                ):
                    return self._result(
                        call, "refusal",
                        f"Step finish was definitively rejected ({response.status_code})",
                        step_key=step_key,
                    )
            prior_uncertain = True
            if attempt == 1:
                return self._result(
                    call, "uncertain", "Step finish outcome is uncertain", step_key=step_key,
                )
        raise AssertionError("unreachable")

    def _read(
        self, call: ToolCall, draft: ReadArtifactDraft, reservation: CallReservation,
    ) -> ToolResult:
        if type(draft.artifact_id) is not str or _ARTIFACT_ID.fullmatch(draft.artifact_id) is None:
            return self._result(call, "refusal", "Artifact ID is invalid")
        timeout = self._next_timeout("read_artifact")
        if timeout is None:
            return self._result(call, "refusal", "execution tool context is no longer active")
        try:
            metadata = self._client.get_artifact_metadata(
                self.context.project_id,
                draft.artifact_id,
                timeout=timeout,
                allow_redirects=False,
                send_guard=lambda: self._before_read("read_artifact"),
            )
        except _SendStopped:
            return self._result(call, "refusal", "execution tool context is no longer active")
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
        try:
            self._recovery.reserve_result(self.context, reservation.call_hash, metadata.byte_length)
        except ToolRecoveryLimitExceeded as exc:
            return self._result(call, "refusal", str(exc), artifact=artifact_ref)
        except ToolRecoveryConflict:
            return self._result(
                call, "refusal", "call replay result metadata changed", artifact=artifact_ref,
            )
        except ToolRecoveryUnavailable:
            return self._result(
                call, "uncertain", "durable tool recovery is unavailable", artifact=artifact_ref,
            )
        timeout = self._next_timeout("read_artifact")
        if timeout is None:
            return self._result(
                call, "refusal", "execution tool context is no longer active", artifact=artifact_ref,
            )
        try:
            content = self._client.get_artifact_content(
                self.context.project_id,
                draft.artifact_id,
                expected_metadata=metadata,
                timeout=timeout,
                active=lambda: not self._stopped(),
                send_guard=lambda: self._before_read("read_artifact"),
            )
        except _SendStopped:
            return self._result(
                call, "refusal", "Artifact content was withheld because the context stopped",
                artifact=artifact_ref,
            )
        except ProtocolError as exc:
            if self._stopped():
                return self._result(
                    call,
                    "refusal",
                    "Artifact content was withheld because the context stopped",
                    artifact=artifact_ref,
                )
            return self._read_failure(call, exc, "Artifact content read", artifact_ref)
        except Exception:
            return self._result(
                call, "uncertain", "Artifact content read raised an unexpected client failure",
                artifact=artifact_ref,
            )
        if self._stopped():
            return self._result(
                call, "refusal", "Artifact content was withheld because the context stopped",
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
        if self._stopped():
            return self._result(
                call, "refusal", "Artifact content was withheld because the context stopped",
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
            _ARTIFACT_ID.fullmatch(artifact.artifact_id) is not None
            and artifact.project_id == self.context.project_id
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
            _valid_server_fact_id(fact.id)
            and fact.producer_step_id == self.context.step_id
            and fact.producer_execution_id == self.context.identity.execution_id
            and fact.description == request.description
            and fact.kind == request.kind
            and fact.source_fact_ids == sorted(request.source_fact_ids)
            and fact.artifact_ids == [artifact_id]
            and fact.created_at is not None
        )

    def _step_matches_finish(self, step: Step, finish: FinishStepRequest) -> bool:
        return (
            step.id == self.context.step_id
            and step.to == finish.outcome_fact_id
            and step.concluded_at is not None
            and step.last_heartbeat_at == step.concluded_at
            and step.abandoned is False
            and step.worker is not None
            and bool(step.worker.strip())
        )

    @staticmethod
    def _accepted(result: object, expected: type[object]):
        if type(result) is not ApiResult or not result.ok or type(result.data) is not expected:
            return None
        return result.data

    @staticmethod
    def _definitive_rejection(result: object) -> bool:
        return (
            type(result) is ApiResult
            and 400 <= result.status_code < 500
            and not result.uncertain
        )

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

    def _before_send(self, name: str, call_hash: str, stage: str) -> float:
        timeout = self._next_timeout(name)
        if timeout is None:
            raise _SendStopped
        self._recovery.mark_stage_possible(self.context, call_hash, stage)
        timeout = self._next_timeout(name)
        if timeout is None:
            raise _SendStopped
        return timeout

    def _before_read(self, name: str) -> float:
        timeout = self._next_timeout(name)
        if timeout is None:
            raise _SendStopped
        return timeout

    def _next_timeout(self, name: str) -> float | None:
        if self._stopped():
            return None
        spec = DEFAULT_TOOL_REGISTRY.get(name)
        assert spec is not None
        remaining = self.context.deadline_monotonic - self._monotonic()
        if remaining <= 0:
            return None
        return min(float(spec.timeout_seconds), remaining)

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
        elif type(arguments) is CaptureLocalObservationDraft:
            value = {"name": name, "resource_id": arguments.resource_id}
        elif type(arguments) is PublishArtifactObservationDraft:
            value = {
                "name": name,
                "artifact_id": arguments.artifact_id,
                "description": arguments.description,
                "kind": arguments.kind,
                "source_fact_ids": list(arguments.source_fact_ids),
            }
        elif type(arguments) is FinishStepDraft:
            value = {"name": name, "outcome_fact_id": arguments.outcome_fact_id}
        elif type(arguments) is ReadArtifactDraft:
            value = {"name": name, "artifact_id": arguments.artifact_id}
        else:
            raise ValueError("unsupported arguments")
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")

    def _key(self, call_id: str, stage: str) -> str:
        execution = hashlib.sha256(self.context.identity.execution_id.encode("ascii")).hexdigest()[:32]
        call = ToolRecoveryStore.call_hash(call_id)
        # Input changes keep the same execution/call/stage key so Server hashes also reject them.
        return f"td1-{execution}-{call}-{stage}"

    def _keys(self, call: ToolCall) -> dict[str, str]:
        if type(call.call_id) is not str or _CALL_ID.fullmatch(call.call_id) is None:
            return {}
        if call.name == "publish_observation":
            return {
                "artifact_key": self._key(call.call_id, "artifact"),
                "fact_key": self._key(call.call_id, "fact"),
            }
        if call.name == "capture_local_observation":
            return {"artifact_key": self._key(call.call_id, "artifact")}
        if call.name == "publish_artifact_observation":
            return {"fact_key": self._key(call.call_id, "fact")}
        if call.name == "finish_step":
            return {"step_key": self._key(call.call_id, "finish")}
        return {}

    def _lock_stopped_result(self, call: object) -> ToolResult:
        if (
            type(call) is ToolCall
            and type(call.call_id) is str
            and _CALL_ID.fullmatch(call.call_id) is not None
            and type(call.name) is str
            and call.name in {
                "capture_local_observation", "publish_artifact_observation",
                "publish_observation", "finish_step",
            }
        ):
            spec = DEFAULT_TOOL_REGISTRY.get(call.name)
            try:
                assert spec is not None
                arguments = spec.validate(call.arguments)
                if type(arguments) is ObservationDraft:
                    self._cheap_artifact_length(arguments)
                    self._validate_observation(arguments)
                elif type(arguments) is CaptureLocalObservationDraft:
                    self._cheap_artifact_length(arguments)
                elif type(arguments) is PublishArtifactObservationDraft:
                    PublishFactRequest.model_validate(
                        {
                            "description": arguments.description,
                            "kind": arguments.kind,
                            "source_fact_ids": list(arguments.source_fact_ids),
                            "artifact_ids": [arguments.artifact_id],
                        },
                        strict=True,
                    )
                elif type(arguments) is FinishStepDraft:
                    FinishStepRequest.model_validate(
                        {"outcome_fact_id": arguments.outcome_fact_id}, strict=True,
                    )
                else:
                    raise ValueError("unsupported stopped write")
            except (
                AssertionError,
                TypeError,
                ValueError,
                UnicodeError,
                _MissingResource,
                ToolRecoveryLimitExceeded,
            ):
                pass
            else:
                return self._result(
                    call,
                    "uncertain",
                    "execution stopped before the durable outcome could be checked",
                    **self._keys(call),
                )
        return self._result(
            call, "refusal", "execution tool context is no longer active",
        )

    def _stopped_replay(self, call: ToolCall, fingerprint: str) -> ToolResult:
        stages = self._recovery.recover_call(
            self.context, call.call_id, call.name, fingerprint,
        )
        if stages is not None and any(
            state in {"possibly_sent", "confirmed"} for state in stages.values()
        ):
            return self._result(
                call,
                "uncertain",
                "prior managed write outcome is uncertain after the context stopped",
                **self._keys(call),
            )
        return self._result(
            call,
            "refusal",
            "execution tool context is no longer active",
            **self._keys(call),
        )

    def _bound_conflict(self, call: ToolCall) -> ToolResult:
        return self._result(
            call, "refusal", "call_id was already bound to different tool input", **self._keys(call),
        )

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
        call: object,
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
        raw_call_id = getattr(call, "call_id", None)
        raw_name = getattr(call, "name", None)
        call_id = (
            raw_call_id
            if type(raw_call_id) is str and _CALL_ID.fullmatch(raw_call_id) is not None
            else "invalid"
        )
        name = raw_name if type(raw_name) is str and raw_name in _SUPPORTED_NAMES else "invalid"
        return ToolResult(
            call_id=call_id,
            name=name,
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
