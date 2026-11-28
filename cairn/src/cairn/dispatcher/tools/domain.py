from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from cairn.dispatcher.protocol.client import ExecuteIdentity

ArtifactKind = Literal["tool_output", "http_request", "http_response", "screenshot", "diagnostic"]
ArtifactRedaction = Literal["none", "credentials_removed"]
FactKind = Literal["observation", "inference", "negative_result", "execution_error"]
ToolStatus = Literal["success", "refusal", "uncertain"]


@dataclass(frozen=True, slots=True)
class HostObservationResource:
    """Immutable host snapshot exposed by opaque ID, never by path or URL."""

    resource_id: str
    content: bytes
    kind: ArtifactKind = "tool_output"
    media_type: str = "application/octet-stream"
    redaction: ArtifactRedaction = "none"
    max_length: int = 64 * 1024
    provenance: None = None


@dataclass(frozen=True, slots=True)
class ExecutionToolContext:
    project_id: str
    step_id: str
    identity: ExecuteIdentity
    deadline_monotonic: float
    max_calls: int
    max_artifact_bytes: int
    max_result_bytes: int
    cancellation: Callable[[], bool] | object | None = None
    observation_resources: tuple[HostObservationResource, ...] = ()


@dataclass(frozen=True, slots=True)
class ArtifactDraft:
    """Host-owned evidence. Provenance is intentionally unavailable in this slice."""

    content: bytes
    kind: ArtifactKind = "tool_output"
    media_type: str = "application/octet-stream"
    redaction: ArtifactRedaction = "none"
    provenance: None = None


@dataclass(frozen=True, slots=True)
class ObservationDraft:
    description: str
    artifact: ArtifactDraft
    kind: FactKind = "observation"
    source_fact_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_fact_ids", tuple(self.source_fact_ids))


@dataclass(frozen=True, slots=True)
class FinishStepDraft:
    outcome_fact_id: str


@dataclass(frozen=True, slots=True)
class ReadArtifactDraft:
    artifact_id: str


@dataclass(frozen=True, slots=True)
class CaptureLocalObservationDraft:
    resource_id: str


@dataclass(frozen=True, slots=True)
class PublishArtifactObservationDraft:
    artifact_id: str
    description: str
    kind: FactKind = "observation"
    source_fact_ids: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "source_fact_ids", tuple(self.source_fact_ids))


ToolArguments = (
    ObservationDraft | FinishStepDraft | ReadArtifactDraft
    | CaptureLocalObservationDraft | PublishArtifactObservationDraft
)


@dataclass(frozen=True, slots=True)
class ToolCall:
    call_id: str
    name: str
    arguments: ToolArguments


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    artifact_id: str
    kind: ArtifactKind
    media_type: str
    byte_length: int
    sha256: str
    key: str | None = None


@dataclass(frozen=True, slots=True)
class FactRef:
    fact_id: str
    key: str


@dataclass(frozen=True, slots=True)
class StepRef:
    step_id: str
    outcome_fact_id: str
    key: str


@dataclass(frozen=True, slots=True)
class ToolResult:
    call_id: str
    name: str
    status: ToolStatus
    diagnostic: str
    artifact: ArtifactRef | None = None
    fact: FactRef | None = None
    step: StepRef | None = None
    content: bytes | None = None
    artifact_key: str | None = None
    fact_key: str | None = None
    step_key: str | None = None
