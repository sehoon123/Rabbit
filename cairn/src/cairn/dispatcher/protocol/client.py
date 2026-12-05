from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
import base64
import hashlib
import json
import logging
import os
import re
import threading
import time
import uuid

from pydantic import TypeAdapter
import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict

from cairn.context_capacity import DecisionCapacityReport, SchedulingCapacityReport
from cairn.dispatcher.runtime.project_review import (
    ProjectInstance,
    ProjectReviewInterlock,
    project_review_refusal,
)
from cairn.server.models import (
    ArtifactMetadata,
    ArtifactProvenance,
    ConcludeResponse,
    DecisionState,
    DISPATCHER_LOCAL_REAP_SUPERVISOR,
    DispatcherLocalReapCandidate,
    Fact,
    FACT_TEST_FIELDS,
    FinishStepRequest,
    PlanCommit,
    PlanDeltaRequest,
    ProjectDetail,
    ProjectMeta,
    ProjectSummary,
    PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
    PublishFactRequest,
    ReconcileStepRequest,
    ReconcileStepResponse,
    RegisterArtifactRequest,
    RuntimeLifecycleEventRequest,
    RuntimeLifecycleEventResponse,
    Settings,
    Step,
    TEST_IDENTITY_FIELDS,
    TestResult,
)

LOG = logging.getLogger(__name__)
_GUARDED_RUNTIME_RESPONSE_SECONDS = 5.0
_GUARDED_RUNTIME_RESPONSE_BYTES = 64 * 1024


class ProtocolError(RuntimeError):
    def __init__(self, message: str, status_code: int, response_text: str = ""):
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text


_IJSON_MAX_INTEGER = 2**53 - 1
_MAX_ARTIFACT_BYTES = 8 * 1024 * 1024
_ARTIFACT_STREAM_CHUNK_BYTES = 64 * 1024
_STREAM_STOP_POLL_SECONDS = 0.01
_CANONICAL_INTEGER = re.compile(r"0|[1-9][0-9]*")
_SERVER_FACT_ID = re.compile(r"f[0-9]{3,19}")
_SQLITE_MAX_INTEGER = 2**63 - 1


def _valid_server_fact_id(value: str) -> bool:
    if _SERVER_FACT_ID.fullmatch(value) is None:
        return False
    counter = int(value[1:])
    return 1 <= counter <= _SQLITE_MAX_INTEGER and value == f"f{counter:03d}"


def _parse_canonical_integer(value: str) -> int:
    if not isinstance(value, str) or _CANONICAL_INTEGER.fullmatch(value) is None:
        raise ValueError("noncanonical integer")
    return int(value)


def _reject_artifact_content_redirect(
    response: requests.Response, **_kwargs: Any,
) -> requests.Response:
    if 300 <= response.status_code < 400 or "Location" in response.headers:
        response.close()
        raise ProtocolError("Artifact content redirects are forbidden", response.status_code)
    return response


def _reject_reconciliation_redirect(
    response: requests.Response, **_kwargs: Any,
) -> requests.Response:
    if 300 <= response.status_code < 400:
        response.close()
        raise ProtocolError("Reconciliation redirects are forbidden", response.status_code)
    return response


def _parse_canonical_timestamp(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("noncanonical timestamp")
    parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        raise ValueError("noncanonical timestamp")
    return value


@dataclass(frozen=True, slots=True)
class DecisionIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str
    knowledge_revision: int
    planning_revision: int
    event_seq: int
    snapshot_sha256: str

    @classmethod
    def from_headers(cls, headers: Mapping[str, str]) -> "DecisionIdentity":
        values = CaseInsensitiveDict(headers)
        try:
            execution_id = values["X-Rabbit-Execution-Id"]
            parsed_id = uuid.UUID(execution_id)
            project_epoch = _parse_canonical_integer(values["X-Rabbit-Project-Epoch"])
            generation = _parse_canonical_integer(values["X-Rabbit-Generation"])
            lease_expires_at = _parse_canonical_timestamp(values["X-Rabbit-Lease-Expires-At"])
            knowledge_revision = _parse_canonical_integer(values["X-Rabbit-Knowledge-Revision"])
            planning_revision = _parse_canonical_integer(values["X-Rabbit-Planning-Revision"])
            event_seq = _parse_canonical_integer(values["X-Rabbit-Event-Seq"])
            snapshot_sha256 = values["X-Rabbit-Snapshot-SHA256"]
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("claim response has malformed Decision identity headers") from exc
        revisions = (project_epoch, knowledge_revision, planning_revision, event_seq)
        if (
            str(parsed_id) != execution_id
            or generation < 1
            or any(value < 0 or value > _IJSON_MAX_INTEGER for value in revisions)
            or generation > _IJSON_MAX_INTEGER
            or len(snapshot_sha256) != 64
            or any(character not in "0123456789abcdef" for character in snapshot_sha256)
        ):
            raise ValueError("claim response has malformed Decision identity headers")
        return cls(
            execution_id,
            project_epoch,
            generation,
            lease_expires_at,
            knowledge_revision,
            planning_revision,
            event_seq,
            snapshot_sha256,
        )

    def same_fence(self, other: "DecisionIdentity") -> bool:
        return (
            self.execution_id,
            self.project_epoch,
            self.generation,
            self.knowledge_revision,
            self.planning_revision,
            self.event_seq,
            self.snapshot_sha256,
        ) == (
            other.execution_id,
            other.project_epoch,
            other.generation,
            other.knowledge_revision,
            other.planning_revision,
            other.event_seq,
            other.snapshot_sha256,
        )

    def request_headers(self) -> dict[str, str]:
        return {
            "X-Rabbit-Execution-Id": self.execution_id,
            "X-Rabbit-Project-Epoch": str(self.project_epoch),
            "X-Rabbit-Generation": str(self.generation),
        }

    def basis(self) -> dict[str, object]:
        return {
            "snapshot_sha256": self.snapshot_sha256,
            "knowledge_revision": self.knowledge_revision,
            "planning_revision": self.planning_revision,
            "event_seq": self.event_seq,
        }


@dataclass(frozen=True, slots=True)
class DecisionClaim:
    project: ProjectMeta
    identity: DecisionIdentity


def validate_decision_project_response(
    data: Any,
    headers: Mapping[str, str],
    *,
    project_id: str,
    expected: DecisionIdentity | None = None,
    worker: str | None = None,
    trigger: str | None = None,
    require_display: bool | None = None,
) -> tuple[ProjectMeta, DecisionIdentity]:
    identity = DecisionIdentity.from_headers(headers)
    project = ProjectMeta.model_validate(data, strict=True)
    if project.id != project_id or project.project_epoch != identity.project_epoch:
        raise ValueError("Decision project does not match identity")
    if expected is not None and not identity.same_fence(expected):
        raise ValueError("Decision response fence does not match request")
    if require_display is True:
        if (
            project.status != "active"
            or project.decide is None
            or project.decide.worker != worker
            or (trigger is not None and project.decide.trigger != trigger)
        ):
            raise ValueError("Decision response display does not match request")
    elif require_display is False and (
        project.status != "active" or project.decide is not None
    ):
        raise ValueError("Decision release response still has an active display")
    return project, identity


def validate_decision_state_response(
    data: Any,
    *,
    project_id: str,
    identity: DecisionIdentity,
    owner_actor: str = "service:dispatcher",
) -> DecisionState:
    fields = {
        "project_id", "execution_id", "owner_actor", "project_epoch", "generation",
        "status", "reason", "lease_expires_at", "current", "project_status",
    }
    if not isinstance(data, dict) or set(data) - {"cleanup_resolution"} != fields:
        raise ValueError("Decision state has malformed fields")
    state = DecisionState.model_validate(data, strict=True)
    if (
        state.project_id != project_id
        or state.execution_id != identity.execution_id
        or state.owner_actor != owner_actor
        or state.project_epoch != identity.project_epoch
        or state.generation != identity.generation
        or (state.status not in {"claimed", "running"} and state.current)
    ):
        raise ValueError("Decision state does not match request")
    if state.lease_expires_at is not None:
        _parse_canonical_timestamp(state.lease_expires_at)
    return state


def _validate_candidate_commit_results(
    raw: Any,
    commit: PlanCommit,
    identity: DecisionIdentity,
    delta: PlanDeltaRequest,
) -> None:
    has_results_field = isinstance(raw, dict) and "conflict_candidate_results" in raw
    # Every successful Apply consumes a terminal parent event.  This capacity
    # invariant applies even when the optional candidate-results field is
    # omitted because no candidates were submitted.
    knowledge_increase = commit.knowledge_revision - identity.knowledge_revision
    if knowledge_increase > commit.event_seq - identity.event_seq - 1:
        raise ValueError("PlanCommit knowledge increase leaves no pre-parent event slots")
    if not delta.conflict_candidates:
        if has_results_field or commit.conflict_candidate_results is not None:
            raise ValueError("PlanCommit returned unexpected conflict candidate results")
        return
    if not has_results_field or commit.conflict_candidate_results is None:
        raise ValueError("PlanCommit omitted conflict candidate results")

    results = commit.conflict_candidate_results
    submitted_pairs = [candidate.fact_ids for candidate in delta.conflict_candidates]
    if [result.fact_ids for result in results] != submitted_pairs:
        raise ValueError("PlanCommit conflict candidate coverage does not match request")

    result_event_seqs = [result.event_seq for result in results]
    if len(result_event_seqs) != len(set(result_event_seqs)):
        raise ValueError("conflict candidate results reuse an event sequence")

    recorded_event_seqs: list[int] = []
    historical_event_seqs: list[int] = []
    confirmed_event_seqs: list[int] = []
    for result in results:
        if result.status == "recorded":
            # The Server records the terminal Decision parent first.  Even when the
            # live event tip advanced after the frozen input, a child can therefore
            # never occupy either the input slot or its immediate successor.
            if result.event_seq < identity.event_seq + 2:
                raise ValueError("recorded conflict candidate event leaves no parent slot")
            recorded_event_seqs.append(result.event_seq)
        elif not 1 <= result.event_seq < identity.event_seq:
            raise ValueError("existing conflict candidate event is outside the frozen basis")
        else:
            historical_event_seqs.append(result.event_seq)
            if result.status == "already_confirmed":
                confirmed_event_seqs.append(result.event_seq)

    # Only historical confirmations consume knowledge and planning revisions.
    # Redundant model-candidate children advance E but legitimately leave K/P
    # unchanged, so already_recorded results are not bounded by those counters.
    confirmation_count = len(set(confirmed_event_seqs))
    if (
        confirmation_count > identity.knowledge_revision
        or confirmation_count > identity.planning_revision
    ):
        raise ValueError("historical conflict confirmations exceed the frozen basis")

    if recorded_event_seqs:
        if knowledge_increase > recorded_event_seqs[0] - identity.event_seq - 2:
            raise ValueError("PlanCommit knowledge increase leaves no pre-parent event slots")
        if recorded_event_seqs != list(range(
            recorded_event_seqs[0],
            recorded_event_seqs[0] + len(recorded_event_seqs),
        )):
            raise ValueError("recorded conflict candidate events are not consecutive")
        last_child_event_seq = recorded_event_seqs[-1]
        if commit.event_seq == last_child_event_seq:
            return
        if (
            commit.event_seq == last_child_event_seq + 1
            and delta.completion is not None
            and commit.project.status == "active"
        ):
            return
        raise ValueError("PlanCommit final event does not exactly cover candidate children")


def validate_plan_commit_response(
    data: Any,
    headers: Mapping[str, str],
    *,
    project_id: str,
    identity: DecisionIdentity,
    delta: PlanDeltaRequest,
) -> tuple[PlanCommit, DecisionIdentity]:
    commit = PlanCommit.model_validate(data, strict=True)
    returned = DecisionIdentity.from_headers(headers)
    expected_step_keys = {step.client_key for step in delta.steps}
    reported_step_keys = commit.created_steps.keys() | set(commit.skipped_duplicate_step_keys or [])
    expected_goal_keys = {
        change.client_key for change in delta.sub_goals if hasattr(change, "client_key")
    }
    if delta.no_op is not None and delta.no_op.kind == "terminal_limitation":
        expected_outcomes = {"incomplete"}
    elif delta.is_duplicate_only(commit.skipped_duplicate_step_keys):
        expected_outcomes = {"planned", "incomplete"}
    else:
        expected_outcomes = {"planned"}
    advances_planning = bool(commit.created_steps or delta.step_updates or delta.sub_goals or delta.completion)
    if (
        not returned.same_fence(identity)
        or commit.execution_id != identity.execution_id
        or commit.project.id != project_id
        or commit.project.decide is not None
        or commit.outcome not in expected_outcomes
        or reported_step_keys != expected_step_keys
        or set(commit.created_goals) != expected_goal_keys
        or commit.acknowledged_knowledge_revision != identity.knowledge_revision
        or commit.acknowledged_decision_event_seq != identity.event_seq
        or commit.planning_revision != identity.planning_revision + int(advances_planning)
        or commit.knowledge_revision < identity.knowledge_revision
        or commit.event_seq <= identity.event_seq
    ):
        raise ValueError("PlanCommit does not match submitted Decision")
    if delta.completion is not None and commit.project.status == "completed":
        if commit.project.project_epoch != identity.project_epoch + 1:
            raise ValueError("completed Project epoch does not match Decision")
    elif commit.project.status != "active" or commit.project.project_epoch != identity.project_epoch:
        raise ValueError("PlanCommit Project does not match Decision")
    _validate_candidate_commit_results(data, commit, identity, delta)
    return commit, returned


@dataclass(frozen=True, slots=True)
class ExecuteIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str

    @classmethod
    def from_headers(cls, headers: Mapping[str, str]) -> "ExecuteIdentity":
        values = CaseInsensitiveDict(headers)
        try:
            execution_id = values["X-Rabbit-Execution-Id"]
            project_epoch = _parse_canonical_integer(values["X-Rabbit-Project-Epoch"])
            generation = _parse_canonical_integer(values["X-Rabbit-Generation"])
            lease_expires_at = _parse_canonical_timestamp(values["X-Rabbit-Lease-Expires-At"])
            parsed_id = uuid.UUID(execution_id)
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("claim response has malformed Execute identity headers") from exc
        if str(parsed_id) != execution_id or project_epoch < 0 or generation < 1:
            raise ValueError("claim response has malformed Execute identity headers")
        return cls(execution_id, project_epoch, generation, lease_expires_at)

    def request_headers(self) -> dict[str, str]:
        return {
            "X-Rabbit-Execution-Id": self.execution_id,
            "X-Rabbit-Project-Epoch": str(self.project_epoch),
            "X-Rabbit-Generation": str(self.generation),
        }

    def same_execution(self, other: "ExecuteIdentity") -> bool:
        return (
            self.execution_id,
            self.project_epoch,
            self.generation,
        ) == (
            other.execution_id,
            other.project_epoch,
            other.generation,
        )


@dataclass(frozen=True, slots=True)
class ExecuteExecutionState:
    project_id: str
    step_id: str
    execution_id: str
    owner_actor: str
    project_epoch: int
    generation: int
    status: str
    current: bool
    project_status: str

    @property
    def historical_non_runnable(self) -> bool:
        return not self.current and self.status in {
            "succeeded", "failed", "rejected", "cancelled", "expired",
        }


def validate_execute_execution_state_response(
    data: Any,
    headers: Mapping[str, str],
    *,
    project_id: str,
    step_id: str,
    identity: ExecuteIdentity,
    owner_actor: str = "service:dispatcher",
) -> ExecuteExecutionState:
    fields = {
        "project_id", "step_id", "execution_id", "owner_actor", "project_epoch",
        "generation", "status", "current", "project_status",
    }
    if not isinstance(data, dict) or set(data) != fields:
        raise ValueError("Execute execution state has malformed fields")
    values = CaseInsensitiveDict(headers)
    try:
        header_execution_id = values["X-Rabbit-Execution-Id"]
        header_project_epoch = _parse_canonical_integer(
            values["X-Rabbit-Project-Epoch"]
        )
        header_generation = _parse_canonical_integer(values["X-Rabbit-Generation"])
        parsed_id = uuid.UUID(data["execution_id"])
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("Execute execution state has malformed identity") from exc
    state = ExecuteExecutionState(**data)
    if (
        type(state.project_id) is not str
        or type(state.step_id) is not str
        or type(state.execution_id) is not str
        or str(parsed_id) != state.execution_id
        or type(state.owner_actor) is not str
        or type(state.project_epoch) is not int
        or type(state.generation) is not int
        or type(state.status) is not str
        or type(state.current) is not bool
        or type(state.project_status) is not str
        or state.project_id != project_id
        or state.step_id != step_id
        or state.execution_id != identity.execution_id
        or state.owner_actor != owner_actor
        or state.project_epoch != identity.project_epoch
        or state.generation != identity.generation
        or header_execution_id != identity.execution_id
        or header_project_epoch != identity.project_epoch
        or header_generation != identity.generation
        or state.status not in {
            "claimed", "running", "succeeded", "failed", "rejected", "cancelled",
            "expired", "uncertain",
        }
        or state.project_status not in {"active", "stopped", "completed"}
        or not 0 <= state.project_epoch <= _IJSON_MAX_INTEGER
        or not 1 <= state.generation <= _IJSON_MAX_INTEGER
        or (state.status not in {"claimed", "running"} and state.current)
    ):
        raise ValueError("Execute execution state does not match request")
    return state


def validate_execute_command_headers(
    headers: Mapping[str, str], identity: ExecuteIdentity
) -> tuple[tuple[int, int, int], ExecuteIdentity]:
    values = CaseInsensitiveDict(headers)
    returned = ExecuteIdentity.from_headers(values)
    try:
        revisions = tuple(
            _parse_canonical_integer(values[name])
            for name in (
                "X-Rabbit-Knowledge-Revision",
                "X-Rabbit-Planning-Revision",
                "X-Rabbit-Event-Seq",
            )
        )
        replayed = values["X-Rabbit-Receipt-Replayed"]
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("response has malformed Execute command headers") from exc
    if (
        not returned.same_execution(identity)
        or any(value < 0 or value > _IJSON_MAX_INTEGER for value in revisions)
        or replayed not in {"true", "false"}
    ):
        raise ValueError("response has malformed Execute command headers")
    return revisions, returned


_STEP_FAILURE_FIELDS = frozenset({"outcome", "failure_reason", "failure_count"})
_STEP_OPTIONAL_FIELDS = TEST_IDENTITY_FIELDS | _STEP_FAILURE_FIELDS
_STEP_RESPONSE_REQUIRED_FIELDS = frozenset(
    field.alias or name for name, field in Step.model_fields.items()
) - _STEP_OPTIONAL_FIELDS


def _validate_step_response(data: Any, *, malformed_fields_message: str) -> Step:
    if (
        not isinstance(data, dict)
        or data.keys() - _STEP_OPTIONAL_FIELDS != _STEP_RESPONSE_REQUIRED_FIELDS
    ):
        raise ValueError(malformed_fields_message)
    # The model uses None for absence; on the wire, a present condition field is a list.
    if "test_condition_fact_ids" in data and data["test_condition_fact_ids"] is None:
        raise ValueError("Step response test_condition_fact_ids must be a list")
    return Step.model_validate(data, strict=True)


def validate_execute_heartbeat_response(
    data: Any, headers: Mapping[str, str], *, step_id: str, worker: str, identity: ExecuteIdentity,
) -> ExecuteIdentity:
    step = _validate_step_response(
        data, malformed_fields_message="Execute heartbeat Step fields are malformed",
    )
    _, renewed = validate_execute_command_headers(headers, identity)
    if (
        step.id != step_id or step.worker != worker or step.to is not None
        or step.concluded_at is not None or step.abandoned or step.last_heartbeat_at is None
        or _parse_canonical_timestamp(step.last_heartbeat_at) >= renewed.lease_expires_at
    ):
        raise ValueError("Execute heartbeat does not match the active Step")
    return renewed


def validate_reconcile_step_response(
    data: Any,
    headers: Mapping[str, str],
    *,
    project_id: str,
    step_id: str,
    identity: ExecuteIdentity,
    expected_project_epoch: int,
) -> ReconcileStepResponse:
    if not isinstance(data, dict) or set(data) != set(ReconcileStepResponse.model_fields):
        raise ValueError("Reconciliation response fields are malformed")
    result = ReconcileStepResponse.model_validate(data, strict=True)
    values = CaseInsensitiveDict(headers)
    try:
        execution_id = values["X-Rabbit-Execution-Id"]
        project_epoch = _parse_canonical_integer(values["X-Rabbit-Project-Epoch"])
        generation = _parse_canonical_integer(values["X-Rabbit-Generation"])
        knowledge_revision = _parse_canonical_integer(
            values["X-Rabbit-Knowledge-Revision"]
        )
        planning_revision = _parse_canonical_integer(
            values["X-Rabbit-Planning-Revision"]
        )
        event_seq = _parse_canonical_integer(values["X-Rabbit-Event-Seq"])
        replayed = values["X-Rabbit-Receipt-Replayed"]
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("Reconciliation response headers are malformed") from exc
    integers = (
        project_epoch,
        generation,
        knowledge_revision,
        planning_revision,
        event_seq,
    )
    if (
        execution_id != identity.execution_id
        or project_epoch != expected_project_epoch
        or generation != identity.generation + 2
        or any(value < 0 or value > _IJSON_MAX_INTEGER for value in integers)
        or replayed not in {"true", "false"}
        or result.project_id != project_id
        or result.step_id != step_id
        or result.execution_id != identity.execution_id
        or result.disposition != "retry_safe"
        or result.generation != generation
        or result.event_seq != event_seq
    ):
        raise ValueError("Reconciliation response does not match request")
    return result


def validate_artifact_metadata_response(
    data: Any,
    *,
    project_id: str,
    identity: ExecuteIdentity | None = None,
    submitted: RegisterArtifactRequest | None = None,
) -> ArtifactMetadata:
    if not isinstance(data, dict) or set(data) != set(ArtifactMetadata.model_fields):
        raise ValueError("Artifact metadata response fields are malformed")
    artifact = ArtifactMetadata.model_validate(data, strict=True)
    if artifact.project_id != project_id:
        raise ValueError("Artifact metadata Project does not match request")
    _parse_canonical_timestamp(artifact.created_at)
    if identity is not None and artifact.execution_id != identity.execution_id:
        raise ValueError("Artifact metadata execution does not match request")
    if submitted is not None:
        content = submitted.decoded_content()
        expected_provenance = (
            submitted.provenance.model_dump(mode="json")
            if submitted.provenance is not None
            else None
        )
        returned_provenance = (
            artifact.provenance.model_dump(mode="json")
            if artifact.provenance is not None
            else None
        )
        if (
            artifact.kind != submitted.kind
            or artifact.media_type != submitted.media_type
            or artifact.byte_length != len(content)
            or artifact.sha256 != hashlib.sha256(content).hexdigest()
            or artifact.redaction != submitted.redaction
            or returned_provenance != expected_provenance
        ):
            raise ValueError("Artifact metadata does not match registration request")
    return artifact


def validate_publish_fact_response(
    data: Any,
    *,
    step_id: str,
    identity: ExecuteIdentity,
    draft: PublishFactRequest,
) -> Fact:
    # Publish creates Facts without the conclude-only test fields.
    if not isinstance(data, dict) or data.keys() != Fact.model_fields.keys() - FACT_TEST_FIELDS:
        raise ValueError("Fact response fields are malformed")
    fact = Fact.model_validate(data, strict=True)
    if (
        not _valid_server_fact_id(fact.id)
        or fact.producer_step_id != step_id
        or fact.producer_execution_id != identity.execution_id
        or fact.description != draft.description
        or fact.kind != draft.kind
        or fact.source_fact_ids != sorted(draft.source_fact_ids)
        or fact.artifact_ids != sorted(draft.artifact_ids)
        or fact.created_at is None
    ):
        raise ValueError("Fact response does not match publish request")
    _parse_canonical_timestamp(fact.created_at)
    return fact


@dataclass(frozen=True, slots=True)
class SchedulingProjectDetail:
    project: ProjectDetail
    unclaimed_step_count: int
    reconciliation_required_count: int
    reconciliation_required_step_ids: tuple[str, ...]
    decision_trigger: str | None
    step_generations: dict[str, int] = field(default_factory=dict)
    authoritative_ordinary_step_generations: dict[str, int] = field(default_factory=dict)
    generation_map_complete: bool = False
    ordinary_step_page_offset: int = 0
    scheduling_snapshot_event_seq: int | None = None
    next_ordinary_step_offset: int | None = None
    pagination_supported: bool = False
    claim_receipt_replay_supported: bool = False

    @property
    def reconciliation_sample_complete(self) -> bool:
        return self.reconciliation_required_count <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT

    @property
    def ordinary_admission_complete(self) -> bool:
        return (
            self.generation_map_complete
            and len(self.authoritative_ordinary_step_generations)
                == self.unclaimed_step_count
        )


class SchedulingMetadataUnavailable(ValueError):
    def __init__(self, project: ProjectDetail):
        super().__init__("scheduling metadata is unavailable")
        self.project = project


class ProjectEvidenceProjectionUnavailable(ValueError):
    def __init__(self, project_id: str, *, status_code: int, code: str):
        super().__init__("project evidence projection is unavailable")
        self.project_id = project_id
        self.status_code = status_code
        self.code = code


class ProjectEvidenceHistoryInvalid(ProjectEvidenceProjectionUnavailable):
    def __init__(self, project_id: str):
        super().__init__(
            project_id,
            status_code=409,
            code="INVALID_EVIDENCE_HISTORY",
        )


class ProjectEvidenceProjectionTooLarge(ProjectEvidenceProjectionUnavailable):
    def __init__(
        self, project_id: str, *, capacity_report: SchedulingCapacityReport | None = None,
    ):
        super().__init__(
            project_id,
            status_code=413,
            code="EVIDENCE_PROJECTION_TOO_LARGE",
        )
        self.capacity_report = capacity_report


def validate_scheduling_project_response(
    data: Any,
    headers: Mapping[str, str],
    *,
    project_id: str,
    expected_page_offset: int | None = None,
    expected_snapshot_event_seq: int | None = None,
) -> SchedulingProjectDetail:
    project = ProjectDetail.model_validate(data, strict=True)
    if project.project.id != project_id:
        raise ValueError("scheduling metadata does not match ProjectDetail")

    values = CaseInsensitiveDict(headers)
    header_names = (
        "X-Rabbit-Scheduling-Unclaimed-Step-Count",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids",
        "X-Rabbit-Scheduling-Decision-Trigger",
    )
    if not any(name in values for name in header_names):
        raise SchedulingMetadataUnavailable(project)
    try:
        unclaimed_step_count = _parse_canonical_integer(values[header_names[0]])
        reconciliation_required_count = _parse_canonical_integer(values[header_names[1]])
        raw_step_ids = values[header_names[2]]
        reconciliation_required_step_ids = json.loads(raw_step_ids)
        raw_decision_trigger = values[header_names[3]]
        if raw_decision_trigger not in {"none", "initial", "knowledge", "event"}:
            raise ValueError("invalid Decision trigger")
        step_generations_present = (
            "X-Rabbit-Scheduling-Step-Generations" in values
        )
        generation_format_present = (
            "X-Rabbit-Scheduling-Step-Generations-Format" in values
        )
        raw_generation_format = values.get(
            "X-Rabbit-Scheduling-Step-Generations-Format", "",
        )
        if generation_format_present and raw_generation_format not in {
            "complete-v1", "claimable-v2",
        }:
            raise ValueError("invalid Step generation format")
        raw_step_generations = values.get(
            "X-Rabbit-Scheduling-Step-Generations", "{}",
        )
        step_generations = json.loads(raw_step_generations)
        page_offset_name = "X-Rabbit-Scheduling-Step-Page-Offset"
        snapshot_name = "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq"
        next_offset_name = "X-Rabbit-Scheduling-Step-Next-Offset"
        page_offset_present = page_offset_name in values
        snapshot_present = snapshot_name in values
        next_offset_present = next_offset_name in values
        if page_offset_present != snapshot_present or (
            next_offset_present and not page_offset_present
        ):
            raise ValueError("partial scheduling pagination metadata")
        pagination_supported = page_offset_present
        ordinary_step_page_offset = (
            _parse_canonical_integer(values[page_offset_name])
            if pagination_supported else 0
        )
        scheduling_snapshot_event_seq = (
            _parse_canonical_integer(values[snapshot_name])
            if pagination_supported else None
        )
        next_ordinary_step_offset = (
            _parse_canonical_integer(values[next_offset_name])
            if next_offset_present else None
        )
        claim_receipt_replay_format = values.get(
            "X-Rabbit-Scheduling-Claim-Receipt-Replay",
        )
        if claim_receipt_replay_format not in {None, "route-v1"}:
            raise ValueError("invalid claim receipt replay format")
        claim_receipt_replay_supported = (
            claim_receipt_replay_format == "route-v1"
        )
    except (
        KeyError, RecursionError, TypeError, ValueError, json.JSONDecodeError,
    ) as exc:
        raise ValueError("scheduling metadata is malformed") from exc
    expected_sample_size = min(
        reconciliation_required_count,
        PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
    )
    if (
        unclaimed_step_count < 0
        or reconciliation_required_count < 0
        or unclaimed_step_count > _IJSON_MAX_INTEGER
        or reconciliation_required_count > _IJSON_MAX_INTEGER
        or not isinstance(reconciliation_required_step_ids, list)
        or any(not isinstance(step_id, str) for step_id in reconciliation_required_step_ids)
        or len(reconciliation_required_step_ids) != expected_sample_size
        or reconciliation_required_step_ids != sorted(reconciliation_required_step_ids)
        or len(reconciliation_required_step_ids) != len(set(reconciliation_required_step_ids))
        or any(not step_id or len(step_id) > 256 for step_id in reconciliation_required_step_ids)
        or raw_step_ids != json.dumps(
            reconciliation_required_step_ids, separators=(",", ":"), ensure_ascii=True,
        )
        or ordinary_step_page_offset > _IJSON_MAX_INTEGER
        or (
            scheduling_snapshot_event_seq is not None
            and scheduling_snapshot_event_seq > _IJSON_MAX_INTEGER
        )
        or (
            next_ordinary_step_offset is not None
            and next_ordinary_step_offset > _IJSON_MAX_INTEGER
        )
        or (
            expected_page_offset is None
            and ordinary_step_page_offset != 0
        )
        or (
            expected_page_offset is not None
            and (
                not pagination_supported
                or ordinary_step_page_offset != expected_page_offset
                or expected_snapshot_event_seq is None
                or scheduling_snapshot_event_seq != expected_snapshot_event_seq
            )
        )
        or (
            pagination_supported
            and raw_generation_format != "claimable-v2"
        )
        or (
            pagination_supported
            and ordinary_step_page_offset > 0
            and ordinary_step_page_offset >= unclaimed_step_count
        )
    ):
        raise ValueError("scheduling metadata is malformed")

    step_by_id = {step.id: step for step in project.steps}
    if any(step_id not in step_by_id for step_id in reconciliation_required_step_ids):
        raise ValueError("scheduling metadata does not match ProjectDetail")
    body_reconciliation_step_ids = project.reconciliation_required_step_ids
    body_reconciliation_present = (
        "reconciliation_required_step_ids" in project.model_fields_set
    )
    if (
        body_reconciliation_present
        and (
            reconciliation_required_count != len(body_reconciliation_step_ids)
            or reconciliation_required_step_ids
                != body_reconciliation_step_ids[
                    :PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
                ]
        )
        or (
            not body_reconciliation_present
            and raw_generation_format == "claimable-v2"
            and reconciliation_required_count > 0
        )
    ):
        raise ValueError("scheduling metadata does not match ProjectDetail")
    candidate_ids = {
        step.id for step in project.steps
        if step.to is None
        and step.worker is None
        and step.concluded_at is None
        and not step.abandoned
    }
    sampled_ids = set(reconciliation_required_step_ids)
    if not sampled_ids <= candidate_ids | {
        step.id for step in project.steps if step.abandoned
    }:
        raise ValueError("scheduling metadata does not match ProjectDetail")
    visible_unclaimed = candidate_ids - sampled_ids
    sample_complete = (
        reconciliation_required_count <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
    )
    ordered_visible_unclaimed_ids = [
        step.id for step in sorted(
            (step for step in project.steps if step.id in visible_unclaimed),
            key=lambda step: (-step.priority, step.created_at, step.id),
        )
    ]
    if raw_generation_format == "claimable-v2":
        body_reconciliation_ids = set(body_reconciliation_step_ids)
        claimable_visible_unclaimed = visible_unclaimed - body_reconciliation_ids
        ordered_claimable_visible_ids = [
            step_id for step_id in ordered_visible_unclaimed_ids
            if step_id in claimable_visible_unclaimed
        ]
        generation_ids = list(step_generations) if isinstance(step_generations, dict) else []
        reconciliation_generation_ids = (
            list(reconciliation_required_step_ids) if sample_complete else []
        )
        ordinary_generation_ids = generation_ids[len(reconciliation_generation_ids):]
        ordinary_generation_id_set = set(ordinary_generation_ids)
        if (
            not step_generations_present
            or not isinstance(step_generations, dict)
            or any(
                not isinstance(step_id, str)
                or not step_id
                or len(step_id) > 256
                or step_id not in claimable_visible_unclaimed | sampled_ids
                or type(generation) is not int
                or generation < 0
                or generation > _IJSON_MAX_INTEGER
                for step_id, generation in step_generations.items()
            )
            or raw_step_generations != json.dumps(
                step_generations, separators=(",", ":"), ensure_ascii=True,
            )
            or generation_ids[:len(reconciliation_generation_ids)]
            != reconciliation_generation_ids
            or any(
                step_id not in claimable_visible_unclaimed
                for step_id in ordinary_generation_ids
            )
            or len(ordinary_generation_ids) != min(
                max(unclaimed_step_count - ordinary_step_page_offset, 0),
                PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
            )
            or ordinary_generation_ids != [
                step_id for step_id in ordered_claimable_visible_ids
                if step_id in ordinary_generation_id_set
            ]
            or unclaimed_step_count > len(claimable_visible_unclaimed)
            or (
                not pagination_supported
                and unclaimed_step_count > len(ordinary_generation_ids)
            )
            or (
                pagination_supported
                and next_ordinary_step_offset != (
                    ordinary_step_page_offset + len(ordinary_generation_ids)
                    if ordinary_step_page_offset + len(ordinary_generation_ids)
                    < unclaimed_step_count
                    else None
                )
            )
        ):
            raise ValueError("scheduling metadata is malformed")
        return SchedulingProjectDetail(
            project=project,
            unclaimed_step_count=unclaimed_step_count,
            reconciliation_required_count=reconciliation_required_count,
            reconciliation_required_step_ids=tuple(reconciliation_required_step_ids),
            step_generations=step_generations,
            authoritative_ordinary_step_generations={
                step_id: step_generations[step_id]
                for step_id in ordinary_generation_ids
            } if sample_complete else {},
            generation_map_complete=sample_complete,
            decision_trigger=None if raw_decision_trigger == "none" else raw_decision_trigger,
            ordinary_step_page_offset=ordinary_step_page_offset,
            scheduling_snapshot_event_seq=scheduling_snapshot_event_seq,
            next_ordinary_step_offset=next_ordinary_step_offset,
            pagination_supported=pagination_supported,
            claim_receipt_replay_supported=claim_receipt_replay_supported,
        )

    ordinary_generation_ids = (
        ordered_visible_unclaimed_ids[:PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT]
    )
    expected_generation_ids = [
        *(reconciliation_required_step_ids if sample_complete else []),
        *ordinary_generation_ids,
    ]
    allowed_generation_ids = visible_unclaimed | (
        sampled_ids if sample_complete else set()
    )
    if (
        raw_generation_format == "complete-v1"
        and (not step_generations_present or not sample_complete)
    ):
        raise ValueError("complete Step generation map is contradictory")
    if step_generations_present and (
        not isinstance(step_generations, dict)
        or any(
            not isinstance(step_id, str)
            or not step_id
            or len(step_id) > 256
            or step_id not in allowed_generation_ids
            or type(generation) is not int
            or generation < 0
            or generation > _IJSON_MAX_INTEGER
            for step_id, generation in step_generations.items()
        )
        or raw_step_generations != json.dumps(
            step_generations, separators=(",", ":"), ensure_ascii=True,
        )
        or (
            sample_complete
            and (
                raw_generation_format == "complete-v1"
                and list(step_generations) != expected_generation_ids
                or raw_generation_format != "complete-v1"
                and list(step_generations) not in (
                    expected_generation_ids,
                    ordinary_generation_ids,
                )
            )
        )
        or (
            not sample_complete
            and (
                len(step_generations) != min(
                    unclaimed_step_count,
                    PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
                )
                or list(step_generations) != [
                    step_id for step_id in ordered_visible_unclaimed_ids
                    if step_id in step_generations
                ]
            )
        )
    ):
        raise ValueError("scheduling metadata is malformed")
    if sample_complete:
        counts_match = unclaimed_step_count == len(visible_unclaimed)
    else:
        cutoff = reconciliation_required_step_ids[-1]
        eligible_after_cutoff = {step_id for step_id in candidate_ids if step_id > cutoff}
        abandoned_after_cutoff = {
            step.id for step in project.steps if step.abandoned and step.id > cutoff
        }
        definite_unclaimed = visible_unclaimed - eligible_after_cutoff
        omitted_quarantines = reconciliation_required_count - len(sampled_ids)
        candidate_quarantines = len(visible_unclaimed) - unclaimed_step_count
        omitted_abandoned = omitted_quarantines - candidate_quarantines
        counts_match = (
            len(definite_unclaimed) <= unclaimed_step_count
            and 0 <= candidate_quarantines <= len(eligible_after_cutoff)
            and 0 <= omitted_abandoned <= len(abandoned_after_cutoff)
        )
    if not counts_match:
        raise ValueError("scheduling metadata does not match ProjectDetail")
    generation_map_complete = bool(
        step_generations_present
        and raw_generation_format == "complete-v1"
        and sample_complete
        and list(step_generations) == expected_generation_ids
    )
    authoritative_ordinary_step_generations = (
        {
            step_id: step_generations[step_id]
            for step_id in ordinary_generation_ids
        }
        if generation_map_complete
        else {}
    )
    return SchedulingProjectDetail(
        project=project,
        unclaimed_step_count=unclaimed_step_count,
        reconciliation_required_count=reconciliation_required_count,
        reconciliation_required_step_ids=tuple(reconciliation_required_step_ids),
        step_generations=step_generations,
        authoritative_ordinary_step_generations=authoritative_ordinary_step_generations,
        generation_map_complete=generation_map_complete,
        decision_trigger=None if raw_decision_trigger == "none" else raw_decision_trigger,
        ordinary_step_page_offset=ordinary_step_page_offset,
        scheduling_snapshot_event_seq=scheduling_snapshot_event_seq,
        next_ordinary_step_offset=next_ordinary_step_offset,
        pagination_supported=pagination_supported,
        claim_receipt_replay_supported=claim_receipt_replay_supported,
    )


def validate_finish_step_response(
    data: Any,
    *,
    step_id: str,
    finish: FinishStepRequest,
) -> Step:
    step = _validate_step_response(data, malformed_fields_message="Step response fields are malformed")
    if (
        step.id != step_id
        or step.to != finish.outcome_fact_id
        or step.concluded_at is None
        or step.last_heartbeat_at != step.concluded_at
        or step.abandoned is not False
        or step.worker is None
        or not step.worker.strip()
    ):
        raise ValueError("Step response does not match finish request")
    _parse_canonical_timestamp(step.concluded_at)
    return step


@dataclass(slots=True)
class ApiResult:
    status_code: int
    data: Any | None = None
    text: str = ""
    headers: CaseInsensitiveDict[str] = field(default_factory=CaseInsensitiveDict)
    uncertain: bool = False

    def __post_init__(self) -> None:
        self.headers = CaseInsensitiveDict(self.headers)

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300 and not self.uncertain


def _project_evidence_projection_unavailable(
    status_code: int,
    data: Any,
    project_id: str,
) -> ProjectEvidenceProjectionUnavailable | None:
    detail = data.get("detail") if isinstance(data, dict) else None
    if not isinstance(detail, dict):
        return None
    code = detail.get("code")
    if status_code == 409 and code == "INVALID_EVIDENCE_HISTORY":
        return ProjectEvidenceHistoryInvalid(project_id)
    if status_code == 413 and code == "EVIDENCE_PROJECTION_TOO_LARGE":
        try:
            report = SchedulingCapacityReport.model_validate(detail.get("capacity_report"))
        except ValueError:
            report = None
        return ProjectEvidenceProjectionTooLarge(project_id, capacity_report=report)
    return None


def _retry_command(
    first: ApiResult,
    send: Callable[[], ApiResult],
    transport_attempts: int,
) -> ApiResult:
    if transport_attempts == 1 or not (
        first.status_code == 0 or first.uncertain or first.status_code >= 500
    ):
        return first
    retried = send()
    if not retried.ok:
        # A later rejection cannot prove that the uncertain first write did not commit.
        retried.uncertain = True
    return retried


class CairnClient:
    def __init__(
        self,
        base_url: str,
        timeout: float = 10.0,
        internal_token: str | None = None,
        *,
        dispatcher_local_reap: bool = False,
        project_review: ProjectReviewInterlock | None = None,
    ):
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._dispatcher_local_reap = dispatcher_local_reap
        self._project_review = project_review
        self._internal_token = (
            internal_token
            if internal_token is not None
            else os.environ.get("CAIRN_INTERNAL_TOKEN")
        )
        self._summary_adapter = TypeAdapter(list[ProjectSummary])
        self._runtime_event_adapter = TypeAdapter(RuntimeLifecycleEventRequest)
        self._plan_delta_adapter = TypeAdapter(PlanDeltaRequest)
        self._artifact_adapter = TypeAdapter(RegisterArtifactRequest)
        self._publish_fact_adapter = TypeAdapter(PublishFactRequest)
        self._finish_step_adapter = TypeAdapter(FinishStepRequest)
        self._reconcile_step_adapter = TypeAdapter(ReconcileStepRequest)
        self._local = threading.local()
        self._sessions: dict[int, requests.Session] = {}
        self._sessions_lock = threading.Lock()

    def close(self) -> None:
        with self._sessions_lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            session.close()

    # ── Project CRUD ───────────────────────────────────────────────────

    def list_projects(self) -> list[ProjectSummary]:
        response = self._session().get(self._url("/projects"), timeout=self._timeout)
        response.raise_for_status()
        return self._summary_adapter.validate_python(response.json())

    def stop_project_for_review(self, summary: ProjectSummary) -> ApiResult:
        """Send one ordinary authenticated Stop; a stopped reply is not cleanup proof."""
        binding = f"{summary.id}\0{summary.created_at}\0{summary.project_epoch}"
        key = "project-review-stop:" + hashlib.sha256(binding.encode("utf-8")).hexdigest()
        result = self._request_json(
            "PUT", f"/projects/{summary.id}/status", json={"status": "stopped"},
            headers={
                "Idempotency-Key": key,
                "X-Rabbit-Expected-Project-Epoch": str(summary.project_epoch),
            },
            allow_redirects=False,
            reconciliation_redirect_policy=True,
        )
        if result.ok:
            try:
                stopped = ProjectMeta.model_validate(result.data, strict=True)
                if (
                    result.status_code != 200 or stopped.id != summary.id
                    or stopped.created_at != summary.created_at or stopped.status != "stopped"
                    or stopped.project_epoch != summary.project_epoch + 1
                ):
                    raise ValueError("Stop response does not match the held project epoch")
            except ValueError:
                result.uncertain = True
        return result

    def get_project(self, project_id: str) -> ProjectDetail:
        response = self._session().get(self._url(f"/projects/{project_id}"), timeout=self._timeout)
        response.raise_for_status()
        return ProjectDetail.model_validate(response.json())

    def get_project_without_evidence(self, project_id: str) -> ProjectDetail:
        response = self._session().get(
            self._url(f"/projects/{project_id}"),
            params={"include_evidence": "false"},
            timeout=self._timeout,
        )
        response.raise_for_status()
        project = ProjectDetail.model_validate(response.json(), strict=True)
        if project.evidence is not None:
            raise ValueError("evidence-free ProjectDetail unexpectedly included evidence")
        return project

    def _get_project_scheduling_page(
        self,
        project_id: str,
        *,
        params: dict[str, str] | None = None,
        expected_page_offset: int | None = None,
        expected_snapshot_event_seq: int | None = None,
    ) -> SchedulingProjectDetail:
        response = self._session().get(
            self._url(f"/projects/{project_id}"),
            params=params,
            timeout=self._timeout,
        )
        if response.status_code in {409, 413}:
            projection_error = _project_evidence_projection_unavailable(
                response.status_code, self._response_json(response).data, project_id,
            )
            if projection_error is not None:
                raise projection_error
        response.raise_for_status()
        try:
            return validate_scheduling_project_response(
                response.json(),
                response.headers,
                project_id=project_id,
                expected_page_offset=expected_page_offset,
                expected_snapshot_event_seq=expected_snapshot_event_seq,
            )
        except RecursionError as exc:
            raise ValueError("scheduling response is recursively malformed") from exc

    def get_project_for_scheduling(self, project_id: str) -> SchedulingProjectDetail:
        return self._get_project_scheduling_page(project_id)

    def report_scheduling_capacity(
        self, project_id: str, report: SchedulingCapacityReport,
    ) -> ApiResult:
        return self._post_without_redirects(
            f"/projects/{project_id}/scheduling/capacity-report",
            json=report.model_dump(mode="json"), headers={},
        )

    def get_project_scheduling_page(
        self,
        project_id: str,
        *,
        offset: int,
        event_seq: int,
    ) -> SchedulingProjectDetail:
        if (
            type(offset) is not int
            or not 0 < offset <= _IJSON_MAX_INTEGER
            or offset % PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT != 0
            or type(event_seq) is not int
            or not 0 <= event_seq <= _IJSON_MAX_INTEGER
        ):
            raise ValueError("scheduling continuation identity is invalid")
        return self._get_project_scheduling_page(
            project_id,
            params={
                "scheduling_step_offset": str(offset),
                "scheduling_step_event_seq": str(event_seq),
            },
            expected_page_offset=offset,
            expected_snapshot_event_seq=event_seq,
        )

    def get_settings(self) -> Settings:
        response = self._session().get(self._url("/settings"), timeout=self._timeout)
        response.raise_for_status()
        return Settings.model_validate(response.json())

    def export_project(self, project_id: str) -> str:
        response = self._session().get(
            self._url(f"/projects/{project_id}/export"),
            params={"format": "yaml"},
            timeout=self._timeout,
        )
        response.raise_for_status()
        return response.text

    # ── Automated Decision ─────────────────────────────────────────────

    def claim_decision(
        self,
        project_id: str,
        worker: str,
        trigger: str,
        idempotency_key: str,
    ) -> ApiResult:
        path = f"/projects/{project_id}/decisions/claim"
        body = {"worker": worker, "trigger": trigger}
        headers = {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    project, identity = validate_decision_project_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        worker=worker,
                        trigger=trigger,
                        require_display=True,
                    )
                    result.data = DecisionClaim(project=project, identity=identity)
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    def get_decision_snapshot(
        self, project_id: str, identity: DecisionIdentity,
    ) -> bytes:
        path = f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot"

        def request():
            try:
                return self._session().get(
                    self._url(path), headers=identity.request_headers(), timeout=self._timeout,
                )
            except requests.RequestException as exc:
                LOG.warning("请求失败 method=GET path=%s 错误=%s", path, exc)
                return None

        last_error: ProtocolError | None = None
        for _attempt in range(2):
            response = request()
            if response is None:
                last_error = ProtocolError("Decision snapshot transport failed", 0)
                continue
            if response.status_code >= 500:
                last_error = ProtocolError(
                    "Decision snapshot server failure", response.status_code, response.text,
                )
                continue
            if not 200 <= response.status_code < 300:
                raise ProtocolError(
                    "Decision snapshot request rejected", response.status_code, response.text,
                )
            content = bytes(response.content)
            try:
                response_headers = CaseInsensitiveDict(response.headers)
                if not response_headers.get("content-type", "").startswith("application/json"):
                    raise ValueError("unexpected snapshot content type")
                headers = dict(response_headers)
                headers["X-Rabbit-Lease-Expires-At"] = identity.lease_expires_at
                returned = DecisionIdentity.from_headers(headers)
                snapshot = ProjectDetail.model_validate_json(content, strict=True)
                if (
                    snapshot.project.id != project_id
                    or snapshot.project.project_epoch != identity.project_epoch
                ):
                    raise ValueError("snapshot project mismatch")
                if (
                    not returned.same_fence(identity)
                    or hashlib.sha256(content).hexdigest() != identity.snapshot_sha256
                ):
                    raise ValueError("identity or digest mismatch")
            except ValueError:
                last_error = ProtocolError(
                    "Decision snapshot response is malformed", 200, response.text,
                )
                continue
            return content
        assert last_error is not None
        raise last_error

    def get_decision_state(
        self, project_id: str, identity: DecisionIdentity,
    ) -> ApiResult:
        path = f"/projects/{project_id}/decisions/{identity.execution_id}/state"
        try:
            response = self._session().get(
                self._url(path),
                headers=identity.request_headers(),
                timeout=self._timeout,
                allow_redirects=False,
                hooks={"response": _reject_reconciliation_redirect},
            )
        except ProtocolError as exc:
            if 300 <= exc.status_code < 400:
                return ApiResult(
                    status_code=exc.status_code,
                    text=exc.response_text,
                    uncertain=False,
                )
            raise
        except requests.RequestException as exc:
            return ApiResult(0, text=str(exc))
        result = self._response_json(response)
        if result.ok:
            try:
                result.data = validate_decision_state_response(
                    result.data, project_id=project_id, identity=identity,
                )
            except ValueError:
                result.uncertain = True
        return result

    def get_execute_execution_state(
        self,
        project_id: str,
        step_id: str,
        identity: ExecuteIdentity,
    ) -> ApiResult:
        path = f"/projects/{project_id}/executions/{identity.execution_id}/state"
        try:
            response = self._session().get(
                self._url(path),
                headers=identity.request_headers(),
                timeout=self._timeout,
                allow_redirects=False,
                hooks={"response": _reject_reconciliation_redirect},
            )
        except ProtocolError as exc:
            if 300 <= exc.status_code < 400:
                return ApiResult(
                    status_code=exc.status_code,
                    text=exc.response_text,
                    uncertain=False,
                )
            raise
        except requests.RequestException as exc:
            return ApiResult(0, text=str(exc))
        result = self._response_json(response)
        if result.status_code == 200 and not result.uncertain:
            try:
                result.data = validate_execute_execution_state_response(
                    result.data,
                    result.headers,
                    project_id=project_id,
                    step_id=step_id,
                    identity=identity,
                )
            except ValueError:
                result.uncertain = True
        elif 200 <= result.status_code < 300:
            # Exact execution-state authority is defined only by a direct 200.
            result.uncertain = True
        return result

    def heartbeat_decision(
        self,
        project_id: str,
        worker: str,
        identity: DecisionIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        key = idempotency_key or uuid.uuid4().hex
        return self._retry_decision_command(
            project_id,
            f"/projects/{project_id}/decisions/{identity.execution_id}/heartbeat",
            {"worker": worker},
            identity,
            key,
            require_display=True,
            allow_redirects=False,
        )

    def report_decision_capacity(
        self, project_id: str, identity: DecisionIdentity, report: DecisionCapacityReport,
    ) -> ApiResult:
        return self._post_without_redirects(
            f"/projects/{project_id}/decisions/{identity.execution_id}/capacity-report",
            json=report.model_dump(mode="json"), headers=identity.request_headers(),
        )

    def release_decision(
        self,
        project_id: str,
        worker: str,
        identity: DecisionIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        return self._retry_decision_command(
            project_id,
            f"/projects/{project_id}/decisions/{identity.execution_id}/release",
            {"worker": worker},
            identity,
            idempotency_key,
            require_display=False,
        )

    def apply_plan(
        self,
        project_id: str,
        identity: DecisionIdentity,
        delta: PlanDeltaRequest | dict[str, Any],
        idempotency_key: str,
    ) -> ApiResult:
        validated = self._plan_delta_adapter.validate_python(delta, strict=True)
        body = validated.model_dump(mode="json", by_alias=True)
        if body["basis"] != identity.basis():
            raise ValueError("PlanDelta basis does not match Decision identity")
        serialized_body = json.dumps(
            body,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        path = f"/projects/{project_id}/decisions/{identity.execution_id}/apply"
        headers = identity.request_headers() | {
            "Idempotency-Key": idempotency_key,
            "Content-Type": "application/json",
        }

        def request() -> ApiResult:
            review_instance = self._review_instance_for_path(path)
            try:
                response = self._session().request(
                    "POST",
                    self._url(path),
                    data=serialized_body,
                    headers=headers,
                    timeout=self._timeout,
                )
            except requests.RequestException as exc:
                LOG.warning("请求失败 method=POST path=%s 错误=%s", path, exc)
                result = ApiResult(status_code=0, text=str(exc))
            else:
                result = self._response_json(response)
                self._observe_project_review_refusal(review_instance, result)
            if result.ok:
                try:
                    commit, _returned = validate_plan_commit_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        identity=identity,
                        delta=validated,
                    )
                    result.data = commit
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    def _retry_decision_command(
        self,
        project_id: str,
        path: str,
        body: dict[str, Any],
        identity: DecisionIdentity,
        idempotency_key: str,
        *,
        require_display: bool,
        allow_redirects: bool = True,
    ) -> ApiResult:
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            result = (
                self._request_json("POST", path, json=body, headers=headers) if allow_redirects
                else self._post_without_redirects(path, json=body, headers=headers)
            )
            if result.ok:
                try:
                    project, _returned = validate_decision_project_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        expected=identity,
                        worker=body["worker"],
                        require_display=require_display,
                    )
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    # ── Compatibility Decide (was Reason) ─────────────────────────────

    def claim_decide(self, project_id: str, worker: str, trigger: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/claim",
                                  json={"worker": worker, "trigger": trigger})

    def decide_heartbeat(self, project_id: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/heartbeat",
                                  json={"worker": worker})

    def release_decide(self, project_id: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/release",
                                  json={"worker": worker})

    # Backward compat
    claim_reason = claim_decide
    reason_heartbeat = decide_heartbeat
    release_reason = release_decide

    # ── Managed Artifacts ──────────────────────────────────────────────

    def register_artifact(
        self,
        project_id: str,
        kind: str,
        media_type: str,
        content: bytes,
        redaction: str,
        provenance: ArtifactProvenance | dict[str, Any] | None,
        identity: ExecuteIdentity,
        idempotency_key: str,
        *,
        transport_attempts: int = 2,
        timeout: float | None = None,
        send_guard: Callable[[], float] | None = None,
        allow_redirects: bool = True,
    ) -> ApiResult:
        if transport_attempts not in {1, 2}:
            raise ValueError("transport_attempts must be 1 or 2")
        if type(content) is not bytes:
            raise ValueError("Artifact content must be bytes")
        if len(content) > _MAX_ARTIFACT_BYTES:
            raise ValueError("Artifact content exceeds 8 MiB")
        request = self._artifact_adapter.validate_python(
            {
                "kind": kind,
                "media_type": media_type,
                "content_base64": base64.b64encode(content).decode("ascii"),
                "redaction": redaction,
                "provenance": (
                    provenance.model_dump(mode="json")
                    if isinstance(provenance, ArtifactProvenance)
                    else provenance
                ),
            },
            strict=True,
        )
        body = request.model_dump(mode="json")
        path = f"/projects/{project_id}/artifacts"
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def send() -> ApiResult:
            kwargs: dict[str, Any] = {}
            if timeout is not None:
                kwargs["timeout"] = timeout
            if send_guard is not None:
                kwargs["send_guard"] = send_guard
            if not allow_redirects:
                kwargs["allow_redirects"] = False
            result = self._request_json("POST", path, json=body, headers=headers, **kwargs)
            if result.status_code == 201 and not result.uncertain:
                try:
                    artifact = validate_artifact_metadata_response(
                        result.data,
                        project_id=project_id,
                        identity=identity,
                        submitted=request,
                    )
                    revisions, returned = validate_execute_command_headers(
                        result.headers, identity,
                    )
                    if revisions[2] < 1:
                        raise ValueError("Artifact registration event sequence is invalid")
                    if returned.lease_expires_at <= artifact.created_at:
                        raise ValueError("Artifact registration lease does not extend past command time")
                    result.data = artifact
                except ValueError:
                    result.uncertain = True
            elif result.ok:
                result.uncertain = True
            return result

        return _retry_command(send(), send, transport_attempts)

    def put_execution_trace(
        self,
        project_id: str,
        execution_id: str,
        content: bytes,
    ) -> ApiResult:
        if type(content) is not bytes or not content or len(content) > 256 * 1024:
            raise ValueError("Execution trace must be 1..262144 bytes")
        path = f"/projects/{project_id}/executions/{execution_id}/trace"
        headers = {"Content-Type": "application/vnd.rabbit.execution-trace+json"}

        def send() -> ApiResult:
            try:
                response = self._session().put(
                    self._url(path),
                    data=content,
                    headers=headers,
                    timeout=self._timeout,
                    allow_redirects=False,
                    hooks={"response": _reject_artifact_content_redirect},
                )
            except requests.RequestException as exc:
                LOG.warning("请求失败 method=PUT path=%s 错误=%s", path, exc)
                return ApiResult(status_code=0, text=str(exc))
            result = self._response_json(response)
            if result.status_code in {200, 201} and not result.uncertain:
                try:
                    artifact = validate_artifact_metadata_response(
                        result.data,
                        project_id=project_id,
                    )
                    if (
                        artifact.execution_id != execution_id
                        or artifact.kind != "diagnostic"
                        or artifact.media_type != "application/vnd.rabbit.execution-trace+json"
                        or artifact.redaction != "credentials_removed"
                        or artifact.provenance is not None
                    ):
                        raise ValueError("Execution trace Artifact metadata does not match request")
                    result.data = artifact
                except ValueError:
                    result.uncertain = True
            elif result.ok:
                result.uncertain = True
            return result

        return _retry_command(send(), send, 2)

    def get_artifact_metadata(
        self,
        project_id: str,
        artifact_id: str,
        *,
        timeout: float | None = None,
        allow_redirects: bool = True,
        send_guard: Callable[[], float] | None = None,
    ) -> ArtifactMetadata:
        path = f"/projects/{project_id}/artifacts/{artifact_id}"
        hooks = (
            None
            if allow_redirects
            else {"response": _reject_artifact_content_redirect}
        )
        try:
            session = self._session()
            if send_guard is None:
                response = session.get(
                    self._url(path),
                    timeout=self._timeout if timeout is None else timeout,
                    allow_redirects=allow_redirects,
                    hooks=hooks,
                )
            else:
                response = self._send_prepared(
                    session,
                    requests.Request("GET", self._url(path), hooks=hooks),
                    allow_redirects=allow_redirects,
                    stream=False,
                    send_guard=send_guard,
                )
        except requests.RequestException as exc:
            raise ProtocolError("Artifact metadata transport failed", 0, str(exc)) from exc
        if response.status_code != 200:
            raise ProtocolError(
                "Artifact metadata request rejected", response.status_code, response.text,
            )
        try:
            artifact = validate_artifact_metadata_response(
                response.json(), project_id=project_id,
            )
        except ValueError as exc:
            raise ProtocolError(
                "Artifact metadata response is malformed", response.status_code, response.text,
            ) from exc
        if artifact.artifact_id != artifact_id:
            raise ProtocolError("Artifact metadata ID does not match request", response.status_code)
        return artifact

    def get_artifact_content(
        self,
        project_id: str,
        artifact_id: str,
        *,
        expected_metadata: ArtifactMetadata | None = None,
        timeout: float | None = None,
        active: Callable[[], bool] | None = None,
        send_guard: Callable[[], float] | None = None,
    ) -> bytes:
        if active is not None and not active():
            raise ProtocolError("Artifact content read stopped", 0)
        metadata = expected_metadata or (
            self.get_artifact_metadata(project_id, artifact_id)
            if timeout is None
            else self.get_artifact_metadata(project_id, artifact_id, timeout=timeout)
        )
        if (
            type(metadata) is not ArtifactMetadata
            or metadata.project_id != project_id
            or metadata.artifact_id != artifact_id
        ):
            raise ProtocolError("Expected Artifact metadata does not match request", 0)
        transport: dict[str, Any] = {}
        stop_latch = threading.Event()

        def operation_active() -> bool:
            return not stop_latch.is_set() and (active is None or active())

        def latched_send_guard() -> float:
            if not operation_active():
                raise ProtocolError("Artifact content read stopped", 0)
            guarded_timeout = (
                send_guard()
                if send_guard is not None
                else self._timeout if timeout is None else timeout
            )
            if not operation_active():
                raise ProtocolError("Artifact content read stopped", 0)
            return guarded_timeout

        def operation() -> bytes:
            path = f"/projects/{project_id}/artifacts/{artifact_id}/content"
            session = self._session()
            transport["session"] = session
            try:
                if send_guard is None:
                    response = session.get(
                        self._url(path),
                        timeout=self._timeout if timeout is None else timeout,
                        stream=True,
                        allow_redirects=False,
                        hooks={"response": _reject_artifact_content_redirect},
                    )
                else:
                    response = self._send_prepared(
                        session,
                        requests.Request(
                            "GET",
                            self._url(path),
                            hooks={"response": _reject_artifact_content_redirect},
                        ),
                        allow_redirects=False,
                        stream=True,
                        send_guard=latched_send_guard,
                    )
            except requests.RequestException as exc:
                raise ProtocolError("Artifact content transport failed", 0, str(exc)) from exc
            transport["response"] = response
            if response.status_code != 200:
                response.close()
                raise ProtocolError("Artifact content request rejected", response.status_code)
            headers = CaseInsensitiveDict(response.headers)
            try:
                length = _parse_canonical_integer(headers["Content-Length"])
            except (KeyError, TypeError, ValueError) as exc:
                response.close()
                raise ProtocolError(
                    "Artifact content headers are malformed", response.status_code,
                ) from exc
            if (
                not 0 <= length <= _MAX_ARTIFACT_BYTES
                or length != metadata.byte_length
                or headers.get("Content-Type") != metadata.media_type
                or headers.get("X-Content-SHA256") != metadata.sha256
                or headers.get("ETag") != f'"{metadata.sha256}"'
                or headers.get("X-Content-Type-Options") != "nosniff"
                or headers.get("Content-Disposition")
                != f'attachment; filename="{metadata.artifact_id}"'
            ):
                response.close()
                raise ProtocolError("Artifact content response is malformed", response.status_code)
            content = bytearray()
            digest = hashlib.sha256()
            try:
                for chunk in response.iter_content(chunk_size=_ARTIFACT_STREAM_CHUNK_BYTES):
                    if not operation_active():
                        raise ValueError("Artifact content read stopped")
                    if not chunk:
                        continue
                    if (
                        len(content) + len(chunk) > length
                        or len(content) + len(chunk) > _MAX_ARTIFACT_BYTES
                    ):
                        raise ValueError("Artifact content exceeds declared bounds")
                    content.extend(chunk)
                    digest.update(chunk)
            except (requests.RequestException, TypeError, ValueError) as exc:
                raise ProtocolError(
                    "Artifact content response is malformed", response.status_code,
                ) from exc
            finally:
                response.close()
            if (
                len(content) != length
                or digest.hexdigest() != metadata.sha256
                or not operation_active()
            ):
                raise ProtocolError("Artifact content response is malformed", response.status_code)
            return bytes(content)

        if active is None:
            return operation()

        finished = threading.Event()
        result: list[bytes] = []
        failure: list[BaseException] = []

        def run() -> None:
            try:
                result.append(operation())
            except BaseException as exc:
                failure.append(exc)
            finally:
                finished.set()

        threading.Thread(target=run, daemon=True).start()
        while not finished.wait(_STREAM_STOP_POLL_SECONDS):
            if not active():
                stop_latch.set()

                def close_transport() -> None:
                    response_close = getattr(transport.get("response"), "close", None)
                    session_close = getattr(transport.get("session"), "close", None)
                    try:
                        if callable(response_close):
                            response_close()
                    except Exception:
                        pass
                    try:
                        if callable(session_close):
                            session_close()
                    except Exception:
                        pass

                threading.Thread(target=close_transport, daemon=True).start()
                raise ProtocolError("Artifact content read stopped", 0)
        if not active():
            stop_latch.set()
            raise ProtocolError("Artifact content read stopped", 0)
        if failure:
            raise failure[0]
        return result[0]

    # ── Steps ──────────────────────────────────────────────────────────

    def create_step(self, project_id: str, from_ids: list[str], description: str,
                    creator: str, goal_id: str | None = None, priority: int = 0) -> ApiResult:
        body: dict = {"from": from_ids, "description": description, "creator": creator, "worker": None}
        if goal_id is not None:
            body["goal_id"] = goal_id
        if priority:
            body["priority"] = priority
        return self._request_json("POST", f"/projects/{project_id}/steps", json=body)

    def update_step(self, project_id: str, step_id: str, priority: int | None = None,
                    goal_id: str | None = None, abandoned: bool | None = None) -> ApiResult:
        body: dict = {}
        if priority is not None:
            body["priority"] = priority
        if goal_id is not None:
            body["goal_id"] = goal_id
        if abandoned is not None:
            body["abandoned"] = abandoned
        return self._request_json("PATCH", f"/projects/{project_id}/steps/{step_id}", json=body)

    def _claim_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        idempotency_key: str,
        *,
        receipt_only: bool,
        expected_project_epoch: int | None,
    ) -> ApiResult:
        headers = {"Idempotency-Key": idempotency_key}
        if expected_project_epoch is not None:
            headers["X-Rabbit-Expected-Project-Epoch"] = str(expected_project_epoch)
        path = f"/projects/{project_id}/steps/{step_id}/claim"
        if receipt_only:
            path += "/receipt"

        def request() -> ApiResult:
            if receipt_only:
                return self._post_without_redirects(path, json={"worker": worker}, headers=headers)
            return self._request_json("POST", path, json={"worker": worker}, headers=headers)

        result = request()
        return request() if result.status_code == 0 else result

    def claim_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        idempotency_key: str,
        *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        return self._claim_step(
            project_id,
            step_id,
            worker,
            idempotency_key,
            receipt_only=False,
            expected_project_epoch=expected_project_epoch,
        )

    def replay_step_claim_receipt(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        idempotency_key: str,
        *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        return self._claim_step(
            project_id,
            step_id,
            worker,
            idempotency_key,
            receipt_only=True,
            expected_project_epoch=expected_project_epoch,
        )

    def step_heartbeat(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key or uuid.uuid4().hex
        return self._post_without_redirects(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            json={"worker": worker},
            headers=headers,
        )

    def release_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        return self._request_json(
            "POST",
            f"/projects/{project_id}/steps/{step_id}/release",
            json={"worker": worker},
            headers=headers,
        )

    def reconcile_step_retry_safe(
        self,
        project_id: str,
        step_id: str,
        identity: ExecuteIdentity,
        *,
        expected_project_epoch: int,
        note: str,
        idempotency_key: str,
    ) -> ApiResult:
        """Submit an explicit trusted retry-safe decision; schedulers never call this."""
        if (
            type(expected_project_epoch) is not int
            or not 0 <= expected_project_epoch <= _IJSON_MAX_INTEGER
        ):
            raise ValueError("expected_project_epoch must be an I-JSON-safe integer")
        request = self._reconcile_step_adapter.validate_python(
            {"disposition": "retry_safe", "note": note}, strict=True
        )
        path = f"/projects/{project_id}/steps/{step_id}/reconcile"
        headers = identity.request_headers() | {
            "Idempotency-Key": idempotency_key,
            "X-Rabbit-Expected-Project-Epoch": str(expected_project_epoch),
        }
        body = request.model_dump(mode="json")

        def send() -> ApiResult:
            result = self._request_json(
                "POST",
                path,
                json=body,
                headers=headers,
                allow_redirects=False,
                reconciliation_redirect_policy=True,
            )
            if 200 <= result.status_code < 300 and result.status_code != 200:
                result.uncertain = True
            if result.ok:
                try:
                    result.data = validate_reconcile_step_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        step_id=step_id,
                        identity=identity,
                        expected_project_epoch=expected_project_epoch,
                    )
                except ValueError:
                    result.uncertain = True
            return result

        first = send()
        try:
            return _retry_command(first, send, 2)
        except ProtocolError:
            if not (first.uncertain or first.status_code == 0):
                raise
            first.uncertain = True
            return first

    def publish_fact(
        self,
        project_id: str,
        step_id: str,
        description: str,
        kind: str,
        source_fact_ids: list[str],
        artifact_ids: list[str],
        identity: ExecuteIdentity,
        idempotency_key: str,
        *,
        transport_attempts: int = 2,
        timeout: float | None = None,
        send_guard: Callable[[], float] | None = None,
        allow_redirects: bool = True,
    ) -> ApiResult:
        if transport_attempts not in {1, 2}:
            raise ValueError("transport_attempts must be 1 or 2")
        draft = self._publish_fact_adapter.validate_python(
            {
                "description": description,
                "kind": kind,
                "source_fact_ids": source_fact_ids,
                "artifact_ids": artifact_ids,
            },
            strict=True,
        )
        body = draft.model_dump(mode="json")
        path = f"/projects/{project_id}/steps/{step_id}/facts"
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            kwargs: dict[str, Any] = {}
            if timeout is not None:
                kwargs["timeout"] = timeout
            if send_guard is not None:
                kwargs["send_guard"] = send_guard
            if not allow_redirects:
                kwargs["allow_redirects"] = False
            result = self._request_json("POST", path, json=body, headers=headers, **kwargs)
            if result.ok:
                try:
                    result.data = validate_publish_fact_response(
                        result.data, step_id=step_id, identity=identity, draft=draft,
                    )
                    _revisions, returned = validate_execute_command_headers(
                        result.headers, identity,
                    )
                    if returned.lease_expires_at <= result.data.created_at:
                        raise ValueError("publish lease does not extend past command time")
                except ValueError:
                    result.uncertain = True
            return result

        return _retry_command(request(), request, transport_attempts)

    def finish_step(
        self,
        project_id: str,
        step_id: str,
        outcome_fact_id: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
        *,
        transport_attempts: int = 2,
        timeout: float | None = None,
        send_guard: Callable[[], float] | None = None,
        allow_redirects: bool = True,
    ) -> ApiResult:
        if transport_attempts not in {1, 2}:
            raise ValueError("transport_attempts must be 1 or 2")
        finish = self._finish_step_adapter.validate_python(
            {"outcome_fact_id": outcome_fact_id}, strict=True,
        )
        body = finish.model_dump(mode="json")
        path = f"/projects/{project_id}/steps/{step_id}/finish"
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            kwargs: dict[str, Any] = {}
            if timeout is not None:
                kwargs["timeout"] = timeout
            if send_guard is not None:
                kwargs["send_guard"] = send_guard
            if not allow_redirects:
                kwargs["allow_redirects"] = False
            result = self._request_json("POST", path, json=body, headers=headers, **kwargs)
            if result.ok:
                try:
                    result.data = validate_finish_step_response(
                        result.data, step_id=step_id, finish=finish,
                    )
                    _revisions, returned = validate_execute_command_headers(
                        result.headers, identity,
                    )
                    if returned.lease_expires_at <= result.data.concluded_at:
                        raise ValueError("finish lease does not extend past command time")
                except ValueError:
                    result.uncertain = True
            return result

        return _retry_command(request(), request, transport_attempts)

    def conclude_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        description: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
        finding: dict | None = None,
        *,
        test_result: TestResult | None = None,
        test: dict[str, Any] | None = None,
    ) -> ApiResult:
        body: dict = {"worker": worker, "description": description}
        if finding is not None:
            body["finding"] = finding
        if test_result is not None:
            body["test_result"] = test_result
        if test is not None:
            body["test"] = test
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        path = f"/projects/{project_id}/steps/{step_id}/conclude"

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    ConcludeResponse.model_validate(result.data)
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    def list_dispatcher_local_reap_candidates(self) -> list[DispatcherLocalReapCandidate]:
        return self.list_cleanup_candidates() if self._dispatcher_local_reap else []

    def list_cleanup_candidates(self) -> list[DispatcherLocalReapCandidate]:
        response = self._session().get(
            self._url("/dispatcher/local-reap-candidates"), timeout=self._timeout,
            allow_redirects=False,
        )
        if response.status_code != 200:
            raise requests.HTTPError("Cleanup candidates require a direct HTTP 200", response=response)
        result = self._response_json_bytes(response.status_code, response.headers, response.content)
        try:
            return TypeAdapter(list[DispatcherLocalReapCandidate]).validate_python(result.data, strict=True)
        except ValueError as exc:
            raise requests.HTTPError("Invalid cleanup candidates response", response=response) from exc

    def record_runtime_event(
        self,
        project_id: str,
        identity: ExecuteIdentity | DecisionIdentity,
        runtime_seq: int,
        type: str,
        payload: dict[str, Any],
        idempotency_key: str,
        *,
        single_attempt: bool = False,
    ) -> ApiResult:
        """Guarded callers own retries and must revalidate before another POST."""
        body = self._runtime_event_adapter.validate_python(
            {"runtime_seq": runtime_seq, "type": type, "payload": payload},
            strict=True,
        ).model_dump(mode="json")
        if (
            type == "cleanup_confirmed"
            and body["payload"]["supervisor_id"] == DISPATCHER_LOCAL_REAP_SUPERVISOR
            and not self._dispatcher_local_reap
        ):
            return ApiResult(0, text="dispatcher local reap cleanup is disabled", uncertain=True)
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        path = f"/projects/{project_id}/executions/{identity.execution_id}/events"

        def request() -> ApiResult:
            try:
                result = self._request_json(
                    "POST",
                    path,
                    json=body,
                    headers=headers,
                    allow_redirects=not single_attempt,
                    reconciliation_redirect_policy=single_attempt,
                    response_deadline=(
                        min(self._timeout, _GUARDED_RUNTIME_RESPONSE_SECONDS)
                        if single_attempt else None
                    ),
                    max_response_bytes=(
                        _GUARDED_RUNTIME_RESPONSE_BYTES if single_attempt else None
                    ),
                )
            except ProtocolError as exc:
                if single_attempt and 300 <= exc.status_code < 400:
                    return ApiResult(
                        status_code=exc.status_code,
                        text=exc.response_text,
                        uncertain=False,
                    )
                raise
            if result.ok:
                try:
                    response = RuntimeLifecycleEventResponse.model_validate(
                        result.data, strict=True,
                    )
                    if (
                        response.execution_id != identity.execution_id
                        or response.runtime_seq != runtime_seq
                        or response.type != type
                        or type == "cleanup_confirmed"
                        and response.cleanup_confirmed is not True
                    ):
                        raise ValueError("runtime event response does not match request")
                    result.data = response.model_dump(mode="json")
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if not single_attempt and (result.status_code == 0 or result.uncertain or result.status_code >= 500):
            result = request()
        return result

    # Backward compat
    heartbeat = step_heartbeat
    release = release_step
    conclude = conclude_step
    create_intent = create_step

    # ── Goals ──────────────────────────────────────────────────────────

    def create_goal(self, project_id: str, description: str, creator: str,
                    parent_goal_id: str | None = None, priority: int = 0) -> ApiResult:
        body: dict = {"description": description, "creator": creator}
        if parent_goal_id is not None:
            body["parent_goal_id"] = parent_goal_id
        if priority:
            body["priority"] = priority
        return self._request_json("POST", f"/projects/{project_id}/goals", json=body)

    def update_goal(self, project_id: str, goal_id: str,
                    priority: int | None = None) -> ApiResult:
        body: dict = {}
        if priority is not None:
            body["priority"] = priority
        return self._request_json("PATCH", f"/projects/{project_id}/goals/{goal_id}", json=body)

    def delete_goal(self, project_id: str, goal_id: str) -> ApiResult:
        return self._request_json("DELETE", f"/projects/{project_id}/goals/{goal_id}", json={})

    def complete_goal(self, project_id: str, goal_id: str, from_ids: list[str],
                      description: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/goals/{goal_id}/complete",
                                  json={"from": from_ids, "description": description, "worker": worker})

    # ── Legacy complete (backward compat) ──────────────────────────────

    def complete(self, project_id: str, from_ids: list[str], description: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/complete",
                                  json={"from": from_ids, "description": description, "worker": worker})

    # ── HTTP helpers ───────────────────────────────────────────────────

    def _review_instance_for_path(self, path: str) -> ProjectInstance | None:
        if self._project_review is not None and path.startswith("/projects/"):
            return self._project_review.instance_for_project(path.split("/", 3)[2])
        return None

    def _observe_project_review_refusal(
        self, instance: ProjectInstance | None, result: ApiResult, *, scheduling_capacity: bool = False,
    ) -> None:
        if instance is not None and self._project_review is not None:
            refusal = project_review_refusal(result.status_code, result.data)
            if refusal is not None:
                self._project_review.record_refusal(instance, refusal, scheduling_capacity=scheduling_capacity)

    def _post_without_redirects(
        self, path: str, *, json: dict[str, Any], headers: Mapping[str, str],
    ) -> ApiResult:
        try:
            return self._request_json(
                "POST", path, json=json, headers=headers,
                allow_redirects=False, reconciliation_redirect_policy=True,
            )
        except ProtocolError as exc:
            if 300 <= exc.status_code < 400:
                return ApiResult(exc.status_code, text="Redirected authority response")
            raise

    def _request_json(
        self,
        method: str,
        path: str,
        json: dict[str, Any],
        headers: Mapping[str, str] | None = None,
        *,
        timeout: float | None = None,
        allow_redirects: bool = True,
        send_guard: Callable[[], float] | None = None,
        reconciliation_redirect_policy: bool = False,
        response_deadline: float | None = None,
        max_response_bytes: int | None = None,
    ) -> ApiResult:
        review_instance = self._review_instance_for_path(path)
        request_headers = dict(headers) if headers is not None else None
        redirect_hook = (
            _reject_reconciliation_redirect
            if reconciliation_redirect_policy
            else _reject_artifact_content_redirect
        )
        hooks = None if allow_redirects else {"response": redirect_hook}
        try:
            session = self._session()
            if send_guard is None:
                request_timeout = self._timeout if timeout is None else timeout
                deadline_at = None
                if response_deadline is not None:
                    if max_response_bytes is None or max_response_bytes < 1:
                        raise ValueError("bounded response requires a positive size cap")
                    request_timeout = min(request_timeout, response_deadline)
                    deadline_at = time.monotonic() + response_deadline
                response = session.request(
                    method,
                    self._url(path),
                    json=json,
                    headers=request_headers,
                    timeout=request_timeout,
                    allow_redirects=allow_redirects,
                    hooks=hooks,
                    **({"stream": True} if deadline_at is not None else {}),
                )
            else:
                request = requests.Request(
                    method,
                    self._url(path),
                    json=json,
                    headers=request_headers,
                    hooks=hooks,
                )
                response = self._send_prepared(
                    session,
                    request,
                    allow_redirects=allow_redirects,
                    stream=False,
                    send_guard=send_guard,
                )
        except requests.RequestException as exc:
            LOG.warning("请求失败 method=%s path=%s 错误=%s", method, path, exc)
            return ApiResult(status_code=0, text=str(exc))
        if response_deadline is not None:
            assert deadline_at is not None and max_response_bytes is not None
            result = self._bounded_response_json(
                response, deadline_at=deadline_at,
                max_response_bytes=max_response_bytes,
            )
        else:
            result = self._response_json(response)
        self._observe_project_review_refusal(
            review_instance, result, scheduling_capacity=path.endswith("/scheduling/capacity-report"),
        )
        return result

    @staticmethod
    def _bounded_response_json(
        response,
        *,
        deadline_at: float,
        max_response_bytes: int,
    ) -> ApiResult:
        """Read one guarded response within an absolute time and byte budget."""
        headers = CaseInsensitiveDict(response.headers)
        status_code = response.status_code
        raw_content: bytes | None = None
        timer: threading.Timer | None = None
        try:
            content_length = headers.get("content-length")
            if content_length is not None and (
                not content_length.isdigit()
                or int(content_length) > max_response_bytes
            ):
                return ApiResult(
                    status_code=status_code,
                    text="guarded response exceeds byte limit",
                    headers=headers,
                    uncertain=True,
                )
            if getattr(response, "_content_consumed", False):
                raw_content = response.content
                if len(raw_content) > max_response_bytes:
                    raise ValueError("guarded response exceeds byte limit")
            else:
                remaining = deadline_at - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("guarded response deadline exceeded")
                # Closing the streamed response is a wall-clock backstop even
                # when a peer trickles bytes often enough to evade inactivity
                # timeouts. No response handler or state mutation runs later.
                timer = threading.Timer(remaining, response.close)
                timer.daemon = True
                timer.start()
                content = bytearray()
                while True:
                    remaining = deadline_at - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("guarded response deadline exceeded")
                    try:
                        response.raw._fp.fp.raw._sock.settimeout(max(0.001, remaining))
                    except (AttributeError, OSError):
                        pass
                    chunk = response.raw.read(1, decode_content=True)
                    if not chunk:
                        break
                    content.extend(chunk)
                    if len(content) > max_response_bytes:
                        raise ValueError("guarded response exceeds byte limit")
                raw_content = bytes(content)
            if time.monotonic() > deadline_at:
                raise TimeoutError("guarded response deadline exceeded")
            return CairnClient._response_json_bytes(
                status_code, headers, raw_content,
            )
        except BaseException as exc:
            if not isinstance(exc, Exception):
                raise
            return ApiResult(
                status_code=status_code,
                text=str(exc),
                headers=headers,
                uncertain=True,
            )
        finally:
            if timer is not None:
                timer.cancel()
            try:
                response.close()
            except Exception:
                pass

    @staticmethod
    def _send_prepared(
        session: requests.Session,
        request: requests.Request,
        *,
        allow_redirects: bool,
        stream: bool,
        send_guard: Callable[[], float],
    ) -> requests.Response:
        prepared = session.prepare_request(request)
        settings = session.merge_environment_settings(
            prepared.url, {}, stream, None, None,
        )
        guarded_timeout = send_guard()
        return session.send(
            prepared,
            timeout=guarded_timeout,
            allow_redirects=allow_redirects,
            **settings,
        )

    @staticmethod
    def _response_json_bytes(
        status_code: int,
        response_headers: Mapping[str, str],
        raw_json: bytes,
    ) -> ApiResult:
        data: Any | None = None
        uncertain = False
        headers = CaseInsensitiveDict(response_headers)
        if headers.get("content-type", "").startswith("application/json"):
            try:
                def reject_duplicate_members(pairs):
                    value = {}
                    for key, member in pairs:
                        if key in value:
                            raise ValueError("duplicate JSON response member")
                        value[key] = member
                    return value

                data = json.loads(
                    raw_json,
                    object_pairs_hook=reject_duplicate_members,
                    parse_constant=lambda _value: (_ for _ in ()).throw(
                        ValueError("non-finite JSON response number")
                    ),
                )
            except (TypeError, ValueError, RecursionError):
                uncertain = 200 <= status_code < 300
        return ApiResult(
            status_code=status_code,
            data=data,
            text=raw_json.decode("utf-8", errors="replace"),
            headers=headers,
            uncertain=uncertain,
        )

    @staticmethod
    def _response_json(response) -> ApiResult:
        data: Any | None = None
        uncertain = False
        response_headers = CaseInsensitiveDict(response.headers)
        if response_headers.get("content-type", "").startswith("application/json"):
            try:
                def reject_duplicate_members(pairs):
                    value = {}
                    for key, member in pairs:
                        if key in value:
                            raise ValueError("duplicate JSON response member")
                        value[key] = member
                    return value

                # requests.Response always exposes the original bytes.  Decode
                # those bytes strictly so its convenience .json() method cannot
                # collapse duplicate protocol members.  Lightweight offline test
                # doubles without raw content retain the compatibility fallback.
                if hasattr(response, "content"):
                    raw_json = response.content
                    data = json.loads(
                        raw_json,
                        object_pairs_hook=reject_duplicate_members,
                        parse_constant=lambda _value: (_ for _ in ()).throw(
                            ValueError("non-finite JSON response number")
                        ),
                    )
                else:
                    data = response.json()
            except (TypeError, ValueError, RecursionError):
                uncertain = 200 <= response.status_code < 300
        return ApiResult(
            status_code=response.status_code,
            data=data,
            text=response.text,
            headers=response_headers,
            uncertain=uncertain,
        )

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is not None:
            return session

        session = requests.Session()
        if self._internal_token:
            session.headers["X-Cairn-Internal-Token"] = self._internal_token
        adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64, pool_block=False)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        self._local.session = session
        with self._sessions_lock:
            self._sessions[threading.get_ident()] = session
        return session
