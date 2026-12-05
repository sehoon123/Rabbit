from __future__ import annotations

import base64
import binascii
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime
import ipaddress
import re
from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, field_validator, model_serializer, model_validator
import rfc8785

from cairn.server.text_normalization import normalize_hint_content


class Settings(BaseModel):
    step_timeout: int = Field(ge=5)
    decide_timeout: int = Field(ge=5)
    worker_unhealthy_retry_after_seconds: int = Field(ge=1, le=3600)
    worker_rejected_retry_after_seconds: int = Field(ge=1, le=3600)
    max_failed_login_attempts: int = Field(ge=1, le=50)
    rate_limit_window_minutes: int = Field(ge=1, le=1440)
    session_duration_hours: int = Field(ge=1, le=168)
    log_retention_days: int = Field(ge=1, le=3650)
    export_retention_days: int = Field(ge=1, le=3650)
    notification_retention_days: int = Field(ge=1, le=3650)
    project_idle_alert_hours: int = Field(ge=1, le=720)

    @property
    def intent_timeout(self) -> int:
        return self.step_timeout

    @property
    def reason_timeout(self) -> int:
        return self.decide_timeout


TestResult = Literal["supported", "not_observed", "inconclusive", "execution_error"]
MAX_TEST_KEY_LENGTH = 64
MAX_TEST_TEXT_UTF8_BYTES = 512
MAX_TEST_CONDITION_FACT_IDS = 8
MAX_TEST_CONDITION_FACT_ID_UTF8_BYTES = 128
TEST_IDENTITY_FIELDS = frozenset({"test_key", "test_question", "test_method", "test_condition_fact_ids"})
FACT_TEST_FIELDS = TEST_IDENTITY_FIELDS | {"test_result"}


def fact_kind_for_test_result(
    test_result: TestResult | None,
) -> Literal["observation", "negative_result", "execution_error"]:
    if test_result == "not_observed":
        return "negative_result"
    if test_result == "execution_error":
        return "execution_error"
    return "observation"


def _validate_test_text(value: str) -> str:
    if not value.strip() or "\x00" in value or len(value.encode("utf-8")) > MAX_TEST_TEXT_UTF8_BYTES:
        raise ValueError(f"must be non-blank text up to {MAX_TEST_TEXT_UTF8_BYTES} UTF-8 bytes, without NUL")
    return value


def _validate_test_condition_fact_ids(value: list[str]) -> list[str]:
    if any(
        fact_id != fact_id.strip()
        or len(fact_id.encode("utf-8")) > MAX_TEST_CONDITION_FACT_ID_UTF8_BYTES
        or any(ord(char) < 32 or ord(char) == 127 for char in fact_id)
        for fact_id in value
    ):
        raise ValueError("condition Fact IDs must be bounded and contain no surrounding whitespace or control characters")
    if len(value) != len(set(value)):
        raise ValueError("condition Fact IDs must be unique")
    return value


_TestKey = Annotated[str, Field(strict=True, max_length=MAX_TEST_KEY_LENGTH, pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$")]
_TestText = Annotated[str, Field(strict=True, max_length=MAX_TEST_TEXT_UTF8_BYTES), AfterValidator(_validate_test_text)]
_TestConditionFactId = Annotated[str, Field(strict=True, min_length=1, max_length=MAX_TEST_CONDITION_FACT_ID_UTF8_BYTES)]
_TestConditionFactIds = Annotated[
    list[_TestConditionFactId],
    Field(strict=True, max_length=MAX_TEST_CONDITION_FACT_IDS),
    AfterValidator(_validate_test_condition_fact_ids),
]


def _validate_optional_test_identity(record: Fact | Step) -> None:
    if record.test_key is None:
        fields = (record.test_question, record.test_method, record.test_condition_fact_ids)
        if any(value is not None for value in fields):
            raise ValueError("test identity requires a test_key")
    elif record.test_question is None or record.test_condition_fact_ids is None:
        raise ValueError("test identity requires a question and condition Fact IDs")


def _omit_null_test_fields(data: dict[str, Any], fields: frozenset[str]) -> dict[str, Any]:
    # Legacy receipts and frozen snapshots must keep their original wire bytes.
    for field in fields:
        if data.get(field) is None:
            data.pop(field, None)
    return data


class ConcludeTestIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    key: _TestKey
    question: _TestText
    method: _TestText | None = None
    condition_fact_ids: _TestConditionFactIds

    @field_validator("method")
    @classmethod
    def reject_null_method(cls, value: str | None) -> str:
        if value is None:
            raise ValueError("method must be omitted rather than null")
        return value

    @model_serializer(mode="wrap")
    def serialize_optional_method(self, handler):
        data = handler(self)
        if self.method is None:
            data.pop("method", None)
        return data


class Fact(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str
    description: str
    producer_step_id: str | None = None
    producer_execution_id: str | None = None
    kind: Literal["observation", "inference", "negative_result", "execution_error"] = "observation"
    created_at: str | None = None
    source_fact_ids: list[str] = Field(default_factory=list)
    artifact_ids: list[str] = Field(default_factory=list)
    test_result: TestResult | None = None
    test_key: _TestKey | None = None
    test_question: _TestText | None = None
    test_method: _TestText | None = None
    test_condition_fact_ids: _TestConditionFactIds | None = None

    @model_validator(mode="after")
    def validate_test_record(self) -> "Fact":
        if self.test_result is not None and self.kind != fact_kind_for_test_result(self.test_result):
            raise ValueError("Fact kind does not match test_result")
        _validate_optional_test_identity(self)
        return self

    @model_serializer(mode="wrap")
    def serialize_test_record(self, handler):
        return _omit_null_test_fields(handler(self), FACT_TEST_FIELDS)


class Goal(BaseModel):
    """A goal or sub-goal that describes a completion condition."""
    id: str
    description: str
    parent_goal_id: str | None = None
    status: Literal["active", "completed"] = "active"
    priority: int = 0
    created_at: str
    completed_at: str | None = None
    completion_description: str | None = None
    completed_by: str | None = None
    from_: list[str] = Field(default_factory=list, alias="from")

    model_config = {"populate_by_name": True}


class Step(BaseModel):
    """A Step describes how to produce new Facts from existing Facts.

    The optional audit identity records a stable ``test_key``, the ``test_question``,
    an optional ``test_method``, and the relevant ``test_condition_fact_ids``. An
    empty list means no condition Facts; omitting the identity means none was
    recorded. The result belongs to the Fact, not the Step.
    """
    id: str
    from_: list[str] = Field(alias="from")
    to: str | None = None
    description: str
    goal_id: str | None = None
    priority: int = 0
    creator: str
    worker: str | None = None
    last_heartbeat_at: str | None = None
    created_at: str
    concluded_at: str | None = None
    abandoned: bool = False
    outcome: Literal["failed"] | None = None
    failure_reason: str | None = None
    failure_count: int | None = Field(default=None, ge=3)
    test_key: _TestKey | None = None
    test_question: _TestText | None = None
    test_method: _TestText | None = None
    test_condition_fact_ids: _TestConditionFactIds | None = None

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def validate_step_state(self) -> "Step":
        _validate_optional_test_identity(self)
        failure_values = (self.failure_reason, self.failure_count)
        if self.outcome == "failed":
            if self.concluded_at is None or self.to is not None or any(value is None for value in failure_values):
                raise ValueError("failed Step conclusion metadata is incomplete")
        elif any(value is not None for value in failure_values):
            raise ValueError("non-failed Step cannot have failure metadata")
        return self

    @model_serializer(mode="wrap")
    def serialize_step_state(self, handler):
        data = _omit_null_test_fields(handler(self), TEST_IDENTITY_FIELDS)
        if self.outcome is None:
            for field in ("outcome", "failure_reason", "failure_count"):
                data.pop(field, None)
        return data


class Finding(BaseModel):
    """A durable, structured artifact discovered during the search."""
    id: str
    title: str
    description: str
    severity: Literal["critical", "high", "medium", "low", "info"] = "info"
    kind: str = "finding"
    data: dict[str, Any] = Field(default_factory=dict)
    fact_id: str | None = None
    created_at: str


class Hint(BaseModel):
    id: str
    content: str
    creator: str
    created_at: str

    @field_validator("content")
    @classmethod
    def normalize_content(cls, value: str) -> str:
        text = normalize_hint_content(value)
        if not text:
            raise ValueError("must not be empty")
        return text


# ── Backward-compat aliases ────────────────────────────────────────────
Intent = Step


class ProjectDecide(BaseModel):
    """Decide activity lease on a project."""
    worker: str
    trigger: str
    started_at: str
    last_heartbeat_at: str


ProjectReason = ProjectDecide


class ProjectMeta(BaseModel):
    id: str
    title: str
    status: Literal["active", "stopped", "completed"]
    project_epoch: int = Field(default=0, ge=0)
    bootstrap_enabled: bool
    created_at: str
    decide: ProjectDecide | None = None


StepGoalBlocker = Literal["retired_by_goal", "invalid_step_goal_reference"]
ProjectAvailabilityBlocker = Literal[
    StepGoalBlocker, "project_review_required", "reconciliation_required", "no_admissible_frontier",
]


LifecycleBlocker = Literal[
    "legacy_protocol",
    "active_execution",
    "uncertain_execution",
    "cleanup_unconfirmed",
    "reconciliation_required",
]


InterruptionPolicy = Literal["operator_retry_on_resume"]
LifecycleInterruptionPolicy = Literal["manual", "operator_retry_on_resume"]
CleanupResolution = Literal[
    "trusted_supervisor", "host_reboot_attestation", "process_absence_attestation", "unresolved",
]


class ProjectLifecycleExecution(BaseModel):
    execution_id: str
    kind: Literal["decide", "execute"]
    step_id: str | None = None
    step_description: str | None = None
    step_abandoned: bool = False
    step_reconciliation_required: bool = False
    retry_decline_allowed: bool = False
    retire_allowed: bool = False
    worker: str
    generation: int = Field(ge=0)
    status: Literal[
        "claimed", "running", "succeeded", "failed", "rejected", "cancelled",
        "expired", "uncertain",
    ]
    reason: str | None = None
    cleanup_confirmed: bool
    cleanup_resolution: CleanupResolution
    trace_available: bool
    blockers: list[LifecycleBlocker] = Field(default_factory=list)
    retry_approval_required: bool = False
    auto_retry_on_resume: bool = False


class ProjectLifecycleStatus(BaseModel):
    project_id: str
    project_status: Literal["active", "stopped", "completed"]
    project_epoch: int = Field(ge=0)
    progress_state: Literal[
        "ready", "running", "attention_required", "stopped", "completed",
    ]
    can_resume: bool
    autonomous_work_available: bool = False
    interruption_policy: LifecycleInterruptionPolicy | None = None
    auto_retry_candidate_count: int = Field(default=0, ge=0)
    resume_blockers: list[LifecycleBlocker] = Field(default_factory=list)
    executions: list[ProjectLifecycleExecution] = Field(default_factory=list)
    availability_blockers: list[ProjectAvailabilityBlocker] = Field(default_factory=list)
    reconciliation_required_count: int | None = Field(default=None, ge=0)

    @model_serializer(mode="wrap")
    def serialize_availability(self, handler):
        data = handler(self)
        if not self.availability_blockers:
            data.pop("availability_blockers", None)
        if self.reconciliation_required_count is None:
            data.pop("reconciliation_required_count", None)
        return data


class DecisionState(BaseModel):
    project_id: str
    execution_id: str
    owner_actor: str
    project_epoch: int = Field(ge=0)
    generation: int = Field(ge=1)
    status: Literal[
        "claimed", "running", "succeeded", "failed", "rejected", "cancelled", "expired", "uncertain"
    ]
    reason: str | None = None
    lease_expires_at: str | None = None
    current: bool
    project_status: Literal["active", "stopped", "completed"]
    cleanup_resolution: CleanupResolution = "unresolved"


PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT = 64


class ProjectSummary(ProjectMeta):
    fact_count: int
    intent_count: int
    working_intent_count: int
    unclaimed_intent_count: int
    step_count: int = 0
    working_step_count: int = 0
    unclaimed_step_count: int = 0
    goal_count: int = 0
    finding_count: int = 0
    hint_count: int
    knowledge_revision: int = Field(default=0, ge=0)
    planning_revision: int = Field(default=0, ge=0)
    event_seq: int = Field(default=0, ge=0)
    acknowledged_knowledge_revision: int = Field(default=0, ge=0)
    acknowledged_decision_event_seq: int = Field(default=0, ge=0)
    decide_generation: int = Field(default=0, ge=0)
    decision_event_pending: bool = False
    project_review_held: bool = Field(default=False, strict=True)
    execution_cleanup_pending: bool = False
    reconciliation_required_count: int = Field(default=0, ge=0)
    reconciliation_required_step_ids: list[str] = Field(
        default_factory=list, max_length=PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
    )

    @field_validator("reconciliation_required_step_ids")
    @classmethod
    def validate_reconciliation_required_step_ids(cls, value: list[str]) -> list[str]:
        if value != sorted(value) or len(value) != len(set(value)):
            raise ValueError("reconciliation-required Step IDs must be unique and sorted")
        if any(not step_id or len(step_id) > 256 for step_id in value):
            raise ValueError("reconciliation-required Step IDs must contain 1..256 characters")
        return value

    @model_validator(mode="after")
    def validate_reconciliation_required_summary(self) -> "ProjectSummary":
        if "reconciliation_required_step_ids" not in self.model_fields_set:
            return self
        expected = min(
            self.reconciliation_required_count,
            PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
        )
        if len(self.reconciliation_required_step_ids) != expected:
            raise ValueError("reconciliation-required Step ID sample must match its count")
        return self

    @property
    def reconciliation_sample_complete(self) -> bool:
        return self.reconciliation_required_count == 0 or (
            "reconciliation_required_step_ids" in self.model_fields_set
            and len(self.reconciliation_required_step_ids)
            == min(
                self.reconciliation_required_count,
                PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT,
            )
            and self.reconciliation_required_count
            <= PROJECT_SUMMARY_RECONCILIATION_STEP_LIMIT
        )


class EvidenceAuditRef(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    event_seq: int = Field(ge=1, le=2**53 - 1)
    event_type: Literal[
        "evidence.condition.bound",
        "evidence.condition.advanced",
        "evidence.condition.retracted",
    ]
    actor_id: str = Field(min_length=1, max_length=256)
    actor_kind: Literal["operator"] = "operator"
    created_at: str


class EvidenceConditionHead(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    condition_ref: "ConditionRef"
    scope_label: str = Field(min_length=1, max_length=256)
    version_event: EvidenceAuditRef

    @model_validator(mode="after")
    def validate_origin(self) -> "EvidenceConditionHead":
        expected = (
            "evidence.condition.bound"
            if self.condition_ref.generation == 1
            else "evidence.condition.advanced"
        )
        if self.version_event.event_type != expected:
            raise ValueError("condition head event type does not match its generation")
        return self


class EvidenceReviewCause(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    reason_code: Literal["stale_binding", "explicit_retraction"]
    root_fact_id: str = Field(min_length=1, max_length=256)
    path_fact_ids: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_path(self) -> "EvidenceReviewCause":
        if self.path_fact_ids[0] != self.root_fact_id:
            raise ValueError("review path must begin with its root Fact")
        if len(self.path_fact_ids) != len(set(self.path_fact_ids)):
            raise ValueError("review path must not contain a cycle")
        if any(not fact_id or len(fact_id) > 256 for fact_id in self.path_fact_ids):
            raise ValueError("review path Fact IDs must contain 1..256 characters")
        return self


class EvidenceFactAssessment(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    fact_id: str = Field(min_length=1, max_length=256)
    status: Literal["condition_unrecorded", "usable", "needs_review"]
    reason_codes: list[Literal[
        "condition_never_bound",
        "condition_retracted",
        "current_generation_match",
        "bound_generation_stale",
    ]] = Field(min_length=1, max_length=1)
    bound_ref: "ConditionRef | None" = None
    current_ref: "ConditionRef | None" = None
    assertion_event: EvidenceAuditRef | None = None
    review: EvidenceReviewCause | None = None

    @model_validator(mode="after")
    def validate_assessment(self) -> "EvidenceFactAssessment":
        reason = self.reason_codes[0]
        if reason == "condition_never_bound":
            valid = (
                self.status == "condition_unrecorded"
                and self.bound_ref is None
                and self.current_ref is None
                and self.assertion_event is None
            )
        elif reason == "condition_retracted":
            valid = (
                self.status == "condition_unrecorded"
                and self.bound_ref is not None
                and self.current_ref is not None
                and self.bound_ref.scope_id == self.current_ref.scope_id
                and self.assertion_event is not None
                and self.assertion_event.event_type == "evidence.condition.retracted"
            )
        elif reason == "current_generation_match":
            valid = (
                self.status == "usable"
                and self.bound_ref is not None
                and self.bound_ref == self.current_ref
                and self.assertion_event is not None
                and self.assertion_event.event_type == "evidence.condition.bound"
            )
        else:
            valid = (
                self.status == "needs_review"
                and self.bound_ref is not None
                and self.current_ref is not None
                and self.bound_ref.scope_id == self.current_ref.scope_id
                and self.bound_ref.generation < self.current_ref.generation
                and self.assertion_event is not None
                and self.assertion_event.event_type == "evidence.condition.bound"
            )
        if not valid:
            raise ValueError("evidence status, reason and references do not agree")
        if self.review is not None and self.review.path_fact_ids[-1] != self.fact_id:
            raise ValueError("Fact review path must end at the assessed Fact")
        return self


class EvidenceStepReview(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    step_id: str = Field(min_length=1, max_length=256)
    from_fact_id: str = Field(min_length=1, max_length=256)
    reason_code: Literal["from_fact_needs_review"] = "from_fact_needs_review"
    cause: EvidenceReviewCause

    @model_validator(mode="after")
    def validate_cause(self) -> "EvidenceStepReview":
        if self.cause.path_fact_ids[-1] != self.from_fact_id:
            raise ValueError("Step review path must end at its from Fact")
        return self


class EvidenceView(BaseModel):
    """Deterministic advisory assessment; never Fact truth or execution permission."""

    model_config = ConfigDict(extra="forbid", strict=True)

    policy: Literal["rabbit:evidence-current-use:v1"]
    condition_heads: list[EvidenceConditionHead]
    fact_assessments: list[EvidenceFactAssessment]
    step_reviews: list[EvidenceStepReview]

    @model_validator(mode="after")
    def validate_order(self) -> "EvidenceView":
        head_ids = [item.condition_ref.scope_id for item in self.condition_heads]
        fact_ids = [item.fact_id for item in self.fact_assessments]
        step_ids = [item.step_id for item in self.step_reviews]
        if head_ids != sorted(set(head_ids)):
            raise ValueError("condition heads must be unique and sorted by scope ID")
        if fact_ids != sorted(set(fact_ids)):
            raise ValueError("Fact assessments must be unique and sorted by Fact ID")
        if step_ids != sorted(set(step_ids)):
            raise ValueError("Step reviews must be unique and sorted by Step ID")
        return self


_IJSON_MAX_INTEGER = 2**53 - 1
_MAX_PLAN_DESCRIPTION_BYTES = 16 * 1024
_MAX_EVIDENCE_SCOPE_LABEL_BYTES = 256
_MAX_EVIDENCE_REASON_BYTES = 512
MAX_EVIDENCE_RELATION_EVENTS = 1_024


def _validate_bounded_utf8(value: str, *, maximum: int, name: str) -> str:
    if not value.strip():
        raise ValueError(f"{name} must not be blank")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{name} must be valid UTF-8") from exc
    if len(encoded) > maximum:
        raise ValueError(f"{name} exceeds {maximum} UTF-8 bytes")
    return value


def _validate_evidence_audit_actor_id(value: str) -> str:
    value = _validate_bounded_utf8(value, maximum=256, name="actor_id")
    if not value.startswith("user:"):
        raise ValueError("actor_id must use the user: prefix")
    return value


def _validate_evidence_audit_created_at(value: str) -> str:
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError as exc:
        raise ValueError("created_at must be a canonical UTC timestamp") from exc
    if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
        raise ValueError("created_at must be a canonical UTC timestamp")
    return value


RelationCommand = Literal["conflict_candidate", "confirm_conflict", "supersedes"]
RelationSequenceErrorCode = Literal[
    "RELATION_SEQUENCE_ORDER",
    "CONFLICT_PAIR_NOT_CANONICAL",
    "RELATION_EXISTS",
    "RELATION_PREDECESSOR_CONFLICT",
    "SUPERSESSION_SELF",
    "SUPERSESSION_CONFLICT",
    "SUPERSESSION_CYCLE",
]
RelationReasonCode = Literal["superseded", "confirmed_conflict", "conflict_candidate"]
ConditionReasonCode = Literal[
    "condition_never_bound",
    "condition_retracted",
    "current_generation_match",
    "bound_generation_stale",
]
EvidenceStatus = Literal[
    "condition_unrecorded", "usable", "needs_review", "conflicted", "superseded"
]
ReviewRootReason = Literal[
    "superseded",
    "confirmed_conflict",
    "conflict_candidate",
    "stale_binding",
    "explicit_retraction",
]


@dataclass(frozen=True, slots=True)
class NormalizedEvidenceRelation:
    command: RelationCommand
    event_seq: int
    fact_ids: tuple[str, str]
    candidate_event_seq: int | None = None

    def __post_init__(self) -> None:
        for fact_id in self.fact_ids:
            _validate_bounded_utf8(fact_id, maximum=256, name="fact_id")


@dataclass(frozen=True, slots=True)
class RelationSequenceState:
    candidate_event_by_pair: dict[tuple[str, str], int]
    confirmed_pairs: frozenset[tuple[str, str]]
    replacement_by_fact: dict[str, str]
    candidate_fact_ids: frozenset[str]
    confirmed_fact_ids: frozenset[str]
    superseded_fact_ids: frozenset[str]
    endpoint_fact_ids: frozenset[str]


@dataclass(frozen=True, slots=True)
class RelationSequenceError:
    code: RelationSequenceErrorCode
    relation_index: int
    event_seq: int


RelationSequenceResult = RelationSequenceState | RelationSequenceError


def _reduce_evidence_relation_sequence(
    relations: Sequence[NormalizedEvidenceRelation],
) -> RelationSequenceResult:
    candidates: dict[tuple[str, str], int] = {}
    confirmations: set[tuple[str, str]] = set()
    supersessions: dict[str, str] = {}
    candidate_facts: set[str] = set()
    confirmed_facts: set[str] = set()
    superseded_facts: set[str] = set()
    endpoints: set[str] = set()
    previous_event_seq = 0

    for index, relation in enumerate(relations):
        if relation.event_seq <= previous_event_seq:
            return RelationSequenceError("RELATION_SEQUENCE_ORDER", index, relation.event_seq)
        previous_event_seq = relation.event_seq
        first, second = relation.fact_ids
        endpoints.update(relation.fact_ids)
        if relation.command in {"conflict_candidate", "confirm_conflict"}:
            pair = relation.fact_ids
            if first >= second:
                return RelationSequenceError(
                    "CONFLICT_PAIR_NOT_CANONICAL", index, relation.event_seq
                )
            if relation.command == "conflict_candidate":
                if pair in candidates or pair in confirmations:
                    return RelationSequenceError("RELATION_EXISTS", index, relation.event_seq)
                candidates[pair] = relation.event_seq
                candidate_facts.update(pair)
            else:
                if pair in confirmations:
                    return RelationSequenceError("RELATION_EXISTS", index, relation.event_seq)
                if (
                    relation.candidate_event_seq is not None
                    and candidates.get(pair) != relation.candidate_event_seq
                ):
                    return RelationSequenceError(
                        "RELATION_PREDECESSOR_CONFLICT", index, relation.event_seq
                    )
                confirmations.add(pair)
                confirmed_facts.update(pair)
            continue

        if first == second:
            return RelationSequenceError("SUPERSESSION_SELF", index, relation.event_seq)
        if first in supersessions:
            code: RelationSequenceErrorCode = (
                "RELATION_EXISTS"
                if supersessions[first] == second
                else "SUPERSESSION_CONFLICT"
            )
            return RelationSequenceError(code, index, relation.event_seq)
        cursor = second
        while cursor in supersessions:
            cursor = supersessions[cursor]
            if cursor == first:
                return RelationSequenceError("SUPERSESSION_CYCLE", index, relation.event_seq)
        supersessions[first] = second
        superseded_facts.add(first)

    return RelationSequenceState(
        candidate_event_by_pair=candidates,
        confirmed_pairs=frozenset(confirmations),
        replacement_by_fact=supersessions,
        candidate_fact_ids=frozenset(candidate_facts),
        confirmed_fact_ids=frozenset(confirmed_facts),
        superseded_fact_ids=frozenset(superseded_facts),
        endpoint_fact_ids=frozenset(endpoints),
    )


@dataclass(frozen=True, slots=True)
class EvidenceReasonSummary:
    relation_reason_codes: tuple[RelationReasonCode, ...]
    reason_codes: tuple[RelationReasonCode | ConditionReasonCode, ...]
    condition_status: Literal["condition_unrecorded", "usable", "needs_review"]
    status: EvidenceStatus
    root_reason: ReviewRootReason | None


def _summarize_evidence_reasons(
    *,
    relation_reasons: Collection[RelationReasonCode],
    condition_reason: ConditionReasonCode,
) -> EvidenceReasonSummary:
    relation_reason_codes = tuple(
        reason
        for reason in ("superseded", "confirmed_conflict", "conflict_candidate")
        if reason in relation_reasons
    )
    condition_status: Literal["condition_unrecorded", "usable", "needs_review"]
    if condition_reason == "current_generation_match":
        condition_status = "usable"
    elif condition_reason == "bound_generation_stale":
        condition_status = "needs_review"
    else:
        condition_status = "condition_unrecorded"
    status: EvidenceStatus = (
        {
            "superseded": "superseded",
            "confirmed_conflict": "conflicted",
            "conflict_candidate": "needs_review",
        }[relation_reason_codes[0]]
        if relation_reason_codes
        else condition_status
    )
    if relation_reason_codes:
        root_reason: ReviewRootReason | None = relation_reason_codes[0]
    elif condition_reason == "bound_generation_stale":
        root_reason = "stale_binding"
    elif condition_reason == "condition_retracted":
        root_reason = "explicit_retraction"
    else:
        root_reason = None
    return EvidenceReasonSummary(
        relation_reason_codes=relation_reason_codes,
        reason_codes=relation_reason_codes + (condition_reason,),
        condition_status=condition_status,
        status=status,
        root_reason=root_reason,
    )


class FactEvidenceRef(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    kind: Literal["fact"]
    fact_id: str = Field(min_length=1, max_length=256)

    @field_validator("fact_id")
    @classmethod
    def validate_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")


class ArtifactEvidenceRef(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    kind: Literal["artifact"]
    artifact_id: str = Field(min_length=1, max_length=256)

    @field_validator("artifact_id")
    @classmethod
    def validate_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="artifact_id")


EvidenceRef = Annotated[
    FactEvidenceRef | ArtifactEvidenceRef,
    Field(discriminator="kind"),
]


class EvidenceRelationAudit(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    event_seq: int = Field(ge=1, le=2**53 - 1)
    event_type: Literal[
        "evidence.relation.conflict_candidate",
        "evidence.relation.conflict_confirmed",
        "evidence.relation.supersedes",
    ]
    actor_id: str = Field(min_length=1, max_length=256)
    actor_kind: Literal["operator"] = "operator"
    authority: Literal[
        "operator_report", "operator_confirmation", "operator_correction"
    ]
    created_at: str

    @field_validator("actor_id")
    @classmethod
    def validate_actor_id(cls, value: str) -> str:
        return _validate_evidence_audit_actor_id(value)

    @field_validator("created_at")
    @classmethod
    def validate_created_at(cls, value: str) -> str:
        return _validate_evidence_audit_created_at(value)


class ModelEvidenceRelationAudit(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    event_seq: int = Field(ge=1, le=2**53 - 1)
    event_type: Literal["evidence.relation.model_conflict_candidate"]
    actor_id: str = Field(min_length=1, max_length=256)
    actor_kind: Literal["model"]
    authority: Literal["model_proposal"]
    created_at: str
    execution_id: str = Field(min_length=1, max_length=256)
    project_epoch: int = Field(ge=0, le=2**53 - 1)
    generation: int = Field(ge=1, le=2**53 - 1)
    parent_event_seq: int = Field(ge=1, le=2**53 - 1)
    model_source: "CandidateModelSource"

    @field_validator("actor_id")
    @classmethod
    def validate_actor_id(cls, value: str) -> str:
        if not value.startswith("service:"):
            raise ValueError("model evidence actor must be an internal service")
        return _validate_bounded_utf8(value, maximum=256, name="actor_id")

    @field_validator("created_at")
    @classmethod
    def validate_created_at(cls, value: str) -> str:
        return _validate_evidence_audit_created_at(value)


ConflictCandidateAudit = Annotated[
    EvidenceRelationAudit | ModelEvidenceRelationAudit,
    Field(discriminator="actor_kind"),
]


class _EvidenceRelationViewBase(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    evidence_ref: EvidenceRef
    reason: str = Field(min_length=1, max_length=512)
    audit: EvidenceRelationAudit

    @field_validator("reason")
    @classmethod
    def validate_reason_bytes(cls, value: str) -> str:
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_REASON_BYTES, name="reason"
        )


class ConflictCandidateView(_EvidenceRelationViewBase):
    command: Literal["conflict_candidate"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    audit: ConflictCandidateAudit


class ConfirmConflictView(_EvidenceRelationViewBase):
    command: Literal["confirm_conflict"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    candidate_event_seq: int | None = Field(default=None, ge=1, le=2**53 - 1)


class SupersedesView(_EvidenceRelationViewBase):
    command: Literal["supersedes"]
    replaced_fact_id: str = Field(min_length=1, max_length=256)
    replacement_fact_id: str = Field(min_length=1, max_length=256)


EvidenceRelationView = Annotated[
    ConflictCandidateView | ConfirmConflictView | SupersedesView,
    Field(discriminator="command"),
]


class EvidenceReviewCauseV2(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    reason_code: Literal[
        "superseded", "confirmed_conflict", "conflict_candidate",
        "stale_binding", "explicit_retraction",
    ]
    root_fact_id: str = Field(min_length=1, max_length=256)
    path_fact_ids: list[str] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_path(self) -> "EvidenceReviewCauseV2":
        if self.path_fact_ids[0] != self.root_fact_id:
            raise ValueError("review path must begin with its root Fact")
        if len(self.path_fact_ids) != len(set(self.path_fact_ids)):
            raise ValueError("review path must not contain a cycle")
        if any(not fact_id or len(fact_id) > 256 for fact_id in self.path_fact_ids):
            raise ValueError("review path Fact IDs must contain 1..256 characters")
        return self


class EvidenceFactAssessmentV2(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    fact_id: str = Field(min_length=1, max_length=256)
    status: Literal[
        "condition_unrecorded", "usable", "needs_review", "conflicted", "superseded"
    ]
    reason_codes: list[Literal[
        "superseded", "confirmed_conflict", "conflict_candidate",
        "condition_never_bound", "condition_retracted", "current_generation_match",
        "bound_generation_stale",
    ]] = Field(min_length=1, max_length=4)
    bound_ref: "ConditionRef | None" = None
    current_ref: "ConditionRef | None" = None
    assertion_event: EvidenceAuditRef | None = None
    review: EvidenceReviewCauseV2 | None = None

    @model_validator(mode="after")
    def validate_relation_precedence(self) -> "EvidenceFactAssessmentV2":
        relation_reasons = [
            reason
            for reason in self.reason_codes
            if reason in {"superseded", "confirmed_conflict", "conflict_candidate"}
        ]
        condition_reasons = [
            reason
            for reason in self.reason_codes
            if reason not in {"superseded", "confirmed_conflict", "conflict_candidate"}
        ]
        if len(condition_reasons) != 1:
            raise ValueError("evidence reason codes do not follow policy precedence")
        summary = _summarize_evidence_reasons(
            relation_reasons=relation_reasons,
            condition_reason=condition_reasons[0],
        )
        if tuple(self.reason_codes) != summary.reason_codes:
            raise ValueError("evidence reason codes do not follow policy precedence")
        if self.status != summary.status:
            raise ValueError("evidence status does not follow policy precedence")
        EvidenceFactAssessment(
            fact_id=self.fact_id,
            status=summary.condition_status,
            reason_codes=condition_reasons,
            bound_ref=self.bound_ref,
            current_ref=self.current_ref,
            assertion_event=self.assertion_event,
            review=None,
        )
        if (
            condition_reasons[0] == "condition_retracted"
            and self.bound_ref.generation > self.current_ref.generation
        ):
            raise ValueError("retracted bound generation exceeds its current head")
        if self.review is not None and self.review.path_fact_ids[-1] != self.fact_id:
            raise ValueError("Fact review path must end at the assessed Fact")
        return self


class EvidenceStepReviewV2(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    step_id: str = Field(min_length=1, max_length=256)
    from_fact_id: str = Field(min_length=1, max_length=256)
    reason_code: Literal["from_fact_needs_review"] = "from_fact_needs_review"
    cause: EvidenceReviewCauseV2

    @model_validator(mode="after")
    def validate_cause(self) -> "EvidenceStepReviewV2":
        if self.cause.path_fact_ids[-1] != self.from_fact_id:
            raise ValueError("Step review path must end at its from Fact")
        return self


MAX_EVIDENCE_CONDITION_TRANSITIONS = 4096
MAX_EVIDENCE_CONDITION_HISTORY_BYTES = 1024 * 1024


class _ConditionTransitionBase(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    event_seq: int = Field(ge=1, le=2**53 - 1)


class BindConditionTransition(_ConditionTransitionBase):
    command: Literal["bind"]
    fact_id: str = Field(min_length=1, max_length=256)
    condition_ref: "ConditionRef"
    creates_scope: bool
    expected_assertion_event_seq: int | None = Field(
        ge=1, le=2**53 - 1
    )

    @field_validator("fact_id")
    @classmethod
    def validate_fact_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")


class AdvanceConditionTransition(_ConditionTransitionBase):
    command: Literal["advance"]
    condition_ref: "ConditionRef"


class RetractConditionTransition(_ConditionTransitionBase):
    command: Literal["retract"]
    fact_id: str = Field(min_length=1, max_length=256)
    expected_assertion_event_seq: int = Field(ge=1, le=2**53 - 1)

    @field_validator("fact_id")
    @classmethod
    def validate_fact_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")


ConditionTransition = Annotated[
    BindConditionTransition | AdvanceConditionTransition | RetractConditionTransition,
    Field(discriminator="command"),
]


def _canonical_condition_history_bytes(
    transitions: Sequence[ConditionTransition],
) -> bytes:
    return rfc8785.dumps([
        transition.model_dump(mode="json") for transition in transitions
    ])


@dataclass(frozen=True, slots=True)
class ConditionVersionState:
    condition_ref: "ConditionRef"
    event_seq: int
    event_type: Literal["evidence.condition.bound", "evidence.condition.advanced"]


@dataclass(frozen=True, slots=True)
class ConditionAssertionState:
    event_seq: int
    event_type: Literal["evidence.condition.bound", "evidence.condition.retracted"]
    condition_ref: "ConditionRef"


@dataclass(frozen=True, slots=True)
class ConditionHistoryState:
    heads_by_scope: dict[str, ConditionVersionState]
    latest_assertion_by_fact: dict[str, ConditionAssertionState]
    event_seqs: frozenset[int]


@dataclass(frozen=True, slots=True)
class ConditionAssessmentKey:
    reason: ConditionReasonCode
    bound_ref: "ConditionRef | None"
    current_ref: "ConditionRef | None"
    assertion_event_seq: int | None
    assertion_event_type: str | None


def _reduce_condition_history(
    events: Sequence[ConditionTransition], *, fact_ids: Collection[str]
) -> ConditionHistoryState:
    known_facts = set(fact_ids)
    if len(known_facts) != len(tuple(fact_ids)):
        raise ValueError("condition history Fact IDs must be unique")
    heads: dict[str, ConditionVersionState] = {}
    assertions: dict[str, ConditionAssertionState] = {}
    event_seqs: set[int] = set()
    previous_event_seq = 0

    for transition in events:
        if transition.event_seq <= previous_event_seq:
            raise ValueError("condition transitions must have strictly increasing event sequences")
        previous_event_seq = transition.event_seq
        event_seqs.add(transition.event_seq)

        if isinstance(transition, BindConditionTransition):
            if transition.fact_id not in known_facts:
                raise ValueError("condition transition identifies an unknown Fact")
            previous = assertions.get(transition.fact_id)
            expected = None if previous is None else previous.event_seq
            if transition.expected_assertion_event_seq != expected:
                raise ValueError("condition bind assertion predecessor does not match")
            scope_id = transition.condition_ref.scope_id
            if transition.creates_scope:
                if transition.condition_ref.generation != 1:
                    raise ValueError("condition scope creation must create generation one")
                if scope_id in heads:
                    raise ValueError("condition scope must be created exactly once")
                heads[scope_id] = ConditionVersionState(
                    condition_ref=transition.condition_ref,
                    event_seq=transition.event_seq,
                    event_type="evidence.condition.bound",
                )
            else:
                head = heads.get(scope_id)
                if (
                    head is None
                    or transition.condition_ref.generation
                    > head.condition_ref.generation
                ):
                    raise ValueError("condition bind version does not exist yet")
            if (
                previous is not None
                and previous.event_type == "evidence.condition.bound"
                and previous.condition_ref == transition.condition_ref
            ):
                raise ValueError("condition bind must change the live binding")
            assertions[transition.fact_id] = ConditionAssertionState(
                event_seq=transition.event_seq,
                event_type="evidence.condition.bound",
                condition_ref=transition.condition_ref,
            )
            continue

        if isinstance(transition, AdvanceConditionTransition):
            scope_id = transition.condition_ref.scope_id
            head = heads.get(scope_id)
            if head is None:
                raise ValueError("condition advance scope does not exist")
            if transition.condition_ref.generation != head.condition_ref.generation + 1:
                raise ValueError("condition advance must create the contiguous next generation")
            version = ConditionVersionState(
                condition_ref=transition.condition_ref,
                event_seq=transition.event_seq,
                event_type="evidence.condition.advanced",
            )
            heads[scope_id] = version
            continue

        if transition.fact_id not in known_facts:
            raise ValueError("condition transition identifies an unknown Fact")
        previous = assertions.get(transition.fact_id)
        if (
            previous is None
            or previous.event_seq != transition.expected_assertion_event_seq
            or previous.event_type != "evidence.condition.bound"
        ):
            raise ValueError("condition retract requires its exact prior live bind")
        assertions[transition.fact_id] = ConditionAssertionState(
            event_seq=transition.event_seq,
            event_type="evidence.condition.retracted",
            condition_ref=previous.condition_ref,
        )

    return ConditionHistoryState(
        heads_by_scope=heads,
        latest_assertion_by_fact=assertions,
        event_seqs=frozenset(event_seqs),
    )


def _bound_condition_reason(
    bound_ref: ConditionRef, current_ref: ConditionRef,
) -> Literal["current_generation_match", "bound_generation_stale"]:
    return "current_generation_match" if bound_ref == current_ref else "bound_generation_stale"


def _condition_assessment(
    state: ConditionHistoryState, fact_id: str
) -> ConditionAssessmentKey:
    assertion = state.latest_assertion_by_fact.get(fact_id)
    if assertion is None:
        return ConditionAssessmentKey(
            "condition_never_bound", None, None, None, None
        )
    bound_ref = assertion.condition_ref
    head = state.heads_by_scope.get(bound_ref.scope_id)
    if head is None:
        raise ValueError("condition assertion scope has no head")
    current_ref = head.condition_ref
    reason: ConditionReasonCode = (
        "condition_retracted" if assertion.event_type == "evidence.condition.retracted"
        else _bound_condition_reason(bound_ref, current_ref)
    )
    return ConditionAssessmentKey(
        reason,
        bound_ref,
        current_ref,
        assertion.event_seq,
        assertion.event_type,
    )


class EvidenceViewV2(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    policy: Literal["rabbit:evidence-current-use:v2"]
    condition_heads: list[EvidenceConditionHead]
    fact_assessments: list[EvidenceFactAssessmentV2]
    step_reviews: list[EvidenceStepReviewV2]
    relations: list[EvidenceRelationView] = Field(
        min_length=1, max_length=MAX_EVIDENCE_RELATION_EVENTS
    )
    condition_history: list[ConditionTransition] = Field(
        max_length=MAX_EVIDENCE_CONDITION_TRANSITIONS
    )

    @model_validator(mode="after")
    def validate_order(self) -> "EvidenceViewV2":
        for head in self.condition_heads:
            _validate_bounded_utf8(
                head.scope_label,
                maximum=_MAX_EVIDENCE_SCOPE_LABEL_BYTES,
                name="scope label",
            )
        head_ids = [row.condition_ref.scope_id for row in self.condition_heads]
        if head_ids != sorted(set(head_ids)):
            raise ValueError("condition heads must be unique and sorted by scope ID")
        heads_by_scope = {
            row.condition_ref.scope_id: row for row in self.condition_heads
        }
        if [row.fact_id for row in self.fact_assessments] != sorted(
            {row.fact_id for row in self.fact_assessments}
        ):
            raise ValueError("Fact assessments must be unique and sorted by Fact ID")
        if [row.step_id for row in self.step_reviews] != sorted(
            {row.step_id for row in self.step_reviews}
        ):
            raise ValueError("Step reviews must be unique and sorted by Step ID")

        condition_audits = [
            head.version_event for head in self.condition_heads
        ] + [
            assessment.assertion_event
            for assessment in self.fact_assessments
            if assessment.assertion_event is not None
        ]
        for audit in condition_audits:
            _validate_evidence_audit_actor_id(audit.actor_id)
            _validate_evidence_audit_created_at(audit.created_at)

        try:
            history_bytes = _canonical_condition_history_bytes(self.condition_history)
        except (rfc8785.CanonicalizationError, UnicodeEncodeError) as exc:
            raise ValueError("condition history is not canonicalizable") from exc
        if len(history_bytes) > MAX_EVIDENCE_CONDITION_HISTORY_BYTES:
            raise ValueError("condition history exceeds 1 MiB canonical byte limit")
        condition_state = _reduce_condition_history(
            self.condition_history,
            fact_ids=[assessment.fact_id for assessment in self.fact_assessments],
        )
        if set(heads_by_scope) != set(condition_state.heads_by_scope):
            raise ValueError("condition heads do not match condition history")
        for scope_id, head in heads_by_scope.items():
            derived = condition_state.heads_by_scope[scope_id]
            if (
                head.condition_ref != derived.condition_ref
                or head.version_event.event_seq != derived.event_seq
                or head.version_event.event_type != derived.event_type
            ):
                raise ValueError("condition head does not match condition history")

        for assessment in self.fact_assessments:
            derived = _condition_assessment(condition_state, assessment.fact_id)
            condition_reason = next(
                reason
                for reason in assessment.reason_codes
                if reason not in {"superseded", "confirmed_conflict", "conflict_candidate"}
            )
            actual_event = (
                None
                if assessment.assertion_event is None
                else (
                    assessment.assertion_event.event_seq,
                    assessment.assertion_event.event_type,
                )
            )
            expected_event = (
                None
                if derived.assertion_event_seq is None
                else (derived.assertion_event_seq, derived.assertion_event_type)
            )
            if (
                condition_reason != derived.reason
                or assessment.bound_ref != derived.bound_ref
                or assessment.current_ref != derived.current_ref
                or actual_event != expected_event
            ):
                raise ValueError("Fact condition assessment does not match condition history")
        heads_by_event = {
            head.version_event.event_seq: head for head in self.condition_heads
        }
        assertions_by_event = {
            assessment.assertion_event.event_seq: assessment
            for assessment in self.fact_assessments
            if assessment.assertion_event is not None
        }
        for event_seq in heads_by_event.keys() & assertions_by_event.keys():
            if (
                assertions_by_event[event_seq].assertion_event
                != heads_by_event[event_seq].version_event
            ):
                raise ValueError("shared condition event audit does not match")

        normalized: list[NormalizedEvidenceRelation] = []
        for relation in self.relations:
            if (
                isinstance(relation, ConflictCandidateView)
                and isinstance(relation.audit, ModelEvidenceRelationAudit)
            ):
                expected_event = "evidence.relation.model_conflict_candidate"
                expected_authority = "model_proposal"
            else:
                expected_event, expected_authority = {
                    "conflict_candidate": (
                        "evidence.relation.conflict_candidate", "operator_report"
                    ),
                    "confirm_conflict": (
                        "evidence.relation.conflict_confirmed", "operator_confirmation"
                    ),
                    "supersedes": (
                        "evidence.relation.supersedes", "operator_correction"
                    ),
                }[relation.command]
            if (
                relation.audit.event_type != expected_event
                or relation.audit.authority != expected_authority
            ):
                raise ValueError("relation audit does not match its command")
            if relation.audit.event_seq in condition_state.event_seqs:
                raise ValueError("relation audit collides with a condition transition")
            if isinstance(relation, (ConflictCandidateView, ConfirmConflictView)):
                normalized.append(NormalizedEvidenceRelation(
                    command=relation.command,
                    event_seq=relation.audit.event_seq,
                    fact_ids=tuple(relation.fact_ids),
                    candidate_event_seq=(
                        relation.candidate_event_seq
                        if isinstance(relation, ConfirmConflictView)
                        else None
                    ),
                ))
            else:
                normalized.append(NormalizedEvidenceRelation(
                    command="supersedes",
                    event_seq=relation.audit.event_seq,
                    fact_ids=(relation.replaced_fact_id, relation.replacement_fact_id),
                ))

        state = _reduce_evidence_relation_sequence(normalized)
        if isinstance(state, RelationSequenceError):
            raise ValueError(f"invalid relation sequence: {state.code}")
        assessments = {row.fact_id: row for row in self.fact_assessments}
        if not state.endpoint_fact_ids <= assessments.keys():
            raise ValueError("relation endpoint is missing its Fact assessment")
        if any(
            isinstance(relation.evidence_ref, FactEvidenceRef)
            and relation.evidence_ref.fact_id not in assessments
            for relation in self.relations
        ):
            raise ValueError("relation Fact support is missing its Fact assessment")
        direct_root_reasons: dict[str, ReviewRootReason] = {}
        for fact_id, assessment in assessments.items():
            actual = tuple(
                reason
                for reason in assessment.reason_codes
                if reason in {"superseded", "confirmed_conflict", "conflict_candidate"}
            )
            relation_reasons: set[RelationReasonCode] = set()
            if fact_id in state.superseded_fact_ids:
                relation_reasons.add("superseded")
            if fact_id in state.confirmed_fact_ids:
                relation_reasons.add("confirmed_conflict")
            if fact_id in state.candidate_fact_ids:
                relation_reasons.add("conflict_candidate")
            condition_reason = next(
                reason
                for reason in assessment.reason_codes
                if reason not in {"superseded", "confirmed_conflict", "conflict_candidate"}
            )
            summary = _summarize_evidence_reasons(
                relation_reasons=relation_reasons,
                condition_reason=condition_reason,
            )
            if actual != summary.relation_reason_codes:
                raise ValueError("Fact relation reasons do not match relation endpoints")
            if summary.root_reason is not None:
                direct_root_reasons[fact_id] = summary.root_reason

        for fact_id, assessment in assessments.items():
            review = assessment.review
            direct_reason = direct_root_reasons.get(fact_id)
            if direct_reason is not None:
                if (
                    review is None
                    or review.reason_code != direct_reason
                    or review.root_fact_id != fact_id
                    or review.path_fact_ids != [fact_id]
                ):
                    raise ValueError("direct review cause does not match its derived reason")
            elif review is not None:
                if (
                    direct_root_reasons.get(review.root_fact_id) != review.reason_code
                    or any(path_id not in assessments for path_id in review.path_fact_ids)
                ):
                    raise ValueError("inherited review cause does not match an assessed root")
                predecessor_review = assessments[review.path_fact_ids[-2]].review
                if (
                    predecessor_review is None
                    or predecessor_review.reason_code != review.reason_code
                    or predecessor_review.root_fact_id != review.root_fact_id
                    or predecessor_review.path_fact_ids != review.path_fact_ids[:-1]
                ):
                    raise ValueError("inherited review cause does not match its path prefix")

        for step_review in self.step_reviews:
            source = assessments.get(step_review.from_fact_id)
            if source is None or source.review is None or step_review.cause != source.review:
                raise ValueError("Step review cause does not match its assessed from Fact")
        return self


class ProjectDetail(BaseModel):
    project: ProjectMeta
    facts: list[Fact]
    steps: list[Step]
    goals: list[Goal]
    findings: list[Finding]
    hints: list[Hint]
    evidence: Annotated[EvidenceView | EvidenceViewV2, Field(discriminator="policy")] | None = None
    reconciliation_required_step_ids: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_reconciliation_required_steps(self) -> "ProjectDetail":
        step_ids = self.reconciliation_required_step_ids
        if step_ids != sorted(step_ids) or len(step_ids) != len(set(step_ids)):
            raise ValueError(
                "reconciliation-required Step ids must be unique and canonically ordered"
            )
        available_step_ids = {step.id for step in self.steps}
        if any(step_id not in available_step_ids for step_id in step_ids):
            raise ValueError(
                "reconciliation-required Step is missing from ProjectDetail steps"
            )
        return self

    @model_validator(mode="after")
    def validate_v2_evidence_graph_membership(self) -> "ProjectDetail":
        if not isinstance(self.evidence, EvidenceViewV2):
            return self
        facts_by_id = {fact.id: fact for fact in self.facts}
        fact_ids = facts_by_id.keys()
        for relation in self.evidence.relations:
            endpoints = (
                relation.fact_ids
                if isinstance(relation, (ConflictCandidateView, ConfirmConflictView))
                else [relation.replaced_fact_id, relation.replacement_fact_id]
            )
            if any(fact_id not in fact_ids for fact_id in endpoints):
                raise ValueError("relation endpoint is missing from ProjectDetail facts")
            if (
                isinstance(relation.evidence_ref, FactEvidenceRef)
                and relation.evidence_ref.fact_id not in fact_ids
            ):
                raise ValueError("relation Fact support is missing from ProjectDetail facts")

        for assessment in self.evidence.fact_assessments:
            review = assessment.review
            if review is None:
                continue
            reviewed_fact = facts_by_id.get(assessment.fact_id)
            if reviewed_fact is None:
                raise ValueError("review Fact is missing from ProjectDetail facts")
            if len(review.path_fact_ids) == 1:
                continue
            if reviewed_fact.kind != "inference":
                raise ValueError("inherited review Fact must be an inference")
            if review.path_fact_ids[-2] not in reviewed_fact.source_fact_ids:
                raise ValueError("inherited review edge is missing from ProjectDetail facts")

        steps_by_id = {step.id: step for step in self.steps}
        for step_review in self.evidence.step_reviews:
            step = steps_by_id.get(step_review.step_id)
            if step is None:
                raise ValueError("reviewed Step is missing from ProjectDetail steps")
            if step_review.from_fact_id not in step.from_:
                raise ValueError("Step review from Fact is missing from ProjectDetail Step")
            if step.to is not None or step.concluded_at is not None or step.abandoned:
                raise ValueError("reviewed Step must be open and not abandoned")

        assessment_fact_ids = {
            assessment.fact_id for assessment in self.evidence.fact_assessments
        }
        if assessment_fact_ids != set(fact_ids):
            raise ValueError("Fact assessments must exactly match ProjectDetail facts")
        return self

    @model_serializer(mode="wrap")
    def serialize_compatibly(self, handler):
        data = handler(self)
        if self.evidence is None:
            data.pop("evidence", None)
        if not self.reconciliation_required_step_ids:
            data.pop("reconciliation_required_step_ids", None)
        return data


class LiveProjectDetail(ProjectDetail):
    """Live read-side annotations are not part of the frozen graph or receipts."""

    step_goal_blockers: dict[str, StepGoalBlocker] = Field(default_factory=dict)
    availability_blockers: list[ProjectAvailabilityBlocker] = Field(default_factory=list)

    @model_serializer(mode="wrap")
    def serialize_compatibly(self, handler):
        data = super().serialize_compatibly(handler)
        if not self.step_goal_blockers:
            data.pop("step_goal_blockers", None)
        if not self.availability_blockers:
            data.pop("availability_blockers", None)
        return data


class _StrictPlanModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class ConditionRef(_StrictPlanModel):
    scope_id: str = Field(pattern=r"^ecs_[0-9a-f]{32}$")
    generation: int = Field(ge=1, le=_IJSON_MAX_INTEGER)


class _EvidenceCommandBase(_StrictPlanModel):
    expected_project_epoch: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    reason: str = Field(min_length=1, max_length=_MAX_EVIDENCE_REASON_BYTES)

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, value: str) -> str:
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_REASON_BYTES, name="reason"
        )


class BindConditionCommand(_EvidenceCommandBase):
    command: Literal["bind"]
    fact_id: str = Field(min_length=1, max_length=256)
    expected_assertion_event_seq: int | None = Field(
        ge=1, le=_IJSON_MAX_INTEGER
    )
    new_scope_label: str | None = Field(default=None, min_length=1, max_length=256)
    condition_ref: ConditionRef | None = None

    @field_validator("fact_id")
    @classmethod
    def validate_fact_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")

    @field_validator("new_scope_label")
    @classmethod
    def validate_scope_label(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_SCOPE_LABEL_BYTES, name="scope label"
        )

    @model_validator(mode="after")
    def validate_scope_choice(self) -> "BindConditionCommand":
        if (self.new_scope_label is None) == (self.condition_ref is None):
            raise ValueError("exactly one of new_scope_label or condition_ref is required")
        return self


class AdvanceConditionCommand(_EvidenceCommandBase):
    command: Literal["advance"]
    scope_id: str = Field(pattern=r"^ecs_[0-9a-f]{32}$")
    expected_generation: int = Field(ge=1, le=_IJSON_MAX_INTEGER)


class RetractConditionCommand(_EvidenceCommandBase):
    command: Literal["retract"]
    fact_id: str = Field(min_length=1, max_length=256)
    expected_assertion_event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)

    @field_validator("fact_id")
    @classmethod
    def validate_fact_id(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")


class _ConflictRelationCommand(_EvidenceCommandBase):
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    evidence_ref: EvidenceRef

    @field_validator("fact_ids")
    @classmethod
    def validate_fact_ids(cls, value: list[str]) -> list[str]:
        canonical = sorted(
            _validate_bounded_utf8(item, maximum=256, name="fact_id") for item in value
        )
        if canonical[0] == canonical[1]:
            raise ValueError("conflict Fact IDs must be distinct")
        return canonical


class ConflictCandidateCommand(_ConflictRelationCommand):
    command: Literal["conflict_candidate"]


class ConfirmConflictCommand(_ConflictRelationCommand):
    command: Literal["confirm_conflict"]
    candidate_event_seq: int | None = Field(default=None, ge=1, le=_IJSON_MAX_INTEGER)


class SupersedesCommand(_EvidenceCommandBase):
    command: Literal["supersedes"]
    replaced_fact_id: str = Field(min_length=1, max_length=256)
    replacement_fact_id: str = Field(min_length=1, max_length=256)
    evidence_ref: EvidenceRef

    @field_validator("replaced_fact_id", "replacement_fact_id")
    @classmethod
    def validate_fact_ids(cls, value: str) -> str:
        return _validate_bounded_utf8(value, maximum=256, name="fact_id")

    @model_validator(mode="after")
    def validate_distinct(self) -> "SupersedesCommand":
        if self.replaced_fact_id == self.replacement_fact_id:
            raise ValueError("supersession endpoints must be distinct")
        return self


EvidenceCommand = Annotated[
    BindConditionCommand | AdvanceConditionCommand | RetractConditionCommand
    | ConflictCandidateCommand | ConfirmConflictCommand | SupersedesCommand,
    Field(discriminator="command"),
]


class _EvidenceResultBase(_StrictPlanModel):
    project_id: str = Field(min_length=1, max_length=256)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)


class BindConditionResult(_EvidenceResultBase):
    command: Literal["bind"]
    fact_id: str = Field(min_length=1, max_length=256)
    condition_ref: ConditionRef
    scope_created: bool
    assertion_event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)


class AdvanceConditionResult(_EvidenceResultBase):
    command: Literal["advance"]
    previous_ref: ConditionRef
    condition_ref: ConditionRef


class RetractConditionResult(_EvidenceResultBase):
    command: Literal["retract"]
    fact_id: str = Field(min_length=1, max_length=256)
    previous_ref: ConditionRef
    assertion_event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)


class ConflictCandidateResult(_EvidenceResultBase):
    command: Literal["conflict_candidate"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    evidence_ref: EvidenceRef


class ConfirmConflictResult(_EvidenceResultBase):
    command: Literal["confirm_conflict"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    evidence_ref: EvidenceRef
    candidate_event_seq: int | None = Field(default=None, ge=1, le=_IJSON_MAX_INTEGER)


class SupersedesResult(_EvidenceResultBase):
    command: Literal["supersedes"]
    replaced_fact_id: str = Field(min_length=1, max_length=256)
    replacement_fact_id: str = Field(min_length=1, max_length=256)
    evidence_ref: EvidenceRef


EvidenceCommandResult = Annotated[
    BindConditionResult | AdvanceConditionResult | RetractConditionResult
    | ConflictCandidateResult | ConfirmConflictResult | SupersedesResult,
    Field(discriminator="command"),
]


class _EvidenceEventPayloadBase(_StrictPlanModel):
    reason: str = Field(min_length=1, max_length=_MAX_EVIDENCE_REASON_BYTES)
    request_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    submission_key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    knowledge_revision: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, value: str) -> str:
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_REASON_BYTES, name="reason"
        )


class BindConditionEventPayload(_EvidenceEventPayloadBase):
    command: Literal["bind"]
    fact_id: str = Field(min_length=1, max_length=256)
    expected_assertion_event_seq: int | None = Field(
        ge=1, le=_IJSON_MAX_INTEGER
    )
    previous_ref: ConditionRef | None
    condition_ref: ConditionRef
    new_scope_label: str | None = Field(default=None, min_length=1, max_length=256)

    @field_validator("new_scope_label")
    @classmethod
    def validate_scope_label(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_SCOPE_LABEL_BYTES, name="scope label"
        )


class AdvanceConditionEventPayload(_EvidenceEventPayloadBase):
    command: Literal["advance"]
    previous_ref: ConditionRef
    condition_ref: ConditionRef
    scope_label: str = Field(min_length=1, max_length=256)

    @field_validator("scope_label")
    @classmethod
    def validate_scope_label(cls, value: str) -> str:
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_SCOPE_LABEL_BYTES, name="scope label"
        )


class RetractConditionEventPayload(_EvidenceEventPayloadBase):
    command: Literal["retract"]
    fact_id: str = Field(min_length=1, max_length=256)
    expected_assertion_event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    previous_ref: ConditionRef


class _RelationEventPayloadBase(_EvidenceEventPayloadBase):
    expected_project_epoch: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    evidence_ref: EvidenceRef


class ConflictCandidateEventPayload(_RelationEventPayloadBase):
    command: Literal["conflict_candidate"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    authority: Literal["operator_report"]


class ConfirmConflictEventPayload(_RelationEventPayloadBase):
    command: Literal["confirm_conflict"]
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    candidate_event_seq: int | None = Field(default=None, ge=1, le=_IJSON_MAX_INTEGER)
    authority: Literal["operator_confirmation"]


class SupersedesEventPayload(_RelationEventPayloadBase):
    command: Literal["supersedes"]
    replaced_fact_id: str = Field(min_length=1, max_length=256)
    replacement_fact_id: str = Field(min_length=1, max_length=256)
    authority: Literal["operator_correction"]


EvidenceEventPayload = Annotated[
    BindConditionEventPayload
    | AdvanceConditionEventPayload
    | RetractConditionEventPayload
    | ConflictCandidateEventPayload
    | ConfirmConflictEventPayload
    | SupersedesEventPayload,
    Field(discriminator="command"),
]


class EvidenceEvent(_StrictPlanModel):
    project_id: str = Field(min_length=1, max_length=256)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    type: Literal[
        "evidence.condition.bound",
        "evidence.condition.advanced",
        "evidence.condition.retracted",
        "evidence.relation.conflict_candidate",
        "evidence.relation.conflict_confirmed",
        "evidence.relation.supersedes",
    ]
    actor_id: str = Field(min_length=1, max_length=256)
    actor_kind: Literal["operator"]
    created_at: str = Field(min_length=20, max_length=20)
    payload: EvidenceEventPayload


def _validate_plan_description(value: str) -> str:
    if not value.strip():
        raise ValueError("must not be blank")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("must be valid UTF-8") from exc
    if len(encoded) > _MAX_PLAN_DESCRIPTION_BYTES:
        raise ValueError("must be at most 16 KiB in UTF-8")
    return value


class DecisionBasis(_StrictPlanModel):
    snapshot_sha256: str = Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")
    knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    event_seq: int = Field(ge=0, le=_IJSON_MAX_INTEGER)


_CANDIDATE_MODEL_ID_RE = re.compile(
    r"[A-Za-z0-9][A-Za-z0-9._+-]*(?:[/:][A-Za-z0-9][A-Za-z0-9._+-]*)*\Z"
)
_RESERVED_URL_SCHEME_PREFIX_RE = re.compile(
    r"(?:https?|wss?|ftp|file):", re.IGNORECASE
)
_RECOGNIZED_API_KEY_RES = (
    re.compile(r"sk-[A-Za-z0-9]{48}\Z"),
    re.compile(r"sk-(?:proj|svcacct)-[A-Za-z0-9_-]{16,}\Z"),
    re.compile(r"sk-or-v1-[0-9A-Fa-f]{64}\Z"),
    re.compile(r"sk-ant-(?:api|admin)\d{2}-[A-Za-z0-9_-]{16,}\Z"),
    re.compile(r"(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\Z"),
    re.compile(r"AIza[A-Za-z0-9_-]{35}\Z"),
    re.compile(r"(?:AKIA|ASIA)[A-Z0-9]{16}\Z"),
    re.compile(r"(?:xox[baprs]-[A-Za-z0-9-]{10,}|xapp-[A-Za-z0-9-]{10,})\Z"),
)


def _is_recognized_api_key(value: str) -> bool:
    return any(pattern.fullmatch(value) is not None for pattern in _RECOGNIZED_API_KEY_RES)


def _is_ip_literal(value: str) -> bool:
    try:
        ipaddress.ip_address(value)
    except ValueError:
        return False
    return True


def _legacy_ipv4_component(value: str) -> int | None:
    try:
        if value.lower().startswith("0x"):
            if len(value) == 2:
                return 0
            if not all(
                character in "0123456789abcdefABCDEF" for character in value[2:]
            ):
                return None
            return int(value[2:], 16)
        if len(value) > 1 and value.startswith("0"):
            if not all(character in "01234567" for character in value):
                return None
            return int(value, 8)
        if value and value.isascii() and value.isdigit():
            return int(value, 10)
    except ValueError:
        return None
    return None


def _is_legacy_numeric_ipv4(value: str) -> bool:
    """Recognize inet_aton-style numeric hosts without DNS resolution."""
    parts = value.split(".")
    if not 1 <= len(parts) <= 4:
        return False
    numbers = [_legacy_ipv4_component(part) for part in parts]
    if any(number is None for number in numbers):
        return False
    parsed = [int(number) for number in numbers]
    limits = {
        1: (0xFFFFFFFF,),
        2: (0xFF, 0xFFFFFF),
        3: (0xFF, 0xFF, 0xFFFF),
        4: (0xFF, 0xFF, 0xFF, 0xFF),
    }[len(parsed)]
    return all(number <= limit for number, limit in zip(parsed, limits, strict=True))


def _is_schemeless_model_endpoint(value: str) -> bool:
    authority = value.partition("/")[0]
    if _is_ip_literal(authority) or _is_legacy_numeric_ipv4(authority):
        return True
    possible_host, separator, possible_port = authority.rpartition(":")
    if (
        separator
        and possible_host
        and possible_port.isascii()
        and possible_port.isdigit()
    ):
        return True
    if authority.casefold() == "localhost":
        return True
    return ":" not in authority and authority.endswith(".")


class CandidateModelSource(_StrictPlanModel):
    driver: Literal["claudecode", "codex", "pi", "mock"]
    configured_model_id: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("configured_model_id")
    @classmethod
    def validate_configured_model_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if (
            _CANDIDATE_MODEL_ID_RE.fullmatch(value) is None
            or _RESERVED_URL_SCHEME_PREFIX_RE.match(value) is not None
            or _is_schemeless_model_endpoint(value)
            or any(_is_recognized_api_key(segment) for segment in re.split(r"[/:]", value))
        ):
            raise ValueError("configured_model_id is not a conservative model identifier")
        return value

    @model_validator(mode="after")
    def validate_mock_has_no_model_id(self) -> "CandidateModelSource":
        if self.driver == "mock" and self.configured_model_id is not None:
            raise ValueError("mock candidate provenance must not name a model")
        return self


class _ModelConflictCandidateBase(_StrictPlanModel):
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    evidence_ref: EvidenceRef
    reason: str = Field(min_length=1, max_length=_MAX_EVIDENCE_REASON_BYTES)

    @staticmethod
    def _validated_fact_ids(value: list[str]) -> list[str]:
        validated = [
            _validate_bounded_utf8(item, maximum=256, name="fact_id")
            for item in value
        ]
        if validated[0] == validated[1]:
            raise ValueError("conflict Fact IDs must be distinct")
        return validated

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, value: str) -> str:
        return _validate_bounded_utf8(
            value, maximum=_MAX_EVIDENCE_REASON_BYTES, name="reason"
        )


class ModelConflictCandidate(_ModelConflictCandidateBase):
    @field_validator("fact_ids")
    @classmethod
    def canonicalize_fact_ids(cls, value: list[str]) -> list[str]:
        return sorted(cls._validated_fact_ids(value))


class StoredModelConflictCandidate(_ModelConflictCandidateBase):
    @field_validator("fact_ids")
    @classmethod
    def validate_canonical_fact_ids(cls, value: list[str]) -> list[str]:
        validated = cls._validated_fact_ids(value)
        if validated != sorted(validated):
            raise ValueError("stored conflict Fact IDs must be canonical")
        return validated


class ModelConflictCandidateEventPayload(StoredModelConflictCandidate):
    command: Literal["conflict_candidate"]
    authority: Literal["model_proposal"]
    knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    project_epoch: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    generation: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    input_basis: DecisionBasis
    parent_event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    model_source: CandidateModelSource
    apply_request_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    apply_key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def validate_event_order(self) -> "ModelConflictCandidateEventPayload":
        if self.parent_event_seq >= self.event_seq:
            raise ValueError("model candidate event must follow its parent event")
        if self.input_basis.event_seq >= self.parent_event_seq:
            raise ValueError("model candidate parent must follow the input Decision basis")
        return self


class ModelConflictCandidateEvidenceEvent(_StrictPlanModel):
    project_id: str = Field(min_length=1, max_length=256)
    execution_id: str = Field(min_length=1, max_length=256)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    type: Literal["evidence.relation.model_conflict_candidate"]
    actor_id: str = Field(min_length=1, max_length=256)
    actor_kind: Literal["model"]
    created_at: str = Field(min_length=20, max_length=20)
    payload: ModelConflictCandidateEventPayload

    @model_validator(mode="after")
    def validate_envelope(self) -> "ModelConflictCandidateEvidenceEvent":
        if self.event_seq != self.payload.event_seq:
            raise ValueError("model evidence envelope sequence does not match payload")
        if not self.actor_id.startswith("service:"):
            raise ValueError("model evidence actor must be an internal service")
        _validate_evidence_audit_created_at(self.created_at)
        return self


EvidenceEventEnvelope = Annotated[
    EvidenceEvent | ModelConflictCandidateEvidenceEvent,
    Field(discriminator="actor_kind"),
]


class ModelConflictChildCommitment(_StrictPlanModel):
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    envelope_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ModelConflictBatchManifest(_StrictPlanModel):
    version: Literal[1]
    knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    children: list[ModelConflictChildCommitment] = Field(min_length=1, max_length=8)

    @model_validator(mode="after")
    def validate_child_order(self) -> "ModelConflictBatchManifest":
        sequences = [child.event_seq for child in self.children]
        if sequences != list(range(sequences[0], sequences[0] + len(sequences))):
            raise ValueError("model conflict child commitments must be consecutive and ordered")
        return self


class ModelConflictCreatedMapSample(_StrictPlanModel):
    client_key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    id: str = Field(min_length=1, max_length=256)


class ModelConflictCreatedMapCommitment(_StrictPlanModel):
    total_count: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    sample: list[ModelConflictCreatedMapSample] = Field(max_length=16)

    @model_validator(mode="after")
    def validate_sample(self) -> "ModelConflictCreatedMapCommitment":
        if len(self.sample) > self.total_count:
            raise ValueError("created-map sample exceeds its total count")
        return self


class ModelConflictParentEventPayload(_StrictPlanModel):
    execution_id: str = Field(min_length=1, max_length=256)
    outcome: Literal["planned", "incomplete"]
    result_kind: Literal["mutations", "completion", "work_remains", "terminal_limitation"]
    input_basis: DecisionBasis
    request_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    submission_key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    response_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    created_steps: ModelConflictCreatedMapCommitment
    created_goals: ModelConflictCreatedMapCommitment
    model_conflict_batch: ModelConflictBatchManifest

    @model_validator(mode="after")
    def validate_outcome(self) -> "ModelConflictParentEventPayload":
        if (self.outcome == "incomplete") != (self.result_kind == "terminal_limitation"):
            raise ValueError("model conflict parent outcome does not match result kind")
        return self


class PlanStepCreate(_StrictPlanModel):
    client_key: str = Field(min_length=1, max_length=256)
    from_: list[str] = Field(alias="from", min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=16 * 1024)
    goal_id: str | None = Field(default=None, min_length=1, max_length=256)
    priority: int = Field(default=0, ge=-_IJSON_MAX_INTEGER, le=_IJSON_MAX_INTEGER)
    test_key: _TestKey | None = None
    test_question: _TestText | None = None
    test_method: _TestText | None = None
    test_condition_fact_ids: _TestConditionFactIds | None = None

    @model_validator(mode="after")
    def validate_step_test_identity(self) -> "PlanStepCreate":
        if self.test_key is None:
            if any(value is not None for value in (self.test_question, self.test_method, self.test_condition_fact_ids)):
                raise ValueError("test identity requires a test_key")
        elif self.test_question is None or self.test_condition_fact_ids is None:
            raise ValueError("test identity requires a question and condition Fact IDs")
        return self

    @model_serializer(mode="wrap")
    def serialize_test_identity(self, handler):
        return _omit_null_test_fields(handler(self), TEST_IDENTITY_FIELDS)

    @field_validator("client_key", "goal_id")
    @classmethod
    def validate_text(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        return _validate_plan_description(value)

    @field_validator("from_")
    @classmethod
    def validate_sources(cls, value: list[str]) -> list[str]:
        if any(not source.strip() or len(source) > 256 for source in value):
            raise ValueError("source ids must be non-blank and at most 256 characters")
        if len(value) != len(set(value)):
            raise ValueError("source ids must not contain duplicates")
        return value


class PlanStepUpdate(_StrictPlanModel):
    id: str = Field(min_length=1, max_length=256)
    priority: int | None = Field(default=None, ge=-_IJSON_MAX_INTEGER, le=_IJSON_MAX_INTEGER)
    action: Literal["abandon"] | None = None

    @model_validator(mode="after")
    def validate_exact_action(self) -> "PlanStepUpdate":
        if (self.priority is None) == (self.action is None):
            raise ValueError("exactly one of priority or action=abandon is required")
        return self


class PlanSubGoalCreate(_StrictPlanModel):
    action: Literal["create"]
    client_key: str = Field(min_length=1, max_length=256)
    description: str = Field(min_length=1, max_length=16 * 1024)
    parent_goal_id: str = Field(min_length=1, max_length=256)
    priority: int = Field(default=0, ge=-_IJSON_MAX_INTEGER, le=_IJSON_MAX_INTEGER)

    @field_validator("client_key", "parent_goal_id")
    @classmethod
    def validate_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        return _validate_plan_description(value)


class PlanSubGoalDelete(_StrictPlanModel):
    action: Literal["delete"]
    id: str = Field(min_length=1, max_length=256)


PlanSubGoalChange = Annotated[
    PlanSubGoalCreate | PlanSubGoalDelete,
    Field(discriminator="action"),
]


class PlanCompletion(_StrictPlanModel):
    goal_id: str = Field(min_length=1, max_length=256)
    from_: list[str] = Field(alias="from", min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=16 * 1024)

    @field_validator("goal_id")
    @classmethod
    def validate_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        return _validate_plan_description(value)

    @field_validator("from_")
    @classmethod
    def validate_sources(cls, value: list[str]) -> list[str]:
        if any(not source.strip() or len(source) > 256 for source in value):
            raise ValueError("source ids must be non-blank and at most 256 characters")
        if len(value) != len(set(value)):
            raise ValueError("source ids must not contain duplicates")
        return value


class PlanWorkRemains(_StrictPlanModel):
    kind: Literal["work_remains"]


class PlanTerminalLimitation(_StrictPlanModel):
    kind: Literal["terminal_limitation"]
    code: str = Field(min_length=1, max_length=256)
    description: str = Field(min_length=1, max_length=16 * 1024)

    @field_validator("code")
    @classmethod
    def validate_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        return _validate_plan_description(value)


PlanNoOp = Annotated[
    PlanWorkRemains | PlanTerminalLimitation,
    Field(discriminator="kind"),
]


class PlanDeltaRequest(_StrictPlanModel):
    basis: DecisionBasis
    steps: list[PlanStepCreate] = Field(default_factory=list, max_length=64)
    step_updates: list[PlanStepUpdate] = Field(default_factory=list, max_length=64)
    sub_goals: list[PlanSubGoalChange] = Field(default_factory=list, max_length=64)
    completion: PlanCompletion | None = None
    no_op: PlanNoOp | None = None
    conflict_candidates: list[ModelConflictCandidate] = Field(default_factory=list, max_length=8)
    candidate_model: CandidateModelSource | None = None

    @model_validator(mode="after")
    def validate_result_shape(self) -> "PlanDeltaRequest":
        mutation_count = len(self.steps) + len(self.step_updates) + len(self.sub_goals)
        operation_count = (
            mutation_count
            + int(self.completion is not None)
            + int(self.no_op is not None)
            + len(self.conflict_candidates)
        )
        if operation_count > 64:
            raise ValueError("plan delta exceeds 64 operations")
        if sum((mutation_count > 0, self.completion is not None, self.no_op is not None)) != 1:
            raise ValueError("exactly one of mutations, completion, or no_op is required")
        if bool(self.conflict_candidates) != (self.candidate_model is not None):
            raise ValueError("candidate_model is required exactly when conflict_candidates is nonempty")
        canonical_candidates = sorted(
            self.conflict_candidates, key=lambda candidate: tuple(candidate.fact_ids)
        )
        pairs = [tuple(candidate.fact_ids) for candidate in canonical_candidates]
        if len(pairs) != len(set(pairs)):
            raise ValueError("conflict candidate pairs must not contain duplicates")
        object.__setattr__(self, "conflict_candidates", canonical_candidates)
        client_keys = [step.client_key for step in self.steps] + [
            change.client_key for change in self.sub_goals if isinstance(change, PlanSubGoalCreate)
        ]
        if len(client_keys) != len(set(client_keys)):
            raise ValueError("client keys must not contain duplicates")
        step_targets = [update.id for update in self.step_updates]
        goal_targets = [
            change.id for change in self.sub_goals if isinstance(change, PlanSubGoalDelete)
        ]
        if len(step_targets) != len(set(step_targets)) or len(goal_targets) != len(set(goal_targets)):
            raise ValueError("mutation targets must not contain duplicates")
        return self

    def is_duplicate_only(self, skipped_keys: list[str] | None) -> bool:
        return bool(
            skipped_keys and not self.step_updates and not self.sub_goals
            and {step.client_key for step in self.steps} == set(skipped_keys)
        )

    @model_serializer(mode="wrap")
    def serialize_compatibly(self, handler):
        data = handler(self)
        if not self.conflict_candidates:
            data.pop("conflict_candidates", None)
            data.pop("candidate_model", None)
        return data


class ConflictCandidateCommitResult(_StrictPlanModel):
    fact_ids: list[str] = Field(min_length=2, max_length=2)
    status: Literal["recorded", "already_recorded", "already_confirmed"]
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)

    @field_validator("fact_ids")
    @classmethod
    def validate_canonical_pair(cls, value: list[str]) -> list[str]:
        validated = StoredModelConflictCandidate._validated_fact_ids(value)
        if validated != sorted(validated):
            raise ValueError("conflict result Fact IDs must be canonical")
        return validated


class PlanCommit(_StrictPlanModel):
    execution_id: str = Field(min_length=1, max_length=256)
    outcome: Literal["planned", "incomplete"]
    project: ProjectMeta
    created_steps: dict[str, str]
    created_goals: dict[str, str]
    knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    planning_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    event_seq: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    acknowledged_knowledge_revision: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    acknowledged_decision_event_seq: int = Field(ge=0, le=_IJSON_MAX_INTEGER)
    skipped_duplicate_step_keys: list[str] | None = Field(default=None, min_length=1, max_length=64)
    conflict_candidate_results: list[ConflictCandidateCommitResult] | None = Field(
        default=None, min_length=1, max_length=8
    )

    @field_validator("project", mode="before")
    @classmethod
    def validate_project_shape(cls, value: object) -> object:
        if isinstance(value, dict) and set(value) != set(ProjectMeta.model_fields):
            raise ValueError("project must have exactly the ProjectMeta fields")
        return value

    @field_validator("created_steps", "created_goals")
    @classmethod
    def validate_created_maps(cls, value: dict[str, str]) -> dict[str, str]:
        if len(value) > 64:
            raise ValueError("created map exceeds 64 entries")
        if any(
            not key.strip()
            or not identifier.strip()
            or len(key) > 256
            or len(identifier) > 256
            for key, identifier in value.items()
        ):
            raise ValueError("created map keys and ids must be non-blank and at most 256 characters")
        if len(value.values()) != len(set(value.values())):
            raise ValueError("created ids must not contain duplicates")
        return value

    @model_validator(mode="after")
    def validate_skipped_duplicate_step_keys(self) -> "PlanCommit":
        keys = self.skipped_duplicate_step_keys
        if keys is not None:
            unique_keys = set(keys)
            if any(not key.strip() or len(key) > 256 for key in keys):
                raise ValueError("skipped duplicate Step keys must be non-blank and at most 256 characters")
            if len(unique_keys) != len(keys) or self.created_steps.keys() & unique_keys:
                raise ValueError("skipped duplicate Step keys must be unique and disjoint from created keys")
        return self

    @field_validator("conflict_candidate_results")
    @classmethod
    def validate_conflict_candidate_results(
        cls, value: list[ConflictCandidateCommitResult] | None
    ) -> list[ConflictCandidateCommitResult] | None:
        if value is None:
            return None
        pairs = [tuple(result.fact_ids) for result in value]
        if pairs != sorted(pairs) or len(pairs) != len(set(pairs)):
            raise ValueError("conflict candidate results must be unique and canonically ordered")
        return value

    @model_serializer(mode="wrap")
    def serialize_compatibly(self, handler):
        data = handler(self)
        if self.conflict_candidate_results is None:
            data.pop("conflict_candidate_results", None)
        if self.skipped_duplicate_step_keys is None:
            data.pop("skipped_duplicate_step_keys", None)
        return data


# ── Backward-compat: expose intents as steps ───────────────────────────
def _project_detail_intents_get(self: ProjectDetail) -> list[Step]:
    return self.steps


ProjectDetail.intents = property(_project_detail_intents_get)


class CreateHintInline(BaseModel):
    content: str
    creator: str

    @field_validator("content")
    @classmethod
    def normalize_content(cls, value: str) -> str:
        text = normalize_hint_content(value)
        if not text:
            raise ValueError("must not be empty")
        return text

    @field_validator("creator")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class CreateProjectRequest(BaseModel):
    title: str
    origin: str
    goal: str
    hints: list[CreateHintInline] | None = None

    @field_validator("title", "origin", "goal")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text



class CreateHintRequest(BaseModel):
    content: str
    creator: str

    @field_validator("content")
    @classmethod
    def normalize_content(cls, value: str) -> str:
        text = normalize_hint_content(value)
        if not text:
            raise ValueError("must not be empty")
        return text

    @field_validator("creator")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class CreateGoalRequest(BaseModel):
    description: str
    parent_goal_id: str | None = None
    priority: int = 0
    creator: str

    @field_validator("description", "creator")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class CreateStepRequest(BaseModel):
    from_: list[str] = Field(alias="from", min_length=1)
    description: str
    goal_id: str | None = None
    priority: int = 0
    creator: str
    worker: str | None = None

    model_config = {"populate_by_name": True}

    @field_validator("description", "creator", "worker")
    @classmethod
    def validate_non_empty_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text

    @field_validator("from_")
    @classmethod
    def validate_fact_ids(cls, value: list[str]) -> list[str]:
        cleaned = []
        for item in value:
            text = item.strip()
            if not text:
                raise ValueError("fact ids must not be empty")
            cleaned.append(text)
        if len(cleaned) != len(set(cleaned)):
            raise ValueError("fact ids must not contain duplicates")
        return cleaned


CreateIntentRequest = CreateStepRequest


class UpdateStepRequest(BaseModel):
    priority: int | None = None
    goal_id: str | None = None
    abandoned: Literal[True] | None = None

    model_config = {"extra": "forbid"}


class UpdateGoalRequest(BaseModel):
    priority: int | None = None
    description: str | None = None

    model_config = {"extra": "forbid"}

    @field_validator("description")
    @classmethod
    def validate_optional_description(cls, value: str | None) -> str | None:
        if value is None:
            return None
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class CreateFindingRequest(BaseModel):
    title: str
    description: str
    severity: Literal["critical", "high", "medium", "low", "info"] = "info"
    kind: str = "finding"
    data: dict[str, Any] = Field(default_factory=dict)
    fact_id: str | None = None

    @field_validator("title", "description", "kind")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class HeartbeatRequest(BaseModel):
    worker: str

    @field_validator("worker")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class ExecuteClaimRequest(HeartbeatRequest):
    model_config = {"extra": "forbid"}


class DecideClaimRequest(BaseModel):
    worker: str
    trigger: str

    @field_validator("worker", "trigger")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


ReasonClaimRequest = DecideClaimRequest


class ConcludeTestMetadata(BaseModel):
    model_config = ConfigDict(extra="forbid")

    test_result: TestResult | None = None
    test: ConcludeTestIdentity | None = None

    @field_validator("test_result", "test", mode="before")
    @classmethod
    def reject_null_test_fields(cls, value: Any) -> Any:
        if value is None:
            raise ValueError("optional test fields must be omitted rather than null")
        return value

    @model_serializer(mode="wrap")
    def serialize_test_metadata(self, handler):
        data = handler(self)
        # The legacy request hash includes finding=null but no test fields.
        for field in ("test_result", "test"):
            if data.get(field) is None:
                data.pop(field, None)
        return data


class ConcludeRequest(ConcludeTestMetadata):
    worker: str
    description: str
    finding: CreateFindingRequest | None = None

    @field_validator("worker", "description")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


_MAX_ARTIFACT_BYTES = 8 * 1024 * 1024
_MAX_ARTIFACT_BASE64_LENGTH = ((_MAX_ARTIFACT_BYTES + 2) // 3) * 4
_MEDIA_TYPE_TOKEN = re.compile(r"^[A-Za-z0-9!#$&^_.+-]+$")


class ArtifactProvenance(_StrictPlanModel):
    source_type: Literal["tool", "burp", "manual", "legacy_screenshot"]
    source_id: str | None = Field(default=None, min_length=1, max_length=256)
    tool_invocation_id: str | None = Field(default=None, min_length=1, max_length=256)
    captured_at: str | None = None
    redaction_policy_version: str | None = Field(default=None, min_length=1, max_length=256)

    @field_validator("source_id", "tool_invocation_id", "redaction_policy_version")
    @classmethod
    def validate_optional_text(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("captured_at")
    @classmethod
    def validate_captured_at(cls, value: str | None) -> str | None:
        if value is None:
            return None
        try:
            parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError as exc:
            raise ValueError("must be a canonical UTC timestamp") from exc
        if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
            raise ValueError("must be a canonical UTC timestamp")
        return value


class RegisterArtifactRequest(_StrictPlanModel):
    kind: Literal["tool_output", "http_request", "http_response", "screenshot", "diagnostic"]
    media_type: str = Field(min_length=3, max_length=255)
    content_base64: str = Field(max_length=_MAX_ARTIFACT_BASE64_LENGTH)
    redaction: Literal["none", "credentials_removed"]
    provenance: ArtifactProvenance | None = None

    @field_validator("media_type")
    @classmethod
    def normalize_media_type(cls, value: str) -> str:
        if not value.isascii() or any(ord(character) < 32 or ord(character) == 127 for character in value):
            raise ValueError("must be a valid ASCII media type")
        parts: list[str] = []
        start = 0
        quoted = escaped = False
        for index, character in enumerate(value):
            if quoted and escaped:
                escaped = False
            elif quoted and character == "\\":
                escaped = True
            elif character == '"':
                quoted = not quoted
            elif character == ";" and not quoted:
                parts.append(value[start:index].strip())
                start = index + 1
        if quoted or escaped:
            raise ValueError("must have valid media type parameters")
        parts.append(value[start:].strip())
        if not parts or "/" not in parts[0]:
            raise ValueError("must be a valid media type")
        media_parts = parts[0].split("/")
        if len(media_parts) != 2 or any(_MEDIA_TYPE_TOKEN.fullmatch(part) is None for part in media_parts):
            raise ValueError("must be a valid media type")
        normalized = "/".join(part.lower() for part in media_parts)
        for parameter in parts[1:]:
            if "=" not in parameter:
                raise ValueError("must have valid media type parameters")
            name, parameter_value = (part.strip() for part in parameter.split("=", 1))
            if _MEDIA_TYPE_TOKEN.fullmatch(name) is None or not parameter_value:
                raise ValueError("must have valid media type parameters")
            if parameter_value.startswith('"'):
                if not parameter_value.endswith('"') or len(parameter_value) < 2:
                    raise ValueError("must have valid media type parameters")
                escaped = False
                for character in parameter_value[1:-1]:
                    if escaped:
                        escaped = False
                    elif character == "\\":
                        escaped = True
                    elif character == '"':
                        raise ValueError("must have valid media type parameters")
                if escaped:
                    raise ValueError("must have valid media type parameters")
            elif _MEDIA_TYPE_TOKEN.fullmatch(parameter_value) is None:
                raise ValueError("must have valid media type parameters")
            normalized += f";{name.lower()}={parameter_value}"
        if len(normalized) > 255:
            raise ValueError("normalized media type exceeds 255 characters")
        return normalized

    @field_validator("content_base64")
    @classmethod
    def validate_content_base64(cls, value: str) -> str:
        try:
            encoded = value.encode("ascii")
            decoded = base64.b64decode(encoded, validate=True)
        except (UnicodeEncodeError, binascii.Error) as exc:
            raise ValueError("must be canonical base64") from exc
        if len(decoded) > _MAX_ARTIFACT_BYTES:
            raise ValueError("decoded Artifact exceeds 8 MiB")
        if base64.b64encode(decoded) != encoded:
            raise ValueError("must be canonical base64")
        return value

    def decoded_content(self) -> bytes:
        return base64.b64decode(self.content_base64.encode("ascii"), validate=True)


class ArtifactMetadata(_StrictPlanModel):
    artifact_id: str = Field(pattern=r"^art_[0-9a-f]{32}$")
    project_id: str = Field(min_length=1, max_length=256)
    execution_id: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    )
    kind: Literal["tool_output", "http_request", "http_response", "screenshot", "diagnostic"]
    media_type: str = Field(min_length=3, max_length=255)
    byte_length: int = Field(ge=0, le=_MAX_ARTIFACT_BYTES)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    redaction: Literal["none", "credentials_removed"]
    provenance: ArtifactProvenance | None = None
    created_at: str

    @field_validator("media_type")
    @classmethod
    def validate_normalized_media_type(cls, value: str) -> str:
        if RegisterArtifactRequest.normalize_media_type(value) != value:
            raise ValueError("must be normalized")
        return value

    @field_validator("created_at")
    @classmethod
    def validate_created_at(cls, value: str) -> str:
        try:
            parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
        except ValueError as exc:
            raise ValueError("must be a canonical UTC timestamp") from exc
        if parsed.strftime("%Y-%m-%dT%H:%M:%SZ") != value:
            raise ValueError("must be a canonical UTC timestamp")
        return value


class PublishFactRequest(_StrictPlanModel):
    description: str = Field(min_length=1, max_length=16 * 1024)
    kind: Literal["observation", "inference", "negative_result", "execution_error"]
    source_fact_ids: list[str] = Field(default_factory=list, max_length=64)
    artifact_ids: list[str] = Field(default_factory=list, max_length=64)

    @field_validator("description")
    @classmethod
    def validate_description(cls, value: str) -> str:
        return _validate_plan_description(value)

    @field_validator("source_fact_ids", "artifact_ids")
    @classmethod
    def validate_ids(cls, value: list[str]) -> list[str]:
        if any(not identifier.strip() or len(identifier) > 256 for identifier in value):
            raise ValueError("ids must be non-blank and at most 256 characters")
        if len(value) != len(set(value)):
            raise ValueError("ids must not contain duplicates")
        return value

    @model_validator(mode="after")
    def validate_provenance(self) -> "PublishFactRequest":
        if self.kind == "inference" and not self.source_fact_ids:
            raise ValueError("inference Facts require at least one source Fact")
        if self.kind in {"observation", "negative_result", "execution_error"} and not self.artifact_ids:
            raise ValueError(f"{self.kind} Facts require at least one Artifact")
        return self


class FinishStepRequest(_StrictPlanModel):
    outcome_fact_id: str = Field(min_length=1, max_length=256)

    @field_validator("outcome_fact_id")
    @classmethod
    def validate_outcome_fact_id(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value


class CompleteRequest(BaseModel):
    from_: list[str] = Field(alias="from", min_length=1)
    description: str
    worker: str

    model_config = {"populate_by_name": True}

    @field_validator("description", "worker")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text

    @field_validator("from_")
    @classmethod
    def validate_fact_ids(cls, value: list[str]) -> list[str]:
        cleaned = []
        for item in value:
            text = item.strip()
            if not text:
                raise ValueError("fact ids must not be empty")
            cleaned.append(text)
        if len(cleaned) != len(set(cleaned)):
            raise ValueError("fact ids must not contain duplicates")
        return cleaned


class ConcludeResponse(BaseModel):
    fact: Fact | None = None
    step: Step | None = None
    finding: Finding | None = None


class RuntimeLifecyclePayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class RuntimeTerminalPayload(RuntimeLifecyclePayload):
    outcome: Literal["settled", "cancelled", "failed", "lost"]
    exit_code: int | None
    reason: str | None = Field(max_length=4096)

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value


DISPATCHER_LOCAL_REAP_SUPERVISOR = "dispatcher-local-reap-v1"


class DispatcherLocalReapCandidate(RuntimeLifecyclePayload):
    project_id: str = Field(min_length=1)
    execution_id: str = Field(min_length=36, max_length=36)
    kind: Literal["decide", "execute"]
    project_epoch: int = Field(ge=0, le=2**53 - 1)
    generation: int = Field(ge=1, le=2**53 - 1)
    lease_expires_at: str | None
    runtime_seq: Literal[1, 2]
    exit_observed: bool


class CleanupConfirmedPayload(RuntimeLifecyclePayload):
    supervisor_id: str = Field(max_length=256)
    processes_remaining: Literal[0]
    reaped: Literal[True]
    pipes_drained: bool
    note: str = Field(max_length=4096)

    @field_validator("processes_remaining", mode="before")
    @classmethod
    def validate_exact_zero(cls, value: object) -> object:
        if type(value) is not int or value != 0:
            raise ValueError("must be the integer 0")
        return value

    @field_validator("reaped", mode="before")
    @classmethod
    def validate_exact_true(cls, value: object) -> object:
        if type(value) is not bool or value is not True:
            raise ValueError("must be the boolean true")
        return value

    @field_validator("supervisor_id", "note")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value


class RuntimeLifecycleEvent(BaseModel):
    runtime_seq: int = Field(ge=1, le=2**53 - 1)

    model_config = ConfigDict(extra="forbid", strict=True)


class RuntimeTerminalEvent(RuntimeLifecycleEvent):
    type: Literal["runtime_terminal"]
    payload: RuntimeTerminalPayload


class CleanupConfirmedEvent(RuntimeLifecycleEvent):
    type: Literal["cleanup_confirmed"]
    payload: CleanupConfirmedPayload


RuntimeLifecycleEventRequest = Annotated[
    RuntimeTerminalEvent | CleanupConfirmedEvent,
    Field(discriminator="type"),
]


class RuntimeLifecycleEventResponse(BaseModel):
    execution_id: str
    runtime_seq: int
    type: Literal["runtime_terminal", "cleanup_confirmed"]
    event_seq: int
    cleanup_confirmed: bool

    model_config = ConfigDict(extra="forbid")


class ReconcileStepRequest(_StrictPlanModel):
    disposition: Literal["retry_safe"]
    note: str = Field(min_length=1, max_length=4096)


class ApproveStepRetryRequest(_StrictPlanModel):
    note: str = Field(min_length=1, max_length=4096)


class BatchApproveStepRetryItem(_StrictPlanModel):
    step_id: str = Field(min_length=1, max_length=256)
    execution_id: str = Field(min_length=36, max_length=36)
    generation: int = Field(ge=1, le=2**53 - 1)
    note: str = Field(min_length=1, max_length=4096)
    idempotency_key: str = Field(min_length=1, max_length=128)


class ReconcileStepResponse(_StrictPlanModel):
    project_id: str
    step_id: str
    execution_id: str
    disposition: Literal["retry_safe"]
    generation: int = Field(ge=1)
    event_seq: int = Field(ge=1)


class BatchApproveStepRetriesRequest(_StrictPlanModel):
    approvals: list[BatchApproveStepRetryItem] = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def validate_distinct_ordered_approvals(self) -> BatchApproveStepRetriesRequest:
        step_ids = [approval.step_id for approval in self.approvals]
        execution_ids = [approval.execution_id for approval in self.approvals]
        keys = [approval.idempotency_key for approval in self.approvals]
        if (
            step_ids != sorted(step_ids)
            or len(step_ids) != len(set(step_ids))
            or len(execution_ids) != len(set(execution_ids))
            or len(keys) != len(set(keys))
        ):
            raise ValueError("batch retry approvals must be ordered and distinct")
        return self


class BatchApproveStepRetriesResponse(_StrictPlanModel):
    approvals: list[ReconcileStepResponse]


class UpdateProjectStatusRequest(BaseModel):
    status: Literal["active", "stopped"]
    interruption_policy: InterruptionPolicy | None = None

    @model_validator(mode="after")
    def validate_interruption_policy(self) -> "UpdateProjectStatusRequest":
        if (
            "interruption_policy" in self.model_fields_set
            and self.interruption_policy is None
        ):
            raise ValueError("interruption_policy must be omitted or use a supported value")
        if self.status == "active" and self.interruption_policy is not None:
            raise ValueError("interruption_policy is only valid when status is stopped")
        return self


class UpdateProjectTitleRequest(BaseModel):
    title: str

    @field_validator("title")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class ReopenRequest(BaseModel):
    description: str
    creator: str

    @field_validator("description", "creator")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text


class ReopenResponse(BaseModel):
    project: ProjectMeta
    fact: Fact
    step: Step
    goal: Goal | None = None


class CompleteGoalRequest(BaseModel):
    from_: list[str] = Field(alias="from", min_length=1)
    description: str
    worker: str

    model_config = {"populate_by_name": True}

    @field_validator("description", "worker")
    @classmethod
    def validate_non_empty_text(cls, value: str) -> str:
        text = value.strip()
        if not text:
            raise ValueError("must not be empty")
        return text

    @field_validator("from_")
    @classmethod
    def validate_fact_ids(cls, value: list[str]) -> list[str]:
        cleaned = []
        for item in value:
            text = item.strip()
            if not text:
                raise ValueError("fact ids must not be empty")
            cleaned.append(text)
        if len(cleaned) != len(set(cleaned)):
            raise ValueError("fact ids must not contain duplicates")
        return cleaned


ProjectDetail.model_rebuild()
