from __future__ import annotations

import base64
import binascii
from datetime import datetime
import re
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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
    """A step describing how to produce new facts from existing facts."""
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

    model_config = {"populate_by_name": True}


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


class ProjectDetail(BaseModel):
    project: ProjectMeta
    facts: list[Fact]
    steps: list[Step]
    goals: list[Goal]
    findings: list[Finding]
    hints: list[Hint]


class _StrictPlanModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


_IJSON_MAX_INTEGER = 2**53 - 1
_MAX_PLAN_DESCRIPTION_BYTES = 16 * 1024
_MAX_EVIDENCE_SCOPE_LABEL_BYTES = 256
_MAX_EVIDENCE_REASON_BYTES = 512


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


EvidenceCommand = Annotated[
    BindConditionCommand | AdvanceConditionCommand | RetractConditionCommand,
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


EvidenceCommandResult = Annotated[
    BindConditionResult | AdvanceConditionResult | RetractConditionResult,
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


EvidenceEventPayload = Annotated[
    BindConditionEventPayload
    | AdvanceConditionEventPayload
    | RetractConditionEventPayload,
    Field(discriminator="command"),
]


class EvidenceEvent(_StrictPlanModel):
    project_id: str = Field(min_length=1, max_length=256)
    event_seq: int = Field(ge=1, le=_IJSON_MAX_INTEGER)
    type: Literal[
        "evidence.condition.bound",
        "evidence.condition.advanced",
        "evidence.condition.retracted",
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


class PlanStepCreate(_StrictPlanModel):
    client_key: str = Field(min_length=1, max_length=256)
    from_: list[str] = Field(alias="from", min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=16 * 1024)
    goal_id: str | None = Field(default=None, min_length=1, max_length=256)
    priority: int = Field(default=0, ge=-_IJSON_MAX_INTEGER, le=_IJSON_MAX_INTEGER)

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

    @model_validator(mode="after")
    def validate_result_shape(self) -> "PlanDeltaRequest":
        mutation_count = len(self.steps) + len(self.step_updates) + len(self.sub_goals)
        operation_count = mutation_count + int(self.completion is not None) + int(self.no_op is not None)
        if operation_count > 64:
            raise ValueError("plan delta exceeds 64 operations")
        if sum((mutation_count > 0, self.completion is not None, self.no_op is not None)) != 1:
            raise ValueError("exactly one of mutations, completion, or no_op is required")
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


class ConcludeRequest(BaseModel):
    worker: str
    description: str
    finding: CreateFindingRequest | None = None

    model_config = {"extra": "forbid"}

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


class ReconcileStepResponse(_StrictPlanModel):
    project_id: str
    step_id: str
    execution_id: str
    disposition: Literal["retry_safe"]
    generation: int = Field(ge=1)
    event_seq: int = Field(ge=1)


class UpdateProjectStatusRequest(BaseModel):
    status: Literal["active", "stopped"]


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
