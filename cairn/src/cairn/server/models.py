from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

FactKind = Literal["observation", "inference", "negative_result", "execution_error"]
TestResult = Literal["supported", "not_observed", "inconclusive", "execution_error"]
CapabilityType = Literal["credential", "token", "session", "host_access", "key", "exploit", "other"]
CapabilityStatus = Literal["active", "revoked", "expired"]


ATTEMPT_TEST_RESULTS: frozenset[str] = frozenset({"not_observed", "inconclusive", "execution_error"})
ATTEMPT_FACT_KINDS: frozenset[str] = frozenset({"negative_result", "execution_error"})


def is_attempt_outcome(test_result: str | None, kind: str | None = None) -> bool:
    """Return True for execution attempts that are history, not authoritative evidence."""
    return test_result in ATTEMPT_TEST_RESULTS or kind in ATTEMPT_FACT_KINDS


def is_attempt_fact(fact: object) -> bool:
    return is_attempt_outcome(
        getattr(fact, "test_result", None),
        getattr(fact, "kind", None),
    )


def fact_kind_for_test_result(test_result: TestResult | None) -> FactKind:
    if test_result == "not_observed":
        return "negative_result"
    if test_result == "execution_error":
        return "execution_error"
    return "observation"


class Fact(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str
    description: str
    producer_step_id: str | None = None
    producer_execution_id: str | None = None
    kind: FactKind = "observation"
    created_at: str | None = None
    source_fact_ids: list[str] = Field(default_factory=list)
    artifact_ids: list[str] = Field(default_factory=list)
    interim: bool = False
    test_result: TestResult | None = None
    test_key: str | None = None
    test_question: str | None = None
    test_method: str | None = None
    test_condition_fact_ids: list[str] | None = None

    @model_validator(mode="after")
    def validate_test_result_kind(self) -> "Fact":
        if self.test_result is not None and self.kind != fact_kind_for_test_result(self.test_result):
            raise ValueError("Fact kind does not match test_result")
        return self


class Goal(BaseModel):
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
    model_config = ConfigDict(populate_by_name=True)


class Step(BaseModel):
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
    failure_count: int | None = None
    test_key: str | None = None
    test_question: str | None = None
    test_method: str | None = None
    test_condition_fact_ids: list[str] | None = None
    model_config = ConfigDict(populate_by_name=True)


class Finding(BaseModel):
    id: str
    project_id: str
    step_id: str | None = None
    fact_id: str | None = None
    kind: str = "security_vulnerability"
    severity: str = "info"
    title: str
    description: str
    location: str | None = None
    evidence_artifact_id: str | None = None
    verification: str | None = None
    verification_detail: str | None = None
    created_at: str


class Capability(BaseModel):
    id: str
    project_id: str
    type: CapabilityType
    value_ref: str
    scope: str | None = None
    source_fact_id: str | None = None
    acquired_at: str
    status: CapabilityStatus = "active"


class Hint(BaseModel):
    id: str
    content: str
    creator: str
    created_at: str

    @field_validator("content")
    @classmethod
    def non_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value.strip()


class ProjectDecide(BaseModel):
    worker: str
    trigger: str
    started_at: str
    last_heartbeat_at: str


class ProjectMeta(BaseModel):
    id: str
    title: str
    status: Literal["active", "stopped", "completed"]
    mode: Literal["general", "pentest", "ctf"] | None = None
    project_epoch: int = 0
    bootstrap_enabled: bool = True
    created_at: str
    decide: ProjectDecide | None = None


class ProjectSummary(ProjectMeta):
    fact_count: int
    step_count: int
    working_step_count: int
    unclaimed_step_count: int
    goal_count: int
    finding_count: int = 0
    hint_count: int
    knowledge_revision: int = 0
    planning_revision: int = 0
    event_seq: int = 0
    acknowledged_knowledge_revision: int = 0
    acknowledged_decision_event_seq: int = 0
    decide_generation: int = 0
    decision_event_pending: bool = False


class ProjectDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")
    project: ProjectMeta
    facts: list[Fact]
    attempts: list[Fact] = Field(default_factory=list)
    steps: list[Step]
    goals: list[Goal]
    findings: list[Finding] = Field(default_factory=list)
    hints: list[Hint]


class ProjectHintInput(BaseModel):
    content: str
    creator: str | None = "Human"


class CreateProjectRequest(BaseModel):
    title: str
    origin: str
    goal: str
    mode: Literal["general", "pentest", "ctf"] | None = None
    bootstrap_enabled: bool = True
    hints: list[str | ProjectHintInput] = Field(default_factory=list)


class CreateStepRequest(BaseModel):
    from_: list[str] = Field(alias="from")
    description: str
    creator: str
    goal_id: str | None = None
    priority: int = 0
    model_config = ConfigDict(populate_by_name=True)


class UpdateStepRequest(BaseModel):
    priority: int | None = None
    goal_id: str | None = None
    abandoned: bool | None = None
    # Conditional abandon guard: when true, ignore the abandon if the step was
    # claimed since the caller's snapshot (closes the fetch->PATCH claim race).
    if_unclaimed: bool = False
    # Operator revival: setting this back to 0 restores automatic dispatch for a
    # step the schedule dropped at the retry cap. No configuration, no new state.
    failure_count: int | None = Field(default=None, ge=0)


class WorkerRequest(BaseModel):
    worker: str


class ReleaseStepRequest(WorkerRequest):
    failure_reason: str | None = Field(default=None, max_length=256)


class ReleaseDecideRequest(WorkerRequest):
    status: Literal["succeeded", "failed", "cancelled"] | None = None


class CommitDecideRequest(WorkerRequest):
    steps: list[dict] = Field(default_factory=list)
    step_updates: list[dict] = Field(default_factory=list)
    sub_goals: list[dict] = Field(default_factory=list)


class DecideClaimRequest(WorkerRequest):
    trigger: str = "event"


class CreateGoalRequest(BaseModel):
    description: str
    creator: str = "planner"
    parent_goal_id: str | None = None
    priority: int = 0


class UpdateGoalRequest(BaseModel):
    priority: int | None = None
    description: str | None = None


class CompleteGoalRequest(BaseModel):
    from_: list[str] = Field(alias="from")
    description: str
    worker: str
    model_config = ConfigDict(populate_by_name=True)


class CreateHintRequest(BaseModel):
    content: str
    creator: str | None = "Human"

    @field_validator("content")
    @classmethod
    def non_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty")
        return value.strip()

    @field_validator("creator")
    @classmethod
    def normalize_creator(cls, value: str | None) -> str:
        return (value or "").strip() or "Human"


class CreateFindingRequest(BaseModel):
    step_id: str | None = None
    fact_id: str | None = None
    kind: str = "security_vulnerability"
    severity: str = "info"
    title: str
    description: str
    location: str | None = None
    evidence_artifact_id: str | None = None
    verification: str | None = None
    verification_detail: str | None = None


class CreateCapabilityRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    type: CapabilityType
    value_ref: str
    scope: str | None = None
    source_fact_id: str | None = None

    @field_validator("value_ref", "source_fact_id")
    @classmethod
    def non_empty_reference(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("must not be empty")
        return value.strip() if value is not None else None

    @field_validator("scope")
    @classmethod
    def normalize_scope(cls, value: str | None) -> str | None:
        if value is None:
            return None
        normalized = value.strip()
        return normalized or None


class RegisterArtifactRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    kind: Literal[
        "tool_output", "http_request", "http_response", "screenshot", "diagnostic", "secret",
    ]
    media_type: str
    content_base64: str
    redaction: Literal["none", "credentials_removed", "redact"]
    provenance: dict | None = None


class ArtifactMetadata(BaseModel):
    artifact_id: str
    project_id: str
    execution_id: str | None
    kind: str
    media_type: str
    byte_length: int
    sha256: str
    redaction: str
    provenance: dict | None = None
    created_at: str


class FactTestIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    key: str
    question: str
    method: str | None = None
    condition_fact_ids: list[str]


class PublishFactRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    description: str
    kind: FactKind
    source_fact_ids: list[str]
    artifact_ids: list[str]
    test_result: TestResult | None = None
    test: FactTestIdentity | None = None
    interim: bool = False


class FinishStepRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    outcome_fact_id: str


_INFORMATIONAL_EXACT_KINDS: frozenset[str] = frozenset({
    "observation",
    "negative_result",
    "recon",
    "reconnaissance",
    "inventory",
    "enumeration",
    "attack_surface",
    "service_state",
    "service_mapping",
    "network_reachability",
    "network_service_mapping",
})
_INFORMATIONAL_KIND_PREFIXES: tuple[str, ...] = ("recon_", "reconnaissance_")
_INFORMATIONAL_KIND_SUFFIXES: tuple[str, ...] = (
    "_observation",
    "_inventory",
    "_characterization",
    "_assessment",
    "_service_mapping",
    "_service_state",
)


def is_informational_finding_kind(kind: str | None) -> bool:
    """Return True when a Finding kind denotes routine recon/observation rather than a vulnerability."""
    norm = str(kind or "").strip().lower()
    if not norm:
        return False
    return (
        norm in _INFORMATIONAL_EXACT_KINDS
        or norm.startswith(_INFORMATIONAL_KIND_PREFIXES)
        or norm.endswith(_INFORMATIONAL_KIND_SUFFIXES)
    )
