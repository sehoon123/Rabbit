"""Typed, text-free measurements of Decision capacity refusals."""

from typing import Annotated, Final, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

FINDING_SUMMARY_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v4"]] = (
    "rabbit:decision-context:selected-v4"
)
REVIEW_SHEET_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v5"]] = (
    "rabbit:decision-context:selected-v5"
)
RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v6"]] = (
    "rabbit:decision-context:selected-v6"
)
FINDING_COHORT_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v7"]] = (
    "rabbit:decision-context:selected-v7"
)
FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v8"]] = (
    "rabbit:decision-context:selected-v8"
)
SELECTED_DECISION_CONTEXT_POLICY = FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
LIVE_SELECTED_CAPACITY_POLICIES = frozenset({
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY, RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_DECISION_CONTEXT_POLICY, FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
})
MAX_DECISION_CONTEXT_UTF8_BYTES = 32 * 1024
MAX_DECISION_RETRIEVAL_UTF8_BYTES = 16 * 1024
MAX_DECISION_REVIEW_UTF8_BYTES = 6_144
MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES = 2 * 1024
SNAPSHOT_CAPACITY_POLICY = "rabbit:decision-snapshot:freeze-v1"
EVIDENCE_CAPACITY_POLICY = "rabbit:evidence-projection:capacity-v1"

CapacityComponent = Literal[
    "origin_and_project_metadata", "top_level_goals", "global_progress_overview",
    "open_steps", "failed_steps", "unresolved_failures", "evidence_corrections_and_reviews", "inconclusive_tests",
    "decision_review", "context_index", "fact_originals_index", "snapshot_bytes", "evidence_entries",
    "evidence_review_entries", "evidence_path_ids", "evidence_condition_transitions", "evidence_condition_history",
]

CapacityUnit = Literal["utf8_bytes", "entries", "path_ids"]
CapacityPolicy = Literal[
    "rabbit:decision-context:selected-v4", "rabbit:decision-context:selected-v5",
    "rabbit:decision-context:selected-v6", "rabbit:decision-context:selected-v7",
    "rabbit:decision-context:selected-v8",
    "rabbit:decision-snapshot:freeze-v1", "rabbit:evidence-projection:capacity-v1",
]
CapacitySource = Literal["freeze", "retained_apply", "prospective_apply", "dispatcher", "scheduling_read"]

Counter = Annotated[int, Field(ge=0, le=2**53 - 1)]
SnapshotDigest = Annotated[str, Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$")]


class CapacityMeasurement(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    policy: CapacityPolicy
    component: CapacityComponent
    observed_value: Counter
    unit: CapacityUnit
    limit: Counter
    is_lower_bound: bool
    item_count: Counter | None

    @model_validator(mode="after")
    def validate_refusal(self) -> "CapacityMeasurement":
        if self.component == "snapshot_bytes":
            policy, unit = SNAPSHOT_CAPACITY_POLICY, "utf8_bytes"
        elif self.component in ("evidence_entries", "evidence_review_entries", "evidence_condition_transitions"):
            policy, unit = EVIDENCE_CAPACITY_POLICY, "entries"
        elif self.component == "evidence_path_ids":
            policy, unit = EVIDENCE_CAPACITY_POLICY, "path_ids"
        elif self.component == "evidence_condition_history":
            policy, unit = EVIDENCE_CAPACITY_POLICY, "utf8_bytes"
        elif self.component == "decision_review":
            policy, unit = REVIEW_SHEET_DECISION_CONTEXT_POLICY, "utf8_bytes"
        elif self.policy in LIVE_SELECTED_CAPACITY_POLICIES or self.policy == REVIEW_SHEET_DECISION_CONTEXT_POLICY:
            policy, unit = self.policy, "utf8_bytes"
        else:
            raise ValueError("invalid capacity measurement")
        if (self.policy, self.unit) != (policy, unit) or self.observed_value <= self.limit:
            raise ValueError("invalid capacity measurement")
        return self


class CapacityBasis(CapacityMeasurement):
    basis_version: Literal[1] = 1
    source: CapacitySource
    project_created_at: Annotated[str, Field(min_length=1, max_length=64)]
    snapshot_sha256: SnapshotDigest | None
    execution_id: Annotated[str, Field(
        min_length=36, max_length=36, pattern=r"^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$",
    )] | None = None
    generation: Annotated[int, Field(ge=1, le=2**53 - 1)] | None = None
    input_snapshot_sha256: SnapshotDigest | None = None
    apply_request_sha256: SnapshotDigest | None = None

    @model_validator(mode="after")
    def validate_basis(self) -> "CapacityBasis":
        if self.policy == REVIEW_SHEET_DECISION_CONTEXT_POLICY:
            raise ValueError("selected-v5 capacity is shadow-only")
        if self.policy != EVIDENCE_CAPACITY_POLICY and self.snapshot_sha256 is None:
            raise ValueError("serialized capacity basis requires a snapshot digest")
        execution = (self.execution_id, self.generation, self.input_snapshot_sha256)
        if self.source in ("freeze", "scheduling_read"):
            if any(value is not None for value in execution) or self.policy in LIVE_SELECTED_CAPACITY_POLICIES:
                raise ValueError("pre-claim basis does not name an execution or selected policy")
        elif any(value is None for value in execution):
            raise ValueError("capacity basis requires an execution identity")
        if self.source == "scheduling_read" and (
            self.policy != EVIDENCE_CAPACITY_POLICY or self.snapshot_sha256 is not None
        ):
            raise ValueError("scheduling read basis requires an unserialized evidence projection refusal")
        if (self.source == "prospective_apply") != (self.apply_request_sha256 is not None):
            raise ValueError("prospective capacity basis requires an Apply request digest")
        if self.source == "dispatcher" and (
            self.policy not in LIVE_SELECTED_CAPACITY_POLICIES or self.snapshot_sha256 != self.input_snapshot_sha256
        ):
            raise ValueError("dispatcher basis must bind to the selected Decision input snapshot")
        return self


class DecisionCapacityReport(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    snapshot_sha256: SnapshotDigest
    measurement: CapacityMeasurement

    @model_validator(mode="after")
    def validate_policy(self) -> "DecisionCapacityReport":
        if self.measurement.policy not in LIVE_SELECTED_CAPACITY_POLICIES:
            raise ValueError("only live selected Decision context capacity can be reported")
        return self


class SchedulingCapacityReport(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    project_created_at: Annotated[str, Field(min_length=1, max_length=64)]
    project_epoch: Counter
    measurement: CapacityMeasurement

    @model_validator(mode="after")
    def validate_policy(self) -> "SchedulingCapacityReport":
        if self.measurement.policy != EVIDENCE_CAPACITY_POLICY:
            raise ValueError("only evidence projection capacity can be reported before claim")
        return self
