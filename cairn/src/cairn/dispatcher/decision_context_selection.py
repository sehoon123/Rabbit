from __future__ import annotations

from collections import Counter, OrderedDict, defaultdict, deque
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
import hashlib
from itertools import batched, chain, islice
import json
from typing import Any, Final, Literal, TYPE_CHECKING

from cairn.context_capacity import (
    FINDING_COHORT_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    LIVE_SELECTED_CAPACITY_POLICIES,
    MAX_DECISION_CONTEXT_UTF8_BYTES,
    MAX_DECISION_RETRIEVAL_UTF8_BYTES,
    MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES,
    MAX_DECISION_REVIEW_UTF8_BYTES,
    REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    SELECTED_DECISION_CONTEXT_POLICY,
    CapacityComponent,
    CapacityMeasurement,
)
from cairn.decision_review import FrozenDecisionReview
from cairn.dispatcher.decision_review_sheet import (
    DECISION_REVIEW_FILENAME,
    decision_review_budget_material_sha256,
    fit_decision_review_sheet,
)
from cairn.dispatcher.prompting import step_evidence_path
from cairn.server.finding_projection import finding_cohort_id, is_reportable_finding
from cairn.server.models import (
    ConfirmConflictView,
    EvidenceRelationView,
    EvidenceViewV2,
    Fact,
    Finding,
    Goal,
    ProjectDetail,
    Step,
    SupersedesView,
)
from cairn.server.step_admission import is_open_step, snapshot_execute_frontier

if TYPE_CHECKING:
    from cairn.dispatcher.decision_context import EvidenceAssessment, FrozenDecisionSnapshot


LEGACY_SELECTED_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v1"]] = (
    "rabbit:decision-context:selected-v1"
)
GROUPED_HISTORY_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v2"]] = (
    "rabbit:decision-context:selected-v2"
)
ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY: Final[Literal["rabbit:decision-context:selected-v3"]] = (
    "rabbit:decision-context:selected-v3"
)
SelectedDecisionContextPolicy = Literal[
    "rabbit:decision-context:selected-v1", "rabbit:decision-context:selected-v2",
    "rabbit:decision-context:selected-v3", "rabbit:decision-context:selected-v4",
    "rabbit:decision-context:selected-v5", "rabbit:decision-context:selected-v6",
    "rabbit:decision-context:selected-v7", "rabbit:decision-context:selected-v8",
]


@dataclass(frozen=True, slots=True)
class SelectedDecisionCapabilities:
    reuse_evidence: bool
    history: Literal["none", "grouped", "lookup"]
    finding_summary: Literal["none", "raw", "cohorts"] = "none"
    review_sheet: bool = False
    runnable_frontier: bool = False
    finding_endpoint_only: bool = False


# Fixed capabilities, not comparisons to the live default: old journals reconstruct their original bytes.
SELECTED_DECISION_CAPABILITIES: Final[dict[SelectedDecisionContextPolicy, SelectedDecisionCapabilities]] = {
    LEGACY_SELECTED_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(False, "none"),
    GROUPED_HISTORY_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(True, "grouped"),
    ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(True, "lookup"),
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(True, "lookup", finding_summary="raw"),
    REVIEW_SHEET_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(
        True, "lookup", finding_summary="raw", review_sheet=True,
    ),
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(
        True, "lookup", finding_summary="raw", runnable_frontier=True,
    ),
    FINDING_COHORT_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(
        True, "lookup", finding_summary="cohorts", runnable_frontier=True,
    ),
    FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY: SelectedDecisionCapabilities(
        True, "lookup", finding_summary="cohorts", runnable_frontier=True, finding_endpoint_only=True,
    ),
}

MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES = 64 * 1024
MAX_DECISION_FACT_ORIGINAL_FILE_UTF8_BYTES = 32 * 1024
MAX_DECISION_FACT_ORIGINAL_FILES = 8
MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES = 128 * 1024
_LEGACY_MAX_DECISION_TEST_HISTORY_UTF8_BYTES = 1024 * 1024
MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES = 32 * 1024
MAX_DECISION_TEST_HISTORY_LOOKUP_RECORDS = 16
MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES = 8 * 1024
MAX_DECISION_TEST_HISTORY_INITIAL_UTF8_BYTES = 8 * 1024
MAX_DECISION_TEST_HISTORY_INITIAL_KEYS = 4
MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY = 2
MAX_DECISION_STEP_EVIDENCE_REFS_UTF8_BYTES = 2 * 1024
MAX_DECISION_INCONCLUSIVE_TESTS_UTF8_BYTES = 2 * 1024
MAX_DECISION_PACKAGE_UTF8_BYTES = (
    MAX_DECISION_CONTEXT_UTF8_BYTES + MAX_DECISION_RETRIEVAL_UTF8_BYTES
    + MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES + MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES
    + MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES
)
DECISION_CONTEXT_FILENAME = "decision-context.json"
DECISION_ANNEX_FILENAME = "decision-evidence-annex.json"
DECISION_INDEX_FILENAME = "decision-index.json"
DECISION_FACT_ORIGINALS_INDEX_FILENAME = "decision-fact-originals.jsonl"
DECISION_TEST_HISTORY_INDEX_FILENAME = "decision-test-history.json"
_TEST_HISTORY_COLUMNS = ("fact_id", "test_result", "test_question", "test_method", "test_condition_fact_ids", "superseded")
# A node of 32 entries fits even if every key is 64 bytes and neither endpoint shares a prefix.
_TEST_HISTORY_MANIFEST_FANOUT = 32
_MAX_PREMISE_DEPTH = 2
_RECENT_FACTS = 8
_MAX_FACT_EXCERPT_BYTES = 1024
# Oversized originals can use at most this many serialized bytes per partial annex row.
_MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES = 12 * 1024
_MAX_STEP_EXCERPT_BYTES = 512
_MAX_SUB_GOAL_EXCERPT_BYTES = 512
_MAX_SIGNAL_EXCERPT_BYTES = 192
_MAX_INDEX_EXCERPT_BYTES = 128
_MAX_TEST_RESULT_INDEX_UTF8_BYTES = 4 * 1024
_MAX_INLINE_FACT_REFS = 4


class DecisionContextBudgetError(ValueError):
    """A required Decide component cannot fit in the model-facing package."""

    def __init__(self, message: str, measurement: CapacityMeasurement | None = None):
        super().__init__(message)
        self.measurement = measurement


def _selected_budget_error(
    policy: SelectedDecisionContextPolicy, component: CapacityComponent, message: str,
    size: int, limit: int, *, item_count: int | None, is_lower_bound: bool = False,
) -> DecisionContextBudgetError:
    measurement = None
    if policy in LIVE_SELECTED_CAPACITY_POLICIES or policy == REVIEW_SHEET_DECISION_CONTEXT_POLICY:
        measurement = CapacityMeasurement(
            policy=policy, component=component, observed_value=size, unit="utf8_bytes", limit=limit,
            item_count=item_count, is_lower_bound=is_lower_bound,
        )
    return DecisionContextBudgetError(message, measurement)


@dataclass(frozen=True, slots=True)
class DecisionRequiredPrefix:
    utf8_bytes: int
    component_counts: dict[CapacityComponent, int]


@dataclass(frozen=True, slots=True)
class DecisionContextPackage:
    context: bytes
    annex: bytes
    index: bytes
    fact_originals_index: bytes = b""
    fact_originals: tuple[tuple[str, bytes], ...] = ()
    test_history_manifest: bytes = b""
    test_history_lookup_files: tuple[tuple[str, bytes], ...] = ()
    legacy_test_history: tuple[tuple[str, bytes], ...] = ()
    review_sheet: bytes = b""

    def __post_init__(self) -> None:
        if len(self.context) > MAX_DECISION_CONTEXT_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide context exceeds its UTF-8 byte budget")
        if len(self.review_sheet) > MAX_DECISION_REVIEW_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide review sheet exceeds its UTF-8 byte budget")
        if len(self.review_sheet) + len(self.annex) + len(self.index) > MAX_DECISION_RETRIEVAL_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide review, annex and index exceed their UTF-8 byte budget")
        if self.review_sheet and (self.test_history_manifest or self.test_history_lookup_files):
            if not self.test_history_manifest or not self.test_history_lookup_files or (
                json.loads(self.test_history_manifest).get("lookup_files_sha256") !=
                _lookup_files_sha256(self.test_history_lookup_files)
            ):
                raise ValueError("selected-v5 lookup files do not match the manifest")
        if len(self.fact_originals_index) > MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES:
            raise DecisionContextBudgetError("required Decide Fact originals index exceeds its UTF-8 byte budget")
        if (
            len(self.fact_originals) > MAX_DECISION_FACT_ORIGINAL_FILES
            or sum(len(content) for _, content in self.fact_originals) > MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES
            or any(len(content) > MAX_DECISION_FACT_ORIGINAL_FILE_UTF8_BYTES for _, content in self.fact_originals)
        ):
            raise DecisionContextBudgetError("Decide Fact originals exceed their UTF-8 byte budget")
        if len(self.test_history_manifest) > MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES:
            raise DecisionContextBudgetError("Decide test history manifest exceeds its UTF-8 byte budget")
        package_limit = MAX_DECISION_PACKAGE_UTF8_BYTES
        if self.legacy_test_history:
            package_limit += _LEGACY_MAX_DECISION_TEST_HISTORY_UTF8_BYTES - MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES
            if (
                sum(len(content) for _, content in self.legacy_test_history) > _LEGACY_MAX_DECISION_TEST_HISTORY_UTF8_BYTES
                or any(len(content) > MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES for _, content in self.legacy_test_history)
            ):
                raise DecisionContextBudgetError("required Decide test history exceeds its UTF-8 byte budget")
        if sum(len(content) for _, content in self.files()) > package_limit:
            raise DecisionContextBudgetError("Decide package exceeds its total UTF-8 byte budget")

    def files(self) -> tuple[tuple[str, bytes], ...]:
        files = (
            (DECISION_CONTEXT_FILENAME, self.context),
            (DECISION_ANNEX_FILENAME, self.annex),
            (DECISION_INDEX_FILENAME, self.index),
        )
        if self.review_sheet:
            files += ((DECISION_REVIEW_FILENAME, self.review_sheet),)
        if self.fact_originals_index:
            files += ((DECISION_FACT_ORIGINALS_INDEX_FILENAME, self.fact_originals_index),)
        if self.test_history_manifest:
            files += ((DECISION_TEST_HISTORY_INDEX_FILENAME, self.test_history_manifest),)
        return files + self.fact_originals + self.legacy_test_history

    def staged_files(self) -> tuple[tuple[str, bytes], ...]:
        return self.files() + self.test_history_lookup_files


def decision_open_steps(
    project: ProjectDetail, *, policy: SelectedDecisionContextPolicy = SELECTED_DECISION_CONTEXT_POLICY,
) -> tuple[Step, ...]:
    if SELECTED_DECISION_CAPABILITIES[policy].runnable_frontier:
        return snapshot_execute_frontier(project)
    reconciliation_required = set(project.reconciliation_required_step_ids)
    return tuple(sorted(
        (step for step in project.steps if is_open_step(step, reconciliation_required)),
        key=lambda step: step.id,
    ))


class _SelectedDecisionInputs:
    def __init__(self, detail: ProjectDetail, policy: SelectedDecisionContextPolicy):
        self.detail = detail
        self.policy = policy
        self.open_steps = decision_open_steps(detail, policy=policy)
        self.progress_steps = (
            snapshot_execute_frontier(detail, include_in_progress=True)
            if SELECTED_DECISION_CAPABILITIES[policy].runnable_frontier else self.open_steps
        )
        self.steps_by_id = {step.id: step for step in detail.steps}
        self.facts_by_id = {fact.id: fact for fact in detail.facts}
        evidence = detail.evidence
        self.assessments = {row.fact_id: row for row in evidence.fact_assessments} if evidence else {}
        relations = evidence.relations if isinstance(evidence, EvidenceViewV2) else []
        self.superseded_ids = {
            relation.replaced_fact_id for relation in relations if isinstance(relation, SupersedesView)
        }
        self.open_ids = {step.id for step in self.open_steps}
        self.failed_steps = sorted(
            (step for step in detail.steps if step.outcome == "failed"),
            key=lambda step: step.id,
        )
        self.goals = sorted(detail.goals, key=lambda goal: goal.id)
        self.relation_rows, self.relation_fact_ids = _relation_signals(relations)
        self.failure_facts = sorted(
            (fact for fact in detail.facts if fact.kind == "execution_error" and fact.id not in self.superseded_ids),
            key=lambda fact: fact.id,
        )

    def required_components(
        self, *, include_inconclusive: bool,
    ) -> Iterator[tuple[str, Any, CapacityComponent, str, int]]:
        """Yield the existing required components in first-refusal order."""
        origin = self.facts_by_id.get("origin")
        origin_rows = [] if origin is None else [_fact_row(origin, self.steps_by_id, self.assessments, full_text=True)]
        yield "facts", origin_rows, "origin_and_project_metadata", "origin and project metadata", len(origin_rows)
        top_level_goals = [
            goal.model_dump(by_alias=True, mode="json") for goal in self.goals if goal.parent_goal_id is None
        ]
        yield "top_level_goals", top_level_goals, "top_level_goals", "top-level goals", len(top_level_goals)
        yield (
            "progress", _progress(self.goals, self.progress_steps, self.detail.reconciliation_required_step_ids),
            "global_progress_overview", "global progress overview", len(self.goals),
        )
        yield (
            "open_steps", [_step_row(step) for step in self.open_steps],
            "open_steps", "open steps", len(self.open_steps),
        )
        if self.policy == SELECTED_DECISION_CONTEXT_POLICY and self.failed_steps:
            yield "failed_steps", [
                {
                    "id": step.id,
                    "goal_id": step.goal_id,
                    "consecutive_failure_count": step.failure_count,
                    "failure_reason": step.failure_reason,
                    **_excerpt("description", step.description, _MAX_STEP_EXCERPT_BYTES),
                }
                for step in self.failed_steps
            ], "failed_steps", "failed steps", len(self.failed_steps)
        yield "unresolved_failures", [
            {
                "fact_id": fact.id,
                "kind": fact.kind,
                "condition_reason": self.assessments[fact.id].reason_codes[-1]
                if fact.id in self.assessments else "condition_unrecorded",
                **_excerpt("description", fact.description, _MAX_SIGNAL_EXCERPT_BYTES),
            }
            for fact in self.failure_facts
        ], "unresolved_failures", "unresolved failures", len(self.failure_facts)
        evidence = self.detail.evidence
        required_evidence = None if evidence is None else {
            "policy": evidence.policy,
            "relations": self.relation_rows,
            "open_step_reviews": [
                {"step_id": review.step_id, "from_fact_id": review.from_fact_id,
                 "reason_code": review.cause.reason_code, "root_fact_id": review.cause.root_fact_id}
                for review in evidence.step_reviews if review.step_id in self.open_ids
            ],
            "unresolved_conditions": [
                {"fact_id": row.fact_id, "reason_code": row.reason_codes[-1]}
                for row in evidence.fact_assessments
                if row.fact_id not in self.superseded_ids
                and row.reason_codes[-1] in {"bound_generation_stale", "condition_retracted"}
            ],
        }
        evidence_count = 0 if required_evidence is None else sum(
            len(required_evidence[key]) for key in ("relations", "open_step_reviews", "unresolved_conditions")
        )
        yield (
            "evidence", required_evidence,
            "evidence_corrections_and_reviews", "evidence corrections and reviews", evidence_count,
        )
        if include_inconclusive:
            # Ranking excludes origin but otherwise preserves the inventory counted in the shell.
            count = sum(fact.id != "origin" and fact.test_result == "inconclusive"
                        and fact.id not in self.superseded_ids for fact in self.detail.facts)
            if count:
                yield (
                    "inconclusive_tests", {"count": count, "rows": []},
                    "inconclusive_tests", "inconclusive test overview", count,
                )


def _selected_project_metadata(detail: ProjectDetail) -> dict[str, str]:
    return {"id": detail.project.id, "title": detail.project.title, "status": detail.project.status}


def decision_context_budget_inputs_sha256(
    project: ProjectDetail, *, review: FrozenDecisionReview | None = None,
) -> str:
    """Fingerprint material that can affect fit, not the snapshot reference or lease."""
    policy = SELECTED_DECISION_CONTEXT_POLICY if review is None else REVIEW_SHEET_DECISION_CONTEXT_POLICY
    inputs = _SelectedDecisionInputs(project, policy)
    required_components_sha256 = hashlib.sha256(_json_bytes({
        key: rows for key, rows, *_ in inputs.required_components(include_inconclusive=review is None)
    })).hexdigest()
    evidence = project.evidence
    condition_binding_tip = None
    if isinstance(evidence, EvidenceViewV2):
        condition_binding_tip = {
            "heads": [
                [row.condition_ref.model_dump(mode="json"), row.version_event.event_seq]
                for row in evidence.condition_heads
            ],
            "assertions": [
                [row.fact_id, row.bound_ref.model_dump(mode="json"), row.assertion_event.event_seq, row.assertion_event.event_type]
                for row in evidence.fact_assessments if row.bound_ref is not None and row.assertion_event is not None
            ],
        }
    material = [
        policy, _selected_project_metadata(project), condition_binding_tip, required_components_sha256,
    ]
    if review is not None:
        material.append(decision_review_budget_material_sha256(project, review))
    return hashlib.sha256(_json_bytes(material)).hexdigest()


def build_selected_decision_context(
    frozen: FrozenDecisionSnapshot, *, policy: SelectedDecisionContextPolicy = SELECTED_DECISION_CONTEXT_POLICY,
    on_required_prefix: Callable[[DecisionRequiredPrefix], None] | None = None,
) -> DecisionContextPackage:
    result = _build_selected_decision_context(
        frozen, policy=policy, required_only=False, on_required_prefix=on_required_prefix,
    )
    assert isinstance(result, DecisionContextPackage)
    return result


def measure_selected_decision_required_prefix(
    frozen: FrozenDecisionSnapshot, *, policy: SelectedDecisionContextPolicy = SELECTED_DECISION_CONTEXT_POLICY,
) -> DecisionRequiredPrefix:
    """Run the required checks without ranking or fitting optional rows."""
    result = _build_selected_decision_context(frozen, policy=policy, required_only=True)
    assert isinstance(result, DecisionRequiredPrefix)
    return result


def _build_selected_decision_context(
    frozen: FrozenDecisionSnapshot, *, policy: SelectedDecisionContextPolicy, required_only: bool,
    on_required_prefix: Callable[[DecisionRequiredPrefix], None] | None = None,
) -> DecisionContextPackage | DecisionRequiredPrefix:
    capabilities = SELECTED_DECISION_CAPABILITIES[policy]
    reuse_enabled = capabilities.reuse_evidence
    history_lookup_enabled = capabilities.history == "lookup"
    review = frozen.review
    if capabilities.review_sheet != (review is not None):
        raise ValueError("selected-v5 requires its frozen review projection and cannot downgrade it")
    snapshot = frozen.detail
    inputs = _SelectedDecisionInputs(snapshot, policy)
    context: dict[str, Any] = {
        "policy": policy,
        "advisory": (
            "Bounded advisory context: omission is not absence. Open Step IDs list runnable work only. "
            "Progress counts work in progress and reconciliation separately. Operator hints are in the prompt."
            if capabilities.runnable_frontier else
            "Bounded advisory context: omission is not absence. Progress and open Step IDs "
            "cover the frozen snapshot; evidence detail is selective. Operator hints are in the prompt."
        ),
        "snapshot": frozen.reference.model_dump(mode="json"),
        "project": _selected_project_metadata(snapshot),
        "retrieval": {"index": DECISION_INDEX_FILENAME, "annex": DECISION_ANNEX_FILENAME},
    }

    component_counts: dict[CapacityComponent, int] = {}
    context_size = 0
    for key, value, component, label, count in inputs.required_components(
        include_inconclusive=reuse_enabled and review is None,
    ):
        context[key] = value
        context_size = len(_json_bytes(context))
        if context_size > MAX_DECISION_CONTEXT_UTF8_BYTES:
            raise _selected_budget_error(
                policy, component, f"required Decide {label} exceeds {MAX_DECISION_CONTEXT_UTF8_BYTES} UTF-8 bytes",
                context_size, MAX_DECISION_CONTEXT_UTF8_BYTES, item_count=count,
            )
        component_counts[component] = count
    if required_only:
        return DecisionRequiredPrefix(context_size, component_counts)
    if on_required_prefix is not None and (
        policy in LIVE_SELECTED_CAPACITY_POLICIES or policy == REVIEW_SHEET_DECISION_CONTEXT_POLICY
    ):
        on_required_prefix(DecisionRequiredPrefix(context_size, component_counts))

    review_sheet = b""
    if review is not None:
        review_sheet, item_count = fit_decision_review_sheet(snapshot, review)
        if len(review_sheet) > MAX_DECISION_REVIEW_UTF8_BYTES:
            raise _selected_budget_error(
                policy, "decision_review", "required decision-review.json exceeds its UTF-8 byte budget",
                len(review_sheet), MAX_DECISION_REVIEW_UTF8_BYTES, item_count=item_count,
            )
    retrieval_limit = MAX_DECISION_RETRIEVAL_UTF8_BYTES - len(review_sheet)

    steps_by_id, facts_by_id, assessments = inputs.steps_by_id, inputs.facts_by_id, inputs.assessments
    open_ids, goals, superseded_ids = inputs.open_ids, inputs.goals, inputs.superseded_ids
    evidence, relation_rows = snapshot.evidence, inputs.relation_rows
    origin, selected_facts = facts_by_id.get("origin"), context["facts"]
    depth_by_fact = _premise_depths(goals, inputs.open_steps, facts_by_id)
    urgent_ids = {fact.id for fact in inputs.failure_facts} | inputs.relation_fact_ids
    urgent_ids.update(
        row.fact_id for row in assessments.values()
        if row.reason_codes[-1] in {"bound_generation_stale", "condition_retracted"}
    )
    relevant_ids = urgent_ids | depth_by_fact.keys()
    if review is not None:
        relevant_ids.update(review.completion_witness_fact_ids)
        relevant_ids.update(attempt.fact_id for attempt in review.recent)
        relevant_ids.update(fact_id for candidate in review.cards for fact_id in candidate.card.sources)
    ranked = _rank_facts(snapshot.facts, urgent_ids, depth_by_fact)
    if reuse_enabled and review is None:
        if (gaps := context.get("inconclusive_tests")) is not None:
            inconclusive = (fact for fact in ranked if fact.test_result == "inconclusive" and fact.id not in superseded_ids)
            gaps["rows"] = _bounded_rows(({
                "fact_id": fact.id, "test_key": fact.test_key,
                **_excerpt("summary", fact.description, _MAX_SIGNAL_EXCERPT_BYTES),
            } for fact in inconclusive), 2 + min(
                MAX_DECISION_CONTEXT_UTF8_BYTES - context_size,
                MAX_DECISION_INCONCLUSIVE_TESTS_UTF8_BYTES - len(_json_bytes(gaps)),
            ))
            context_size = len(_json_bytes(context))
        evidence_refs = _step_evidence_refs(
            steps_by_id, ranked, urgent_ids | depth_by_fact.keys(),
            active_goal_ids={goal.id for goal in goals if goal.status == "active"},
        )
        context["step_evidence"] = []
        refs = _bounded_rows(evidence_refs, min(
            MAX_DECISION_STEP_EVIDENCE_REFS_UTF8_BYTES,
            2 + MAX_DECISION_CONTEXT_UTF8_BYTES - len(_json_bytes(context)),
        ))
        if refs:
            context["step_evidence"] = refs
            context_size = len(_json_bytes(context))
        else:
            del context["step_evidence"]

    history_initial: dict[str, Any] = {}
    history_manifest = b""
    history_lookup_files: tuple[tuple[str, bytes], ...] = ()
    if history_lookup_enabled:
        context["test_history_initial"] = {}
        history_initial, history_manifest, history_lookup_files = _test_history_lookup(
            chain(ranked, () if origin is None else (origin,)), superseded_ids,
            relevant_ids=relevant_ids,
            focus_conditions={frozenset(row.from_) for row in chain(
                (goal for goal in goals if goal.status == "active"), inputs.open_steps,
            )},
            initial_budget=min(
                MAX_DECISION_TEST_HISTORY_INITIAL_UTF8_BYTES if review is None else MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES,
                2 + MAX_DECISION_CONTEXT_UTF8_BYTES - len(_json_bytes(context)),
            ),
        )
        if history_initial:
            context["test_history_initial"] = history_initial
            context_size = len(_json_bytes(context))
        else:
            del context["test_history_initial"]
    excluded_kinds = Counter(fact.kind for fact in ranked)
    truncated_selected_facts: list[Fact] = []
    unselected_facts: list[Fact] = []
    for fact in ranked:
        if review is not None and fact.id not in relevant_ids:
            unselected_facts.append(fact)
            continue
        row = _fact_row(fact, steps_by_id, assessments, full_text=False, include_producer_question=review is None)
        cost = _list_item_size(selected_facts, row)
        if context_size + cost > MAX_DECISION_CONTEXT_UTF8_BYTES:
            unselected_facts.append(fact)
            continue
        selected_facts.append(row)
        context_size += cost
        excluded_kinds[fact.kind] -= 1
        if row.get("description_truncated"):
            truncated_selected_facts.append(fact)

    annex_facts: list[dict[str, Any]] = []
    annex_index: list[dict[str, Any]] = []
    artifact_index: list[dict[str, Any]] = []
    annex = {"facts": annex_facts}
    index = {
        "annex": DECISION_ANNEX_FILENAME,
        "annex_facts": annex_index,
        "artifacts": artifact_index,
        "excluded": {
            "facts_by_kind": dict(excluded_kinds),
            ("non_frontier_step_records" if capabilities.runnable_frontier else
             "historical_or_quarantined_step_records"): len(snapshot.steps) - len(open_ids),
            "findings": len(snapshot.findings),
            "condition_head_records": len(evidence.condition_heads) if evidence else 0,
            "condition_transitions": len(evidence.condition_history) if isinstance(evidence, EvidenceViewV2) else 0,
        },
        "advisory": (
            "Only Facts listed in annex_facts are available in the annex. Rereads of truncated selections "
            "are marked reread_of_selected. Annex descriptions marked description_truncated are prefixes. "
            "Unstaged text and records are unavailable; omission is not absence."
        ),
    }
    test_result_facts: Iterable[Fact] = ranked
    if history_lookup_enabled:
        # Keep the summary index compatible without exposing any additional history rows.
        test_result_facts = (facts_by_id[row[0]] for group in history_initial.values() for row in group["records"])
    test_results = _test_result_index(test_result_facts, superseded_ids)
    if test_results:
        index["test_results"] = test_results
    if capabilities.finding_summary == "cohorts":
        finding_summary = _finding_cohort_summary_index(
            snapshot, goal_premise_fact_ids=depth_by_fact, endpoint_only=capabilities.finding_endpoint_only,
        )
    elif capabilities.finding_summary == "raw":
        finding_summary = _raw_finding_summary_index(snapshot.findings)
    else:
        finding_summary = []
    if finding_summary:
        index["finding_summary"] = finding_summary
    legacy_test_history = (
        _legacy_grouped_test_history(snapshot.facts, superseded_ids)
        if capabilities.history == "grouped" else ()
    )
    if history_manifest or legacy_test_history:
        index["test_history"] = DECISION_TEST_HISTORY_INDEX_FILENAME
    oversized: list[tuple[Fact, int]] = []
    if reuse_enabled:
        # Reserve the pointer before fitting the annex; remove it if there are no originals to index.
        index["fact_originals"] = DECISION_FACT_ORIGINALS_INDEX_FILENAME
    # Excluded counts only shrink as rows are admitted, so this reserves their largest encoding.
    retrieval_base_size = len(_json_bytes(annex)) + len(_json_bytes(index))
    if review is not None:
        for optional in ("finding_summary", "test_results"):
            if retrieval_base_size <= retrieval_limit:
                break
            index.pop(optional, None)
            retrieval_base_size = len(_json_bytes(annex)) + len(_json_bytes(index))
    if retrieval_base_size > retrieval_limit:
        raise _selected_budget_error(
            policy, "context_index", "required Decide index exceeds its UTF-8 byte budget",
            retrieval_base_size + len(review_sheet), MAX_DECISION_RETRIEVAL_UTF8_BYTES, item_count=None,
        )
    retrieval_size = retrieval_base_size
    annex_candidates = chain(
        ((fact, True) for fact in truncated_selected_facts),
        ((fact, False) for fact in unselected_facts),
    )
    for fact, reread_of_selected in annex_candidates:
        summary = {
            "fact_id": fact.id,
            "kind": fact.kind,
            **_excerpt("summary", fact.description, _MAX_INDEX_EXCERPT_BYTES),
        }
        if reread_of_selected:
            summary["reread_of_selected"] = True
        summary_size = len(_json_bytes(summary))
        entry_overhead = summary_size + 2 * bool(annex_facts)  # One comma in each list.
        remaining_budget = retrieval_limit - retrieval_size - entry_overhead
        if remaining_budget <= 0 and not reuse_enabled:
            continue
        standalone_budget = retrieval_limit - retrieval_base_size - summary_size
        row = _fact_row(fact, steps_by_id, assessments, full_text=True, include_producer_question=review is None)
        if reread_of_selected:
            row["reread_of_selected"] = True
        row_size = _fit_annex_fact_row(
            row, standalone_budget=standalone_budget, remaining_budget=remaining_budget,
        ) if remaining_budget > 0 else None
        if reuse_enabled and (
            row.get("description_truncated")
            or row_size is None and (
                len(fact.description.encode("utf-8")) > _MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES
                or len(_json_bytes(row)) > standalone_budget
            )
        ):
            selected_bytes = len(_excerpt("description", fact.description, _MAX_FACT_EXCERPT_BYTES)[
                "description"
            ].encode("utf-8")) if reread_of_selected else 0
            annex_bytes = len(row["description"].encode("utf-8")) if row_size is not None else 0
            oversized.append((fact, max(selected_bytes, annex_bytes)))
        if row_size is None:
            continue
        annex_facts.append(row)
        annex_index.append(summary)
        retrieval_size += row_size + entry_overhead
        if not reread_of_selected:
            excluded_kinds[fact.kind] -= 1
    artifact_ids = dict.fromkeys(
        artifact_id for row in [*selected_facts, *annex_facts] for artifact_id in row["artifact_ids"]
    )
    for row in relation_rows:
        support = row["evidence_ref"]
        if support["kind"] == "artifact":
            artifact_ids.setdefault(support["artifact_id"])
    for artifact_id in artifact_ids:
        entry = {"artifact_id": artifact_id}
        cost = _list_item_size(artifact_index, entry)
        if retrieval_size + cost <= retrieval_limit:
            artifact_index.append(entry)
            retrieval_size += cost

    index["excluded"]["facts_by_kind"] = dict(excluded_kinds)
    originals_index, originals = _fact_originals(oversized, policy=policy)
    if reuse_enabled and not originals_index:
        del index["fact_originals"]
    return DecisionContextPackage(
        context=_json_bytes(context), annex=_json_bytes(annex), index=_json_bytes(index),
        fact_originals_index=originals_index, fact_originals=originals, test_history_manifest=history_manifest,
        test_history_lookup_files=history_lookup_files, legacy_test_history=legacy_test_history, review_sheet=review_sheet,
    )


def _excerpt(field: str, value: str, limit: int) -> dict[str, Any]:
    encoded = value.encode("utf-8")
    if len(encoded) <= limit:
        return {field: value}
    return {field: encoded[:limit].decode("utf-8", errors="ignore"), f"{field}_truncated": True}


def _step_row(step: Step) -> dict[str, Any]:
    return {
        "id": step.id,
        "goal_id": step.goal_id,
        "priority": step.priority,
        "worker": step.worker,
        "from": step.from_,
        **_excerpt("description", step.description, _MAX_STEP_EXCERPT_BYTES),
    }


def _step_evidence_refs(
    steps: dict[str, Step], ranked: list[Fact], relevant_fact_ids: set[str], *, active_goal_ids: set[str],
) -> Iterator[dict[str, Any]]:
    # A release can clear the worker/heartbeat on an interrupted Step without adding a Fact.
    # After direct premise producers, offer recent Step paths even without a known result.
    recent_steps = sorted(steps.values(), key=lambda step: (
        step.goal_id in active_goal_ids, step.concluded_at or step.last_heartbeat_at or step.created_at, step.id,
    ), reverse=True)
    for step_id in dict.fromkeys(chain(
        (fact.producer_step_id for fact in ranked if fact.id in relevant_fact_ids),
        (step.id for step in recent_steps),
    )):
        if step_id is None or (step := steps.get(step_id)) is None or (path := step_evidence_path(step_id)) is None:
            continue
        yield {
            "step_id": step_id, "path": path,
            **_excerpt("summary", " ".join(step.description.split()), _MAX_INDEX_EXCERPT_BYTES),
        }


def _counts(open_steps: Sequence[Step]) -> dict[str, int]:
    working = sum(step.worker is not None for step in open_steps)
    return {"open": len(open_steps), "working": working, "pending": len(open_steps) - working}


def _progress(goals: list[Goal], open_steps: tuple[Step, ...], quarantined_ids: list[str]) -> dict[str, Any]:
    by_goal: dict[str | None, list[Step]] = defaultdict(list)
    for step in open_steps:
        by_goal[step.goal_id].append(step)
    goal_rows = []
    for goal in goals:
        row = {"goal_id": goal.id, "status": goal.status, **_counts(by_goal.pop(goal.id, []))}
        if goal.parent_goal_id is not None:
            row.update(parent_goal_id=goal.parent_goal_id, priority=goal.priority)
            if goal.status == "active":
                row.update(_excerpt("description", goal.description, _MAX_SUB_GOAL_EXCERPT_BYTES))
        goal_rows.append(row)
    return {
        **_counts(open_steps),
        "reconciliation_required": len(quarantined_ids),
        "goals": goal_rows,
        "unassigned_or_missing_goal": _counts([step for group in by_goal.values() for step in group]),
    }


def _relation_signals(relations: list[EvidenceRelationView]) -> tuple[list[dict[str, Any]], set[str]]:
    rows: list[dict[str, Any]] = []
    fact_ids: set[str] = set()
    for relation in relations:
        support = relation.evidence_ref.model_dump(mode="json")
        row = {
            "command": relation.command,
            "event_seq": relation.audit.event_seq,
            "authority": relation.audit.authority,
            "evidence_ref": support,
            **_excerpt("reason", relation.reason, _MAX_SIGNAL_EXCERPT_BYTES),
        }
        if isinstance(relation, SupersedesView):
            row.update(
                replaced_fact_id=relation.replaced_fact_id,
                replacement_fact_id=relation.replacement_fact_id,
            )
            fact_ids.update((relation.replaced_fact_id, relation.replacement_fact_id))
        else:
            row["fact_ids"] = relation.fact_ids
            if isinstance(relation, ConfirmConflictView):
                row["candidate_event_seq"] = relation.candidate_event_seq
            fact_ids.update(relation.fact_ids)
        if support["kind"] == "fact":
            fact_ids.add(support["fact_id"])
        rows.append(row)
    return rows, fact_ids


def _premise_depths(goals: list[Goal], open_steps: tuple[Step, ...], facts: dict[str, Fact]) -> dict[str, int]:
    seeds = {
        fact_id for goal in goals if goal.status == "active" or goal.parent_goal_id is None
        for fact_id in goal.from_
    }
    seeds.update(fact_id for step in open_steps for fact_id in step.from_)
    queue = deque((fact_id, 0) for fact_id in sorted(seeds))
    depths: dict[str, int] = {}
    while queue:
        fact_id, depth = queue.popleft()
        fact = facts.get(fact_id)
        if fact is None or fact_id in depths:
            continue
        depths[fact_id] = depth
        if depth < _MAX_PREMISE_DEPTH:
            queue.extend((source, depth + 1) for source in fact.source_fact_ids)
    return depths


def _rank_facts(facts: list[Fact], urgent_ids: set[str], depths: dict[str, int]) -> list[Fact]:
    # Server timestamps are UTC; tie-break by ID and put undated Facts last.
    newest = sorted(
        (fact for fact in facts if fact.id != "origin"),
        key=lambda fact: (fact.created_at or "", fact.id), reverse=True,
    )
    recent = {fact.id for fact in newest[:_RECENT_FACTS]}

    def rank(fact: Fact) -> tuple[int, int]:
        depth = depths.get(fact.id)
        if fact.id in urgent_ids:
            return 0, 0
        if depth == 0:
            return 1, 0
        if fact.id in recent:
            return 2, 0
        if depth is not None:
            return 3, depth
        return 4, 0

    return sorted(newest, key=rank)


MAX_FINDING_SUMMARY_ENTRIES = 32
MAX_FINDING_SUMMARY_UTF8_BYTES = 4096
_RECENT_FINDING_COHORTS = 8


def _finding_summary_row(finding: Finding, *, endpoint_only: bool) -> dict[str, Any]:
    data = finding.data if isinstance(finding.data, dict) else {}
    endpoint = data.get("endpoint") or ""
    if not endpoint_only:  # Historical raw and v7 summaries preferred url; cohort membership never uses it.
        endpoint = data.get("url") or endpoint
    vuln_class = data.get("vulnerability_class") or finding.kind or ""
    return {
        "finding_id": finding.id,
        "title": finding.title[:128],
        "severity": finding.severity,
        "endpoint": str(endpoint)[:128],
        "vulnerability_class": str(vuln_class)[:64],
        "fact_id": finding.fact_id,
    }


def _raw_finding_summary_index(findings: list[Finding]) -> list[dict[str, Any]]:
    """Keep the original ID order and byte accounting for historical pins."""
    summary: list[dict[str, Any]] = []
    total = 0
    for finding in sorted(findings, key=lambda f: f.id):
        entry = _finding_summary_row(finding, endpoint_only=False)
        entry_size = len(json.dumps(entry, separators=(",", ":")).encode("utf-8"))
        if total + entry_size > MAX_FINDING_SUMMARY_UTF8_BYTES:
            break
        if len(summary) >= MAX_FINDING_SUMMARY_ENTRIES:
            break
        summary.append(entry)
        total += entry_size
    return summary


def _finding_cohort_summary_index(
    detail: ProjectDetail, *, goal_premise_fact_ids: Iterable[str], endpoint_only: bool,
) -> list[dict[str, Any]]:
    if not detail.findings:
        return []
    active_goal_ids = {goal.id for goal in detail.goals if goal.status == "active"}
    active_goal_step_ids = {step.id for step in detail.steps if step.goal_id in active_goal_ids}
    goal_fact_ids = set(goal_premise_fact_ids)
    goal_fact_ids.update(fact.id for fact in detail.facts if fact.producer_step_id in active_goal_step_ids)

    cohorts: OrderedDict[str, list[Finding]] = OrderedDict()
    # Stable time order matches Campaign: equal timestamps use the insertion order frozen in the list.
    for finding in sorted(detail.findings, key=lambda finding: finding.created_at):
        data = finding.data if is_reportable_finding(finding.kind, finding.severity, finding.fact_id) else {}
        cohort_id = finding_cohort_id(detail.project.id, finding.id, data)
        cohorts.setdefault(cohort_id, []).append(finding)
        cohorts.move_to_end(cohort_id)  # Cohorts are ordered by their latest occurrence, not their representative.

    by_id = sorted(cohorts, key=lambda cohort_id: cohorts[cohort_id][0].id)
    goal_related = (
        cohort_id for cohort_id in by_id
        if any(finding.fact_id in goal_fact_ids for finding in cohorts[cohort_id])
    )
    recent = islice(reversed(cohorts), _RECENT_FINDING_COHORTS)
    summary: list[dict[str, Any]] = []
    remaining = MAX_FINDING_SUMMARY_UTF8_BYTES - 2  # Array brackets.
    for cohort_id in dict.fromkeys(chain(goal_related, recent, by_id)):
        if len(summary) == MAX_FINDING_SUMMARY_ENTRIES or remaining <= 0:
            break
        members = cohorts[cohort_id]
        latest = members[-1]
        entry = _finding_summary_row(members[0], endpoint_only=endpoint_only) | {
            "occurrence_count": len(members),
            "latest_finding_id": latest.id,
            "latest_fact_id": latest.fact_id,
        }
        cost = _list_item_size(summary, entry)
        if cost <= remaining:
            summary.append(entry)
            remaining -= cost
    return summary


def _test_result_index(ranked: Iterable[Fact], superseded_ids: set[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    remaining = _MAX_TEST_RESULT_INDEX_UTF8_BYTES - 2  # Array brackets.
    for fact in ranked:
        if fact.test_key is None or fact.test_question is None or fact.id in superseded_ids:
            continue
        row = {
            "fact_id": fact.id,
            "test_key": fact.test_key,
            "test_result": fact.test_result,
            "test_condition_fact_ids": fact.test_condition_fact_ids,
            **_excerpt("test_question", fact.test_question, _MAX_INDEX_EXCERPT_BYTES),
        }
        cost = _list_item_size(rows, row)
        if cost <= remaining:
            rows.append(row)
            remaining -= cost
    return rows


def _test_history_row(fact: Fact, superseded_ids: set[str]) -> list[Any]:
    return [fact.id, fact.test_result, fact.test_question, fact.test_method,
            fact.test_condition_fact_ids, fact.id in superseded_ids]


def _test_history_page_name(page: int) -> str:
    return f"decision-test-history-{page:04d}.json"


def _test_history_cursor(page: int, record_offset: int = 0) -> dict[str, Any]:
    return {"file": _test_history_page_name(page), "record_offset": record_offset}


def _test_history_group(records: list[list[Any]], next_cursor: dict[str, Any] | None) -> dict[str, Any]:
    return {"records": records, "more_available": next_cursor is not None, "next_cursor": next_cursor}


def _test_history_lookup(
    ranked: Iterable[Fact], superseded_ids: set[str], *, relevant_ids: set[str],
    focus_conditions: set[frozenset[str]], initial_budget: int,
) -> tuple[dict[str, Any], bytes, tuple[tuple[str, bytes], ...]]:
    records = [fact for fact in ranked if fact.test_key is not None or fact.test_result is not None]
    if not records:
        return {}, b"", ()

    conditions_by_key: dict[str, set[frozenset[str]]] = defaultdict(set)
    for fact in records:
        if fact.test_key is not None and fact.test_condition_fact_ids is not None and fact.id in relevant_ids:
            conditions_by_key[fact.test_key].add(frozenset(fact.test_condition_fact_ids))

    def priority(fact: Fact) -> tuple[bool, bool, bool]:
        matches = fact.id in relevant_ids
        if fact.test_condition_fact_ids is not None:
            conditions = frozenset(fact.test_condition_fact_ids)
            matches = matches or conditions in focus_conditions or conditions in conditions_by_key.get(fact.test_key or "", ())
        return fact.test_key is None, not matches, fact.id in superseded_ids

    # Within the relevant conditions, keep the existing Fact ranking as the tie-breaker.
    grouped: dict[str, list[list[Any]]] = defaultdict(list)
    for fact in sorted(records, key=priority):
        grouped[fact.test_key or ""].append(_test_history_row(fact, superseded_ids))
    initial_keys = tuple(islice(grouped, MAX_DECISION_TEST_HISTORY_INITIAL_KEYS))
    initial_positions: dict[str, list[dict[str, Any]]] = {}
    directory: dict[str, Any] = {}
    pages: list[tuple[str, bytes]] = []
    groups: dict[str, Any] = {}
    page_records = 0

    def flush_page() -> None:
        nonlocal page_records
        content = _json_bytes({"groups": groups})
        # Stored Fact IDs are generated by the server; a single row with validated test metadata fits.
        assert len(content) <= MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES
        pages.append((_test_history_page_name(len(pages) + 1), content))
        groups.clear()
        page_records = 0

    for key, rows in sorted(grouped.items()):
        positions = []
        for offset, row in enumerate(rows):
            previous = groups[key]["records"] if key in groups else []
            more = offset + 1 < len(rows)
            group = _test_history_group([*previous, row], _test_history_cursor(len(pages) + 2) if more else None)
            if page_records and (
                page_records == MAX_DECISION_TEST_HISTORY_LOOKUP_RECORDS
                or len(_json_bytes({"groups": groups | {key: group}})) > MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES
            ):
                flush_page()
                previous = []
                group = _test_history_group([row], _test_history_cursor(len(pages) + 2) if more else None)
            page_number = len(pages) + 1
            if offset == 0:
                first_page = page_number
            if offset <= MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY:
                positions.append(_test_history_cursor(page_number, len(previous)))
            groups[key] = group
            page_records += 1
        directory[key] = {"page_count": page_number - first_page + 1, "first_cursor": positions[0]}
        if key in initial_keys:
            initial_positions[key] = positions
    flush_page()

    initial: dict[str, Any] = {}
    for key in initial_keys:
        rows = grouped[key]
        for count in range(min(len(rows), MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY), -1, -1):
            cursor = initial_positions[key][count] if count < len(rows) else None
            group = {**_test_history_group(rows[:count], cursor), "page_count": directory[key]["page_count"]}
            if len(_json_bytes(initial | {key: group})) <= initial_budget:
                initial[key] = group
                break
    manifest, lookup_files = _test_history_manifest(directory, pages)
    return initial, manifest, lookup_files


def _test_history_manifest(
    directory: dict[str, Any], pages: list[tuple[str, bytes]],
) -> tuple[bytes, tuple[tuple[str, bytes], ...]]:
    # Partition the directory so even a snapshot with many distinct keys has a bounded root.
    nodes = [(chunk[0][0], chunk[-1][0], {"keys": dict(chunk)})
             for chunk in batched(directory.items(), _TEST_HISTORY_MANIFEST_FANOUT)]
    index_files = []
    while len(nodes) > 1:
        ranges = []
        for first, last, node in nodes:
            name = f"decision-test-history-index-{len(index_files) + 1:04d}.json"
            index_files.append((name, _json_bytes(node)))
            ranges.append({"first_key": first, "last_key": last, "file": name})
        nodes = [(chunk[0]["first_key"], chunk[-1]["last_key"], {"ranges": chunk})
                 for chunk in batched(ranges, _TEST_HISTORY_MANIFEST_FANOUT)]

    lookup_files = (*index_files, *pages)
    return _json_bytes({
        **nodes[0][2], "columns": _TEST_HISTORY_COLUMNS, "page_count": len(pages),
        "lookup_files_sha256": _lookup_files_sha256(lookup_files),
    }), lookup_files


def _lookup_files_sha256(lookup_files: tuple[tuple[str, bytes], ...]) -> str:
    digest = hashlib.sha256()
    for name, content in lookup_files:
        digest.update(name.encode("ascii") + b"\0" + hashlib.sha256(content).digest())
    return digest.hexdigest()


def _legacy_grouped_test_history(facts: list[Fact], superseded_ids: set[str]) -> tuple[tuple[str, bytes], ...]:
    records = sorted(
        (fact for fact in facts if fact.test_key is not None or fact.test_result is not None),
        key=lambda fact: (fact.test_key or "", fact.id),
    )
    if not records:
        return ()
    pages: list[tuple[str, bytes]] = []
    ranges: list[dict[str, str]] = []
    groups: dict[str, list[list[Any]]] = {}
    page_size = 2  # Object braces.
    staged_size = 0

    def flush_page() -> None:
        nonlocal page_size, staged_size
        name = _test_history_page_name(len(pages) + 1)
        content = _json_bytes(groups)
        pages.append((name, content))
        ranges.append({"file": name, "first_key": next(iter(groups)), "last_key": next(reversed(groups))})
        staged_size += len(content)
        groups.clear()
        page_size = 2

    for fact in records:
        key = fact.test_key or ""
        row = _test_history_row(fact, superseded_ids)
        row_size = len(_json_bytes(row))
        new_group_overhead = len(_json_bytes(key)) + 3  # Colon and array brackets.
        cost = row_size + (1 if key in groups else new_group_overhead + bool(groups))
        if groups and page_size + cost > MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES:
            flush_page()
            cost = row_size + new_group_overhead
        if page_size + cost > MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES:
            raise DecisionContextBudgetError("required Decide test history row exceeds its UTF-8 byte budget")
        if staged_size + page_size + cost > _LEGACY_MAX_DECISION_TEST_HISTORY_UTF8_BYTES:
            raise DecisionContextBudgetError("required Decide test history exceeds its UTF-8 byte budget")
        groups.setdefault(key, []).append(row)
        page_size += cost
    flush_page()
    manifest = {
        "columns": _TEST_HISTORY_COLUMNS,
        "record_count": len(records),
        "pages": ranges,
        "advisory": (
            "Read every page whose inclusive key range covers the requested key. A key may span pages. "
            "The empty key holds results recorded without an identity; null means not recorded. "
            "History is not current evidence authority."
        ),
    }
    return ((DECISION_TEST_HISTORY_INDEX_FILENAME, _json_bytes(manifest)), *pages)


def _fact_originals(
    oversized: list[tuple[Fact, int]], *, policy: SelectedDecisionContextPolicy,
) -> tuple[bytes, tuple[tuple[str, bytes], ...]]:
    # Store exact UTF-8 text, not a second JSON-escaped copy. The index can be read by line.
    index = bytearray()
    entry_count = 0
    originals: list[tuple[str, bytes]] = []
    remaining = MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES
    for fact, visible_bytes in oversized:
        original = fact.description.encode("utf-8")
        omitted_bytes = len(original) - visible_bytes
        if omitted_bytes == 0:
            continue
        name = None
        if (
            len(originals) < MAX_DECISION_FACT_ORIGINAL_FILES
            and len(original) <= min(remaining, MAX_DECISION_FACT_ORIGINAL_FILE_UTF8_BYTES)
        ):
            name = f"decision-fact-original-{len(originals) + 1:04d}.txt"
            originals.append((name, original))
            remaining -= len(original)
        entry = _json_bytes({
            "fact_id": fact.id,
            "original_file": name,
            "description_original_utf8_bytes": len(original),
            "description_omitted_utf8_bytes": omitted_bytes,
        })
        entry_count += 1
        size = len(index) + len(entry) + 1
        if size > MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES:
            raise _selected_budget_error(
                policy, "fact_originals_index", "required Decide Fact originals index exceeds its UTF-8 byte budget",
                size, MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES, item_count=entry_count, is_lower_bound=True,
            )
        index.extend(entry + b"\n")
    return bytes(index), tuple(originals)


def _fact_row(
    fact: Fact, steps: dict[str, Step], assessments: dict[str, EvidenceAssessment], *, full_text: bool,
    include_producer_question: bool = True,
) -> dict[str, Any]:
    row = fact.model_dump(mode="json")
    if not full_text:
        row.update(_excerpt("description", fact.description, _MAX_FACT_EXCERPT_BYTES))
        _limit_inline_fact_refs(row)
    assessment = assessments.get(fact.id)
    if assessment is not None:
        assessment_row: dict[str, Any] = {"status": assessment.status, "reason_codes": assessment.reason_codes}
        if assessment.bound_ref is not None:
            assessment_row["bound_ref"] = assessment.bound_ref.model_dump(mode="json")
        if assessment.current_ref is not None:
            assessment_row["current_ref"] = assessment.current_ref.model_dump(mode="json")
        if assessment.review is not None:
            assessment_row["review"] = {
                "reason_code": assessment.review.reason_code,
                "root_fact_id": assessment.review.root_fact_id,
            }
        row["assessment"] = assessment_row
    if include_producer_question and fact.producer_step_id is not None and (step := steps.get(fact.producer_step_id)) is not None:
        row["producer_question"] = _excerpt("description", step.description, _MAX_STEP_EXCERPT_BYTES)
    return row


def _limit_inline_fact_refs(row: dict[str, Any]) -> None:
    for field in ("source_fact_ids", "artifact_ids"):
        if len(row[field]) > _MAX_INLINE_FACT_REFS:
            row[f"{field}_omitted"] = len(row[field]) - _MAX_INLINE_FACT_REFS
            row[field] = row[field][:_MAX_INLINE_FACT_REFS]


def _fit_annex_fact_row(
    row: dict[str, Any], *, standalone_budget: int, remaining_budget: int,
) -> int | None:
    description = row["description"]
    original_bytes = len(description.encode("utf-8"))
    if original_bytes <= standalone_budget:
        size = len(_json_bytes(row))
        if size <= standalone_budget:
            return size if size <= remaining_budget else None

    limit = min(remaining_budget, _MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES)
    partial: dict[str, Any] = {"description_truncated": True, "description_original_utf8_bytes": original_bytes}

    def size_at(length: int) -> int:
        prefix = description[:length]
        partial["description"] = prefix
        partial["description_omitted_utf8_bytes"] = original_bytes - len(prefix.encode("utf-8"))
        return len(_json_bytes(row | partial))

    if size_at(0) > limit:
        # Keep room for the description when provenance alone exhausts the row budget.
        _limit_inline_fact_refs(row)
        if original_bytes <= remaining_budget and (size := len(_json_bytes(row))) <= remaining_budget:
            return size
        if size_at(0) > limit:
            return None

    # Search character prefixes, but budget the actual serialized bytes (including JSON escapes).
    low, high = 0, min(len(description), limit)
    while low < high:
        mid = (low + high + 1) // 2
        if size_at(mid) <= limit:
            low = mid
        else:
            high = mid - 1
    size = size_at(low)
    row.update(partial)
    return size


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("utf-8")


def _list_item_size(items: list[dict[str, Any]], value: dict[str, Any]) -> int:
    return len(_json_bytes(value)) + bool(items)  # A comma precedes each non-first row.


def _bounded_rows(candidates: Iterable[dict[str, Any]], byte_budget: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    remaining = byte_budget - 2
    for row in candidates:
        if remaining <= 0:
            break
        cost = _list_item_size(rows, row)
        if cost <= remaining:
            rows.append(row)
            remaining -= cost
    return rows
