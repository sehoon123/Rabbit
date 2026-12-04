from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from dataclasses import dataclass, replace
from datetime import datetime
from functools import cached_property
from typing import Any, Literal

from fastapi import HTTPException
from pydantic import TypeAdapter, ValidationError
import rfc8785

from cairn.context_capacity import CapacityComponent, CapacityMeasurement, CapacityUnit, EVIDENCE_CAPACITY_POLICY
from cairn.server.commands import (
    IdempotencyConflict,
    canonical_request_hash,
    load_receipt,
    record_receipt,
    strict_json_loads,
)
from cairn.server.db import V5_MARKED_PARENT_EVENTS_PREDICATE, get_conn
from cairn.server.diagnostic_media import EXECUTION_TRACE_MEDIA_TYPE
from cairn.server.heartbeat_authority import (
    MAX_DECISION_HEARTBEAT_TIP_BYTES, decode_execution_heartbeat_storage,
)
from cairn.server.event_storage import (
    has_event_storage_alias,
    model_child_event_seqs_for_execution,
)
from cairn.server.models import (
    AdvanceConditionCommand,
    AdvanceConditionEventPayload,
    AdvanceConditionResult,
    AdvanceConditionTransition,
    ArtifactEvidenceRef,
    BindConditionCommand,
    BindConditionEventPayload,
    BindConditionResult,
    BindConditionTransition,
    ConditionRef,
    ConditionTransition,
    ConflictCandidateCommand,
    ConflictCandidateEventPayload,
    ConflictCandidateResult,
    ConflictCandidateView,
    ConfirmConflictCommand,
    ConfirmConflictEventPayload,
    ConfirmConflictResult,
    ConfirmConflictView,
    EvidenceAuditRef,
    EvidenceCommand,
    EvidenceCommandResult,
    EvidenceConditionHead,
    EvidenceEvent,
    EvidenceEventEnvelope,
    EvidenceEventPayload,
    EvidenceFactAssessment,
    EvidenceFactAssessmentV2,
    EvidenceRelationAudit,
    EvidenceRelationView,
    EvidenceReviewCause,
    EvidenceReviewCauseV2,
    EvidenceStepReview,
    EvidenceStepReviewV2,
    EvidenceView,
    EvidenceViewV2,
    Fact,
    FactEvidenceRef,
    MAX_EVIDENCE_CONDITION_HISTORY_BYTES,
    MAX_EVIDENCE_CONDITION_TRANSITIONS,
    MAX_EVIDENCE_RELATION_EVENTS,
    ModelConflictCandidate,
    ModelConflictBatchManifest,
    ModelConflictCandidateEvidenceEvent,
    ModelConflictCandidateEventPayload,
    ModelConflictParentEventPayload,
    ModelEvidenceRelationAudit,
    NormalizedEvidenceRelation,
    ProjectDetail,
    RelationSequenceError,
    RelationSequenceState,
    RetractConditionCommand,
    RetractConditionEventPayload,
    RetractConditionResult,
    RetractConditionTransition,
    Step,
    SupersedesCommand,
    SupersedesEventPayload,
    SupersedesResult,
    SupersedesView,
    _bound_condition_reason,
    _canonical_condition_history_bytes,
    _condition_assessment,
    _reduce_condition_history,
    _reduce_evidence_relation_sequence,
    _summarize_evidence_reasons,
)
from cairn.server.project_review_admission import ProjectionCapacityError
from cairn.server.services import record_planning_change

_IJSON_MAX_INTEGER = 2**53 - 1
_SQLITE_MAX_INTEGER = 2**63 - 1
_MAX_IJSON_INTEGER_BYTES = len(str(_IJSON_MAX_INTEGER).encode("ascii"))
_MAX_SQLITE_INTEGER_BYTES = len(str(_SQLITE_MAX_INTEGER).encode("ascii"))
_EVENT_TYPES = {
    "bind": "evidence.condition.bound",
    "advance": "evidence.condition.advanced",
    "retract": "evidence.condition.retracted",
    "conflict_candidate": "evidence.relation.conflict_candidate",
    "confirm_conflict": "evidence.relation.conflict_confirmed",
    "supersedes": "evidence.relation.supersedes",
}
_OPERATOR_RELATION_EVENT_TYPES = tuple(_EVENT_TYPES[name] for name in (
    "conflict_candidate", "confirm_conflict", "supersedes"
))
_MODEL_RELATION_EVENT_TYPE = "evidence.relation.model_conflict_candidate"
_RELATION_EVENT_TYPES = _OPERATOR_RELATION_EVENT_TYPES + (_MODEL_RELATION_EVENT_TYPE,)
_MARKED_PARENT_TYPES = ("decision.applied", "decision.incomplete")
_RESULT_ADAPTER = TypeAdapter(EvidenceCommandResult)
_PAYLOAD_ADAPTER = TypeAdapter(EvidenceEventPayload)
_MODEL_PAYLOAD_ADAPTER = TypeAdapter(ModelConflictCandidateEventPayload)
_MODEL_PARENT_ADAPTER = TypeAdapter(ModelConflictParentEventPayload)
_MAX_EVIDENCE_OUTPUT_ENTRIES = 8_192
_MAX_EVIDENCE_REVIEW_ENTRIES = 4_096
_MAX_EVIDENCE_PATH_IDS = 32_768
_MAX_EVENT_PAYLOAD_BYTES = 16 * 1_024
_MAX_DECISION_SNAPSHOT_BYTES = 8 * 1_024 * 1_024
_MAX_EVENT_TYPE_BYTES = max(
    len(value.encode("utf-8"))
    for value in (*_EVENT_TYPES.values(), _MODEL_RELATION_EVENT_TYPE, *_MARKED_PARENT_TYPES)
)
_MAX_TERMINAL_TYPE_BYTES = max(len(value.encode("utf-8")) for value in _MARKED_PARENT_TYPES)


def _bounded_storage_column(name: str, maximum_bytes: int) -> str:
    return (
        f"typeof({name}) AS {name}_type, "
        f"CASE WHEN {name} IS NULL THEN NULL "
        f"WHEN length(CAST({name} AS BLOB)) <= {maximum_bytes} "
        f"THEN CAST({name} AS BLOB) ELSE 0 END AS {name}_bytes"
    )


def _bounded_storage_columns(*columns: tuple[str, int]) -> str:
    return ", ".join(_bounded_storage_column(name, bound) for name, bound in columns)


class _RelationHistoryLimit(ValueError):
    pass


class _EvidenceCommitmentError(ValueError):
    pass


class _EvidenceRevisionError(ValueError):
    pass


class _EvidenceStorageDecodingError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class _VerifiedModelBatch:
    parent_event_seq: int
    children: tuple[tuple[dict[str, Any], ModelConflictCandidateEventPayload], ...]
    manifest: ModelConflictBatchManifest


@dataclass(frozen=True, slots=True)
class _DecodedModelParent:
    row: dict[str, Any]
    payload: ModelConflictParentEventPayload


@dataclass(frozen=True, slots=True)
class _ModelReadContext:
    operator_events: dict[int, tuple[dict[str, Any], Any]]
    model_events: dict[int, tuple[dict[str, Any], ModelConflictCandidateEventPayload]]
    requested_model_event_seqs: frozenset[int]
    parents: dict[int, _DecodedModelParent]
    batches: dict[int, _VerifiedModelBatch]


@dataclass(frozen=True, slots=True)
class _EvidenceRevisionAnchor:
    event_seq: int
    knowledge_revision: int
    planning_revision: int


def _validate_evidence_revision_anchor_at_basis(
    anchor: _EvidenceRevisionAnchor | None,
    *,
    event_seq: int,
    knowledge_revision: int,
    planning_revision: int,
) -> None:
    prior = anchor or _EvidenceRevisionAnchor(0, 0, 0)
    event_delta = event_seq - prior.event_seq
    if (
        event_delta < 0
        or not 0 <= knowledge_revision - prior.knowledge_revision <= event_delta
        or not 0 <= planning_revision - prior.planning_revision <= event_delta
    ):
        raise ValueError("evidence revision anchor exceeds the frozen basis")


def _validated_evidence_revision_transition(
    previous: _EvidenceRevisionAnchor | None,
    *,
    event_seq: int,
    knowledge_revision: int,
    planning_revision: int,
) -> _EvidenceRevisionAnchor:
    prior = previous or _EvidenceRevisionAnchor(0, 0, 0)
    event_delta = event_seq - prior.event_seq
    if (
        not 1 <= knowledge_revision - prior.knowledge_revision <= event_delta
        or not 1 <= planning_revision - prior.planning_revision <= event_delta
    ):
        raise _EvidenceRevisionError(
            "evidence revisions are inconsistent with event order"
        )
    return _EvidenceRevisionAnchor(event_seq, knowledge_revision, planning_revision)


def _post_apply_revisions_match(
    *,
    basis_event_seq: int,
    basis_knowledge_revision: int,
    basis_planning_revision: int,
    parent_event_seq: int,
    result_knowledge_revision: int,
    result_planning_revision: int,
    result_kind: str,
) -> bool:
    knowledge_delta = result_knowledge_revision - basis_knowledge_revision
    pre_parent_event_slots = parent_event_seq - basis_event_seq - 1
    return (
        parent_event_seq > basis_event_seq
        and 0 <= knowledge_delta <= pre_parent_event_slots
        and result_planning_revision
        == basis_planning_revision + int(result_kind in {"mutations", "completion"})
    )


@dataclass(frozen=True, slots=True)
class _EvidenceCommitmentPrefix:
    commitments: frozenset[tuple[str, str]]
    revision_anchor: _EvidenceRevisionAnchor | None

    def extended(
        self,
        *,
        actor_id: str,
        submission_key_sha256: str,
        event_seq: int,
        knowledge_revision: int,
        planning_revision: int,
    ) -> "_EvidenceCommitmentPrefix":
        commitment = (actor_id, submission_key_sha256)
        if commitment in self.commitments:
            raise ValueError("duplicate evidence actor/key commitment")
        return _EvidenceCommitmentPrefix(
            commitments=self.commitments | {commitment},
            revision_anchor=_validated_evidence_revision_transition(
                self.revision_anchor,
                event_seq=event_seq,
                knowledge_revision=knowledge_revision,
                planning_revision=planning_revision,
            ),
        )


@dataclass(frozen=True, slots=True)
class _RelationHistory:
    views: tuple[EvidenceRelationView, ...]
    sequence: tuple[NormalizedEvidenceRelation, ...]
    state: RelationSequenceState
    commitment_prefix: _EvidenceCommitmentPrefix
    events: dict[int, tuple[dict[str, Any], Any]]


@dataclass(frozen=True, slots=True)
class ModelCandidateClassification:
    proposal: ModelConflictCandidate
    status: str
    event_seq: int | None


def validate_frozen_candidate_refs(
    snapshot: ProjectDetail,
    proposals: tuple[ModelConflictCandidate, ...] | list[ModelConflictCandidate],
) -> None:
    """Validate all proposal authority against only the claimed Decision snapshot."""
    frozen_fact_ids = {fact.id for fact in snapshot.facts}
    frozen_artifact_ids = {
        artifact_id for fact in snapshot.facts for artifact_id in fact.artifact_ids
    }
    frozen_artifact_ids.update(
        relation.evidence_ref.artifact_id
        for relation in _snapshot_relation_views(snapshot)
        if isinstance(relation.evidence_ref, ArtifactEvidenceRef)
    )
    for proposal in proposals:
        if any(fact_id not in frozen_fact_ids for fact_id in proposal.fact_ids):
            raise ValueError("conflict candidate endpoint is not in the Decision snapshot")
        if (
            isinstance(proposal.evidence_ref, FactEvidenceRef)
            and proposal.evidence_ref.fact_id not in frozen_fact_ids
        ) or (
            isinstance(proposal.evidence_ref, ArtifactEvidenceRef)
            and proposal.evidence_ref.artifact_id not in frozen_artifact_ids
        ):
            raise ValueError("conflict candidate support is not visible in the Decision snapshot")


def classify_model_candidates(
    proposals: tuple[ModelConflictCandidate, ...] | list[ModelConflictCandidate],
    frozen_relations: tuple[NormalizedEvidenceRelation, ...],
) -> tuple[ModelCandidateClassification, ...]:
    """Classify without writes; a confirmation always wins over an earlier candidate."""
    candidate_events: dict[tuple[str, str], int] = {}
    confirmation_events: dict[tuple[str, str], int] = {}
    for relation in frozen_relations:
        if relation.command == "conflict_candidate":
            candidate_events[relation.fact_ids] = relation.event_seq
        elif relation.command == "confirm_conflict":
            confirmation_events[relation.fact_ids] = relation.event_seq
    classified: list[ModelCandidateClassification] = []
    for proposal in proposals:
        pair = tuple(proposal.fact_ids)
        if pair in confirmation_events:
            classified.append(ModelCandidateClassification(
                proposal, "already_confirmed", confirmation_events[pair]
            ))
        elif pair in candidate_events:
            classified.append(ModelCandidateClassification(
                proposal, "already_recorded", candidate_events[pair]
            ))
        else:
            classified.append(ModelCandidateClassification(proposal, "recorded", None))
    return tuple(classified)


def _invalid_receipt() -> HTTPException:
    return HTTPException(
        409,
        {"code": "INVALID_RECEIPT", "message": "Evidence command receipt is invalid"},
    )


def _conflict(code: str, message: str) -> HTTPException:
    return HTTPException(409, {"code": code, "message": message})


_EVENT_STORAGE_COLUMNS = _bounded_storage_columns(
    ("project_id", 256),
    ("event_seq", _MAX_IJSON_INTEGER_BYTES),
    ("type", _MAX_EVENT_TYPE_BYTES),
    ("execution_id", 256),
    ("actor_id", 256),
    ("created_at", 20),
    ("payload_json", _MAX_EVENT_PAYLOAD_BYTES),
)
_PROJECT_CEILING_STORAGE_COLUMNS = _bounded_storage_columns(
    ("project_epoch", _MAX_IJSON_INTEGER_BYTES),
    ("knowledge_revision", _MAX_IJSON_INTEGER_BYTES),
    ("planning_revision", _MAX_IJSON_INTEGER_BYTES),
    ("event_seq", _MAX_SQLITE_INTEGER_BYTES),
)


def _decode_operator_event(
    stored: sqlite3.Row, project_id: str, event_seq: int
) -> tuple[dict[str, Any], Any]:
    try:
        row = {
            "project_id": _stored_text(stored, "project_id"),
            "event_seq": _stored_integer(stored, "event_seq"),
            "type": _stored_text(stored, "type"),
            "execution_id": _stored_text(stored, "execution_id", nullable=True),
            "actor_id": _stored_text(stored, "actor_id"),
            "created_at": _stored_text(stored, "created_at"),
        }
        payload_json = _stored_text(stored, "payload_json")
        if len(payload_json.encode("utf-8")) > _MAX_EVENT_PAYLOAD_BYTES:
            raise ValueError("evidence event payload exceeds storage bound")
        if (
            row["project_id"] != project_id
            or row["event_seq"] != event_seq
            or row["type"] not in _EVENT_TYPES.values()
            or row["execution_id"] is not None
            or not row["actor_id"].startswith("user:")
        ):
            raise ValueError("invalid evidence event storage")
        created_at = datetime.strptime(row["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        if created_at.strftime("%Y-%m-%dT%H:%M:%SZ") != row["created_at"]:
            raise ValueError("invalid evidence event timestamp")
        payload = _PAYLOAD_ADAPTER.validate_python(
            strict_json_loads(payload_json), strict=True
        )
        if _EVENT_TYPES[payload.command] != row["type"] or payload.event_seq != event_seq:
            raise ValueError("evidence event type or sequence does not match its payload")
    except _EvidenceStorageDecodingError:
        raise
    except (
        HTTPException,
        KeyError,
        RecursionError,
        TypeError,
        UnicodeError,
        ValueError,
        ValidationError,
    ) as exc:
        raise _EvidenceStorageDecodingError("invalid stored operator evidence event") from exc
    return row, payload


def _load_event(
    conn: sqlite3.Connection,
    project_id: str,
    event_seq: int,
    *,
    replay: bool = False,
) -> tuple[dict[str, Any], Any]:
    stored = conn.execute(
        f"SELECT {_EVENT_STORAGE_COLUMNS} FROM events "
        "WHERE project_id = ? AND event_seq = ? "
        "AND type IN ('evidence.condition.bound', "
        "'evidence.condition.advanced', 'evidence.condition.retracted', "
        "'evidence.relation.conflict_candidate', "
        "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes')",
        (project_id, event_seq),
    ).fetchone()
    if stored is None:
        if replay:
            raise _invalid_receipt()
        raise HTTPException(404, "Evidence event not found")
    return _decode_operator_event(stored, project_id, event_seq)


_BindingValidity = Literal["current", "retracted", "superseded", "conflicted", "bound_generation_stale"]


@dataclass(frozen=True, slots=True)
class _EvidenceBindingState:
    fact_id: str
    condition_ref: ConditionRef
    validity: _BindingValidity
    retraction_event_seq: int | None = None


def _read_condition_binding_state(
    conn: sqlite3.Connection, project_id: str, event_seq: int, *, through_event_seq: int,
) -> _EvidenceBindingState | None:
    if event_seq > through_event_seq:
        raise _invalid_projection()
    assertion = conn.execute(
        "SELECT fact_id, scope_id, generation FROM fact_condition_assertions "
        "WHERE project_id = ? AND event_seq = ? AND scope_id IS NOT NULL", (project_id, event_seq),
    ).fetchone()
    if assertion is None:
        return None
    fact_id, scope_id, generation = assertion
    # The first successor ends this binding, even if the Fact is later rebound to the same condition.
    successor = conn.execute(
        "SELECT event_seq, scope_id FROM fact_condition_assertions "
        "WHERE project_id = ? AND fact_id = ? AND event_seq > ? AND event_seq <= ? ORDER BY event_seq LIMIT 1",
        (project_id, fact_id, event_seq, through_event_seq),
    ).fetchone()
    try:
        bound_ref = ConditionRef(scope_id=scope_id, generation=generation)
        if successor is not None:
            return (
                _EvidenceBindingState(fact_id, bound_ref, "retracted", successor[0]) if successor[1] is None
                else _EvidenceBindingState(fact_id, bound_ref, "superseded")
            )
        # Versions are contiguous and monotone: only the first advance can change this binding's validity.
        version = conn.execute(
            "SELECT generation FROM evidence_condition_versions WHERE project_id = ? AND scope_id = ? "
            "AND generation BETWEEN ? AND ? AND event_seq <= ? ORDER BY generation DESC LIMIT 1",
            (project_id, scope_id, generation, generation + 1, through_event_seq),
        ).fetchone()
        if version is None:
            raise _invalid_projection()
        reason = _bound_condition_reason(bound_ref, ConditionRef(scope_id=scope_id, generation=version[0]))
    except (TypeError, ValidationError) as exc:
        raise _invalid_projection() from exc
    return _EvidenceBindingState(fact_id, bound_ref, "current" if reason == "current_generation_match" else reason)


@dataclass(frozen=True)
class EvidenceBindingCut:
    """Share one bounded relation reduction across binding reads in the caller's transaction."""

    conn: sqlite3.Connection
    project_id: str
    through_event_seq: int

    @cached_property
    def _relations(self) -> RelationSequenceState:
        # Only committed relation endpoints are needed here, not graph detail or frozen Decision snapshots.
        try:
            operator, model = _load_relation_events(self.conn, self.project_id, through_event_seq=self.through_event_seq)
            events = operator | model
            state = _reduce_evidence_relation_sequence([
                _normalized_relation(seq, events[seq][1]) for seq in sorted(events)
            ])
        except _RelationHistoryLimit as exc:
            raise _projection_too_large() from exc
        except (KeyError, TypeError, ValueError) as exc:
            raise _invalid_projection() from exc
        if isinstance(state, RelationSequenceError):
            raise _invalid_projection()
        return state

    def read_binding_state(self, event_seq: int, *, include_fact_relations: bool = True) -> _EvidenceBindingState | None:
        binding = _read_condition_binding_state(
            self.conn, self.project_id, event_seq, through_event_seq=self.through_event_seq,
        )
        if binding is None or binding.validity != "current" or not include_fact_relations:
            return binding
        if binding.fact_id in self._relations.superseded_fact_ids:
            return replace(binding, validity="superseded")
        if binding.fact_id in self._relations.confirmed_fact_ids:
            return replace(binding, validity="conflicted")
        return binding


def read_evidence_binding_state(
    conn: sqlite3.Connection, project_id: str, event_seq: int, *, through_event_seq: int,
) -> _EvidenceBindingState | None:
    return EvidenceBindingCut(conn, project_id, through_event_seq).read_binding_state(event_seq)


@dataclass(frozen=True, slots=True)
class OperatorReviewEvidence:
    evidence_at: str
    validity: _BindingValidity
    retraction_event_seq: int | None = None
    retracted_at: str | None = None


def read_operator_review_evidence(
    conn: sqlite3.Connection, project_id: str, event_seq: int, *, through_event_seq: int,
) -> OperatorReviewEvidence:
    """Authenticate the cited event, and any direct retraction of its binding."""
    if event_seq > through_event_seq:
        raise HTTPException(404, "Evidence event not found")
    try:
        row, payload = _load_event(conn, project_id, event_seq)
        if isinstance(payload, RetractConditionEventPayload):
            raise HTTPException(409, "A retraction cannot establish verified progress")
        if not isinstance(payload, BindConditionEventPayload):
            return OperatorReviewEvidence(row["created_at"], "current")
        binding = read_evidence_binding_state(conn, project_id, event_seq, through_event_seq=through_event_seq)
        if binding is None or (binding.fact_id, binding.condition_ref) != (payload.fact_id, payload.condition_ref):
            raise _invalid_projection()
        if binding.retraction_event_seq is None:
            return OperatorReviewEvidence(row["created_at"], binding.validity)
        retract_row, retraction = _load_event(conn, project_id, binding.retraction_event_seq)
        if not isinstance(retraction, RetractConditionEventPayload) or (
            retraction.fact_id, retraction.previous_ref, retraction.expected_assertion_event_seq,
        ) != (binding.fact_id, binding.condition_ref, event_seq):
            raise _invalid_projection()
        return OperatorReviewEvidence(
            row["created_at"], binding.validity, binding.retraction_event_seq, retract_row["created_at"],
        )
    except _EvidenceStorageDecodingError as exc:
        raise _invalid_projection() from exc


def _decode_model_event(
    stored: sqlite3.Row, project_id: str, event_seq: int
) -> tuple[dict[str, Any], ModelConflictCandidateEventPayload]:
    try:
        row = {
            "project_id": _stored_text(stored, "project_id"),
            "event_seq": _stored_integer(stored, "event_seq"),
            "type": _stored_text(stored, "type"),
            "execution_id": _stored_text(stored, "execution_id"),
            "actor_id": _stored_text(stored, "actor_id"),
            "created_at": _stored_text(stored, "created_at"),
        }
        payload_json = _stored_text(stored, "payload_json")
        if len(payload_json.encode("utf-8")) > _MAX_EVENT_PAYLOAD_BYTES:
            raise ValueError("model evidence event payload exceeds storage bound")
        payload_value = strict_json_loads(payload_json)
        if type(payload_value) is not dict:
            raise ValueError("model evidence event payload must be a JSON object")
        model_source = payload_value.get("model_source")
        if type(model_source) is not dict or set(model_source) != {
            "driver",
            "configured_model_id",
        }:
            raise ValueError("stored model source must have its canonical members")
        payload = _MODEL_PAYLOAD_ADAPTER.validate_python(payload_value, strict=True)
        if (
            row["project_id"] != project_id
            or row["event_seq"] != event_seq
            or row["type"] != _MODEL_RELATION_EVENT_TYPE
            or not row["execution_id"]
            or not row["actor_id"].startswith("service:")
            or payload.event_seq != event_seq
        ):
            raise ValueError("invalid model evidence event storage")
        created_at = datetime.strptime(row["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        if created_at.strftime("%Y-%m-%dT%H:%M:%SZ") != row["created_at"]:
            raise ValueError("invalid model evidence event timestamp")
        return row, payload
    except _EvidenceStorageDecodingError:
        raise
    except (HTTPException, KeyError, RecursionError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _EvidenceStorageDecodingError("invalid stored model evidence child") from exc


def model_candidate_envelope_sha256(
    *,
    project_id: str,
    execution_id: str,
    event_seq: int,
    actor_id: str,
    created_at: str,
    payload: ModelConflictCandidateEventPayload | dict[str, Any],
) -> str:
    typed_payload = (
        payload
        if isinstance(payload, ModelConflictCandidateEventPayload)
        else ModelConflictCandidateEventPayload.model_validate(payload, strict=True)
    )
    value = {
        "project_id": project_id,
        "execution_id": execution_id,
        "event_seq": event_seq,
        "type": _MODEL_RELATION_EVENT_TYPE,
        "actor_id": actor_id,
        "created_at": created_at,
        "payload": typed_payload.model_dump(mode="json"),
    }
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _snapshot_relation_views(snapshot: ProjectDetail) -> tuple[EvidenceRelationView, ...]:
    if snapshot.evidence is None or snapshot.evidence.policy != "rabbit:evidence-current-use:v2":
        return ()
    return tuple(snapshot.evidence.relations)


_EXECUTION_STORAGE_COLUMNS = _bounded_storage_columns(
    ("execution_id", 256),
    ("project_id", 256),
    ("kind", len("execute")),
    ("owner_actor", 256),
    ("project_epoch", 16),
    ("generation", 16),
    ("status", len("cancelled")),
    ("input_knowledge_revision", 16),
    ("input_planning_revision", 16),
    ("input_event_seq", 16),
    ("input_snapshot_sha256", 64),
    ("finished_at", 20),
    ("revoked_at", 20),
    ("reason", _MAX_TERMINAL_TYPE_BYTES),
    ("outcome", len("incomplete")),
)


def _decode_execution_metadata(stored: sqlite3.Row) -> dict[str, Any]:
    try:
        return {
            "execution_id": _stored_text(stored, "execution_id"),
            "project_id": _stored_text(stored, "project_id"),
            "kind": _stored_text(stored, "kind"),
            "owner_actor": _stored_text(stored, "owner_actor"),
            "project_epoch": _stored_integer(stored, "project_epoch"),
            "generation": _stored_integer(stored, "generation"),
            "status": _stored_text(stored, "status"),
            "input_knowledge_revision": _stored_integer(stored, "input_knowledge_revision"),
            "input_planning_revision": _stored_integer(stored, "input_planning_revision"),
            "input_event_seq": _stored_integer(stored, "input_event_seq"),
            "input_snapshot_sha256": _stored_text(stored, "input_snapshot_sha256"),
            "finished_at": _stored_text(stored, "finished_at"),
            "revoked_at": _stored_text(stored, "revoked_at", nullable=True),
            "reason": _stored_text(stored, "reason"),
            "outcome": _stored_text(stored, "outcome"),
        }
    except _EvidenceStorageDecodingError:
        raise
    except (KeyError, TypeError, UnicodeError, ValueError) as exc:
        raise _EvidenceStorageDecodingError("invalid stored model execution") from exc


def _load_frozen_snapshot(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    execution_id: str,
    expected_sha256: str,
) -> ProjectDetail:
    metadata = conn.execute(
        "SELECT typeof(input_snapshot_json) AS snapshot_type, "
        "length(CAST(input_snapshot_json AS BLOB)) AS snapshot_byte_length, "
        "typeof(input_snapshot_sha256) AS digest_type, "
        "CASE WHEN length(CAST(input_snapshot_sha256 AS BLOB)) <= 64 "
        "THEN CAST(input_snapshot_sha256 AS BLOB) ELSE 0 END AS digest_bytes, "
        f"{_bounded_storage_column('decision_heartbeat_tip_json', MAX_DECISION_HEARTBEAT_TIP_BYTES)} "
        "FROM executions WHERE project_id = ? AND execution_id = ? AND kind = 'decide'",
        (project_id, execution_id),
    ).fetchone()
    try:
        if (
            metadata is None
            or metadata["snapshot_type"] != "text"
            or type(metadata["snapshot_byte_length"]) is not int
            or not 0 <= metadata["snapshot_byte_length"] <= 9 * 1024 * 1024
            or metadata["digest_type"] != "text"
            or type(metadata["digest_bytes"]) is not bytes
        ):
            raise ValueError("model evidence execution snapshot metadata is invalid")
        digest = metadata["digest_bytes"].decode("utf-8")
        if digest != expected_sha256:
            raise ValueError("model evidence execution snapshot digest metadata is invalid")
        stored = conn.execute(
            "SELECT CAST(input_snapshot_json AS BLOB) AS snapshot_bytes "
            "FROM executions WHERE project_id = ? AND execution_id = ? AND kind = 'decide'",
            (project_id, execution_id),
        ).fetchone()
        if stored is None or type(stored["snapshot_bytes"]) is not bytes:
            raise ValueError("model evidence execution snapshot is missing")
        stored_bytes = stored["snapshot_bytes"]
        if len(stored_bytes) != metadata["snapshot_byte_length"]:
            raise ValueError("model evidence execution snapshot length is invalid")
        snapshot_bytes, _tip = decode_execution_heartbeat_storage(
            stored_bytes.decode("utf-8"), allow_legacy_snapshot=True,
            decision_heartbeat_tip_json=_stored_text(metadata, "decision_heartbeat_tip_json", nullable=True),
        )
        if (
            snapshot_bytes is None
            or len(snapshot_bytes) > _MAX_DECISION_SNAPSHOT_BYTES
            or hashlib.sha256(snapshot_bytes).hexdigest() != digest
        ):
            raise ValueError("model evidence execution snapshot digest is invalid")
        snapshot = ProjectDetail.model_validate_json(snapshot_bytes, strict=True)
        if rfc8785.dumps(snapshot.model_dump(mode="json", by_alias=True)) != snapshot_bytes:
            raise ValueError("model evidence execution snapshot is not canonical")
        return snapshot
    except _EvidenceStorageDecodingError:
        raise
    except (
        KeyError, RecursionError, TypeError, UnicodeError, ValueError, ValidationError,
    ) as exc:
        raise _EvidenceStorageDecodingError("invalid stored model evidence snapshot") from exc


def _normalized_relation(event_seq: int, payload: Any) -> NormalizedEvidenceRelation:
    if isinstance(payload, (ConflictCandidateEventPayload, ModelConflictCandidateEventPayload)):
        return NormalizedEvidenceRelation(
            command="conflict_candidate", event_seq=event_seq, fact_ids=tuple(payload.fact_ids)
        )
    if isinstance(payload, ConfirmConflictEventPayload):
        return NormalizedEvidenceRelation(
            command="confirm_conflict", event_seq=event_seq,
            fact_ids=tuple(payload.fact_ids), candidate_event_seq=payload.candidate_event_seq,
        )
    if isinstance(payload, SupersedesEventPayload):
        return NormalizedEvidenceRelation(
            command="supersedes", event_seq=event_seq,
            fact_ids=(payload.replaced_fact_id, payload.replacement_fact_id),
        )
    raise ValueError("invalid relation payload")


def _relation_view_from_event(
    row: dict[str, Any], payload: Any
) -> tuple[EvidenceRelationView, NormalizedEvidenceRelation, tuple[str, str]]:
    if isinstance(payload, ModelConflictCandidateEventPayload):
        audit: EvidenceRelationAudit | ModelEvidenceRelationAudit = ModelEvidenceRelationAudit(
            event_seq=row["event_seq"],
            event_type=row["type"],
            actor_id=row["actor_id"],
            actor_kind="model",
            authority="model_proposal",
            created_at=row["created_at"],
            execution_id=row["execution_id"],
            project_epoch=payload.project_epoch,
            generation=payload.generation,
            parent_event_seq=payload.parent_event_seq,
            model_source=payload.model_source,
        )
    else:
        audit = EvidenceRelationAudit(
            event_seq=row["event_seq"],
            event_type=row["type"],
            actor_id=row["actor_id"],
            actor_kind="operator",
            authority=payload.authority,
            created_at=row["created_at"],
        )
    common = {"evidence_ref": payload.evidence_ref, "reason": payload.reason, "audit": audit}
    normalized = _normalized_relation(row["event_seq"], payload)
    if isinstance(payload, (ConflictCandidateEventPayload, ModelConflictCandidateEventPayload)):
        view: EvidenceRelationView = ConflictCandidateView(
            command="conflict_candidate", fact_ids=payload.fact_ids, **common
        )
        endpoints = tuple(payload.fact_ids)
    elif isinstance(payload, ConfirmConflictEventPayload):
        view = ConfirmConflictView(
            command="confirm_conflict",
            fact_ids=payload.fact_ids,
            candidate_event_seq=payload.candidate_event_seq,
            **common,
        )
        endpoints = tuple(payload.fact_ids)
    elif isinstance(payload, SupersedesEventPayload):
        view = SupersedesView(
            command="supersedes",
            replaced_fact_id=payload.replaced_fact_id,
            replacement_fact_id=payload.replacement_fact_id,
            **common,
        )
        endpoints = (payload.replaced_fact_id, payload.replacement_fact_id)
    else:
        raise ValueError("invalid relation payload")
    return view, normalized, endpoints


def _model_storage_event_seq(stored: sqlite3.Row) -> int:
    try:
        return _stored_integer(stored, "event_seq")
    except (HTTPException, KeyError, TypeError, UnicodeError, ValueError) as exc:
        raise _EvidenceStorageDecodingError("invalid stored model evidence sequence") from exc


def _decode_model_parent_storage(
    stored: sqlite3.Row, project_id: str, parent_event_seq: int
) -> tuple[dict[str, Any], ModelConflictParentEventPayload]:
    try:
        row = {
            "project_id": _stored_text(stored, "project_id"),
            "event_seq": _stored_integer(stored, "event_seq"),
            "type": _stored_text(stored, "type"),
            "execution_id": _stored_text(stored, "execution_id"),
            "actor_id": _stored_text(stored, "actor_id"),
            "created_at": _stored_text(stored, "created_at"),
        }
        payload_json = _stored_text(stored, "payload_json")
        if (
            row["project_id"] != project_id
            or row["event_seq"] != parent_event_seq
            or row["type"] not in _MARKED_PARENT_TYPES
            or not row["execution_id"]
            or not row["actor_id"].startswith("service:")
            or len(payload_json.encode("utf-8")) > _MAX_EVENT_PAYLOAD_BYTES
        ):
            raise ValueError("invalid model evidence parent storage")
        parent_time = datetime.strptime(row["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        if parent_time.strftime("%Y-%m-%dT%H:%M:%SZ") != row["created_at"]:
            raise ValueError("invalid model evidence parent timestamp")
        payload = _MODEL_PARENT_ADAPTER.validate_python(
            strict_json_loads(payload_json), strict=True
        )
        return row, payload
    except _EvidenceStorageDecodingError:
        raise
    except (
        HTTPException, KeyError, RecursionError, TypeError, UnicodeError,
        ValueError, ValidationError,
    ) as exc:
        raise _EvidenceStorageDecodingError("invalid stored model evidence parent") from exc


def _load_relation_events(
    conn: sqlite3.Connection, project_id: str, *, through_event_seq: int | None,
) -> tuple[
    dict[int, tuple[dict[str, Any], Any]],
    dict[int, tuple[dict[str, Any], ModelConflictCandidateEventPayload]],
]:
    through_sql = "" if through_event_seq is None else " AND event_seq <= ?"
    parameters: list[Any] = [project_id]
    if through_event_seq is not None:
        parameters.append(through_event_seq)
    parameters.append(MAX_EVIDENCE_RELATION_EVENTS + 1)
    operator_stored = conn.execute(
        f"SELECT {_EVENT_STORAGE_COLUMNS} FROM events WHERE project_id = ? AND type IN "
        "('evidence.relation.conflict_candidate', "
        "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes')"
        f"{through_sql} ORDER BY event_seq LIMIT ?",
        parameters,
    ).fetchall()
    model_stored = conn.execute(
        f"SELECT {_EVENT_STORAGE_COLUMNS} FROM events WHERE project_id = ? "
        "AND type = 'evidence.relation.model_conflict_candidate'"
        f"{through_sql} ORDER BY event_seq LIMIT ?",
        parameters,
    ).fetchall()
    if len(operator_stored) + len(model_stored) > MAX_EVIDENCE_RELATION_EVENTS:
        raise _RelationHistoryLimit("relation history exceeds policy limit")

    operator_events: dict[int, tuple[dict[str, Any], Any]] = {}
    for stored in operator_stored:
        event_seq = _stored_integer(stored, "event_seq")
        operator_events[event_seq] = _decode_operator_event(stored, project_id, event_seq)

    model_events: dict[int, tuple[dict[str, Any], ModelConflictCandidateEventPayload]] = {}
    for stored in model_stored:
        event_seq = _model_storage_event_seq(stored)
        model_events[event_seq] = _decode_model_event(stored, project_id, event_seq)
    return operator_events, model_events


def _load_model_read_context(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    through_event_seq: int | None,
    historical: bool = False,
) -> _ModelReadContext:
    operator_events, model_events = _load_relation_events(conn, project_id, through_event_seq=through_event_seq)
    requested_model_event_seqs = frozenset(model_events)

    parent_through_sql = "" if through_event_seq is None else " AND events.event_seq <= ?"
    parent_parameters: list[Any] = [project_id]
    if through_event_seq is not None:
        parent_parameters.append(through_event_seq)
    parent_parameters.append(MAX_EVIDENCE_RELATION_EVENTS + 1)
    parent_stored = conn.execute(
        f"SELECT {_EVENT_STORAGE_COLUMNS} FROM events WHERE events.project_id = ? "
        f"AND {V5_MARKED_PARENT_EVENTS_PREDICATE}{parent_through_sql} "
        "ORDER BY events.event_seq LIMIT ?",
        parent_parameters,
    ).fetchall()
    if len(parent_stored) > MAX_EVIDENCE_RELATION_EVENTS:
        raise _RelationHistoryLimit("model conflict parent history exceeds policy limit")

    parent_values: dict[int, tuple[dict[str, Any], ModelConflictParentEventPayload]] = {}
    required_child_seqs: set[int] = set()
    for stored in parent_stored:
        parent_event_seq = _model_storage_event_seq(stored)
        parent = _decode_model_parent_storage(stored, project_id, parent_event_seq)
        parent_values[parent_event_seq] = parent
        required_child_seqs.update(
            child.event_seq for child in parent[1].model_conflict_batch.children
        )

    missing_child_seqs = sorted(required_child_seqs - model_events.keys())
    requested_relation_seqs = operator_events.keys() | model_events.keys()
    if (
        len(requested_relation_seqs | required_child_seqs)
        > MAX_EVIDENCE_RELATION_EVENTS
    ):
        raise _RelationHistoryLimit("relation history exceeds policy limit")
    if missing_child_seqs:
        sibling_stored = conn.execute(
            f"SELECT {_EVENT_STORAGE_COLUMNS} FROM events WHERE project_id = ? "
            "AND type = 'evidence.relation.model_conflict_candidate' "
            "AND event_seq IN (SELECT value FROM json_each(?)) ORDER BY event_seq",
            (project_id, json.dumps(missing_child_seqs, separators=(",", ":"))),
        ).fetchall()
        for stored in sibling_stored:
            event_seq = _model_storage_event_seq(stored)
            model_events[event_seq] = _decode_model_event(stored, project_id, event_seq)

    children_by_parent: dict[
        int, dict[int, tuple[dict[str, Any], ModelConflictCandidateEventPayload]]
    ] = {}
    for event_seq, child in model_events.items():
        children_by_parent.setdefault(child[1].parent_event_seq, {})[event_seq] = child

    execution_ids = sorted({row["execution_id"] for row, _ in parent_values.values()})
    executions: dict[str, dict[str, Any]] = {}
    if execution_ids:
        for execution_id in execution_ids:
            if has_event_storage_alias(
                conn,
                project_id=project_id,
                execution_id=execution_id,
                event_types=(
                    "decision.applied",
                    "decision.incomplete",
                    "evidence.relation.model_conflict_candidate",
                ),
            ):
                raise _EvidenceStorageDecodingError(
                    "model execution has an event identity storage alias"
                )
        execution_rows = conn.execute(
            f"SELECT {_EXECUTION_STORAGE_COLUMNS} FROM executions WHERE project_id = ? "
            "AND kind = 'decide' AND execution_id IN (SELECT value FROM json_each(?))",
            (project_id, json.dumps(execution_ids, separators=(",", ":"))),
        ).fetchall()
        for stored in execution_rows:
            execution = _decode_execution_metadata(stored)
            executions[execution["execution_id"]] = execution

        terminal_rows = conn.execute(
            f"SELECT {_bounded_storage_columns(('project_id', 256), ('event_seq', 16), ('type', _MAX_TERMINAL_TYPE_BYTES), ('execution_id', 256))} "
            "FROM events WHERE project_id = ? AND execution_id IN (SELECT value FROM json_each(?)) "
            "AND execution_id IS NOT NULL "
            "AND type IN ('decision.applied', 'decision.incomplete') "
            "ORDER BY execution_id, event_seq LIMIT ?",
            (
                project_id,
                json.dumps(execution_ids, separators=(",", ":")),
                len(execution_ids) + 1,
            ),
        ).fetchall()
        if len(terminal_rows) > len(execution_ids):
            raise _EvidenceStorageDecodingError("model execution has duplicate terminal events")
        terminals: dict[str, list[tuple[int, str]]] = {}
        for stored in terminal_rows:
            try:
                terminal_project = _stored_text(stored, "project_id")
                terminal_seq = _stored_integer(stored, "event_seq")
                terminal_type = _stored_text(stored, "type")
                terminal_execution = _stored_text(stored, "execution_id")
            except _EvidenceStorageDecodingError:
                raise
            if terminal_project != project_id or terminal_type not in _MARKED_PARENT_TYPES:
                raise _EvidenceStorageDecodingError("invalid model terminal event storage")
            terminals.setdefault(terminal_execution, []).append((terminal_seq, terminal_type))
        for parent_event_seq, (parent_row, _) in parent_values.items():
            if terminals.get(parent_row["execution_id"]) != [
                (parent_event_seq, parent_row["type"])
            ]:
                raise _EvidenceStorageDecodingError(
                    "model evidence parent is not its execution's unique terminal event"
                )

    parents = {
        parent_event_seq: _DecodedModelParent(row=row, payload=payload)
        for parent_event_seq, (row, payload) in parent_values.items()
    }
    requested_relations = sorted(
        [
            (event_seq, *_relation_view_from_event(row, payload)[:2])
            for event_seq, (row, payload) in operator_events.items()
        ]
        + [
            (
                event_seq,
                *_relation_view_from_event(*model_events[event_seq])[:2],
            )
            for event_seq in requested_model_event_seqs
        ],
        key=lambda item: item[0],
    )

    verified: dict[int, _VerifiedModelBatch] = {}
    for parent_event_seq, parent in sorted(parents.items()):
        parent_row = parent.row
        parent_payload = parent.payload
        execution = executions.get(parent_row["execution_id"])
        if execution is None:
            raise _EvidenceStorageDecodingError("model evidence execution is missing")
        manifest = parent_payload.model_conflict_batch
        basis = parent_payload.input_basis
        if (
            parent_payload.execution_id != parent_row["execution_id"]
            or execution["project_id"] != project_id
            or execution["kind"] != "decide"
            or execution["owner_actor"] != parent_row["actor_id"]
            or execution["input_snapshot_sha256"] != basis.snapshot_sha256
            or execution["input_knowledge_revision"] != basis.knowledge_revision
            or execution["input_planning_revision"] != basis.planning_revision
            or execution["input_event_seq"] != basis.event_seq
            or execution["status"] != "succeeded"
            or execution["revoked_at"] is not None
            or execution["outcome"] != parent_payload.outcome
            or execution["reason"] != parent_row["type"]
            or execution["finished_at"] != parent_row["created_at"]
            or (parent_payload.outcome == "incomplete")
            != (parent_row["type"] == "decision.incomplete")
            or not _post_apply_revisions_match(
                basis_event_seq=basis.event_seq,
                basis_knowledge_revision=basis.knowledge_revision,
                basis_planning_revision=basis.planning_revision,
                parent_event_seq=parent_event_seq,
                result_knowledge_revision=manifest.knowledge_revision,
                result_planning_revision=manifest.planning_revision,
                result_kind=parent_payload.result_kind,
            )
        ):
            raise ValueError("model evidence parent does not match its execution")
        if model_child_event_seqs_for_execution(
            conn,
            project_id=project_id,
            execution_id=parent_row["execution_id"],
        ) != tuple(child.event_seq for child in manifest.children):
            raise ValueError("model evidence manifest does not match its execution children")

        snapshot = _load_frozen_snapshot(
            conn,
            project_id=project_id,
            execution_id=parent_row["execution_id"],
            expected_sha256=basis.snapshot_sha256,
        )
        try:
            if (
                snapshot.project.id != project_id
                or snapshot.project.project_epoch != execution["project_epoch"]
            ):
                raise ValueError("model evidence snapshot does not match its execution")
            prior_views = tuple(
                view for event_seq, view, _ in requested_relations
                if event_seq <= basis.event_seq
            )
            if _snapshot_relation_views(snapshot) != prior_views:
                raise ValueError("model evidence frozen relation basis does not match history")
            before_parent = tuple(
                relation for event_seq, _, relation in requested_relations
                if event_seq < parent_event_seq
            )
            prior_sequence = tuple(
                relation for event_seq, _, relation in requested_relations
                if event_seq <= basis.event_seq
            )
            if before_parent != prior_sequence:
                raise ValueError("model evidence relation fence changed after its frozen basis")

            frozen_fact_ids = {fact.id for fact in snapshot.facts}
            frozen_artifact_ids = {
                artifact_id for fact in snapshot.facts for artifact_id in fact.artifact_ids
            }
            frozen_artifact_ids.update(
                relation.evidence_ref.artifact_id
                for relation in _snapshot_relation_views(snapshot)
                if isinstance(relation.evidence_ref, ArtifactEvidenceRef)
            )

            expected_sequences = [child.event_seq for child in manifest.children]
            if expected_sequences[0] != parent_event_seq + 1:
                raise ValueError("model evidence children must immediately follow the parent")
            batch_children: list[
                tuple[dict[str, Any], ModelConflictCandidateEventPayload]
            ] = []
            batch_model_source = None
            parent_children = children_by_parent.get(parent_event_seq, {})
            for commitment in manifest.children:
                child = parent_children.get(commitment.event_seq)
                if child is None:
                    raise _EvidenceStorageDecodingError("model evidence child is missing")
                row, payload = child
                if (
                    payload.parent_event_seq != parent_event_seq
                    or row["execution_id"] != parent_row["execution_id"]
                    or row["actor_id"] != parent_row["actor_id"]
                    or row["created_at"] != parent_row["created_at"]
                    or payload.project_epoch != execution["project_epoch"]
                    or payload.generation != execution["generation"]
                    or payload.input_basis != basis
                    or payload.apply_request_hash != parent_payload.request_hash
                    or payload.apply_key_sha256 != parent_payload.submission_key_sha256
                    or payload.knowledge_revision != manifest.knowledge_revision
                    or payload.planning_revision != manifest.planning_revision
                    or (
                        batch_model_source is not None
                        and payload.model_source != batch_model_source
                    )
                    or any(fact_id not in frozen_fact_ids for fact_id in payload.fact_ids)
                    or (
                        isinstance(payload.evidence_ref, FactEvidenceRef)
                        and payload.evidence_ref.fact_id not in frozen_fact_ids
                    )
                    or (
                        isinstance(payload.evidence_ref, ArtifactEvidenceRef)
                        and payload.evidence_ref.artifact_id not in frozen_artifact_ids
                    )
                ):
                    raise ValueError(
                        "model evidence child does not match its parent or frozen basis"
                    )
                if not historical and (
                    any(
                        conn.execute(
                            "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                            (project_id, fact_id),
                        ).fetchone() is None
                        for fact_id in payload.fact_ids
                    )
                    or not _relation_ref_exists(conn, project_id, payload.evidence_ref)
                ):
                    raise ValueError("model evidence child references a missing project object")
                if batch_model_source is None:
                    batch_model_source = payload.model_source
                digest = model_candidate_envelope_sha256(
                    project_id=row["project_id"], execution_id=row["execution_id"],
                    event_seq=row["event_seq"], actor_id=row["actor_id"],
                    created_at=row["created_at"], payload=payload,
                )
                if digest != commitment.envelope_sha256:
                    raise ValueError(
                        "model evidence child digest does not match its commitment"
                    )
                batch_children.append(child)
            pairs = [tuple(payload.fact_ids) for _, payload in batch_children]
            if pairs != sorted(pairs) or len(pairs) != len(set(pairs)):
                raise ValueError("model evidence child pairs are not strictly canonical")
            complete_sequence = before_parent + tuple(
                _normalized_relation(row["event_seq"], payload)
                for row, payload in batch_children
            )
            complete_state = _reduce_evidence_relation_sequence(complete_sequence)
            if isinstance(complete_state, RelationSequenceError):
                raise ValueError(
                    f"invalid committed model relation sequence: {complete_state.code}"
                )
            committed_set = set(expected_sequences)
            if any(
                event_seq not in committed_set
                and (through_event_seq is None or event_seq <= through_event_seq)
                for event_seq in parent_children
            ):
                raise ValueError("model evidence parent has an extra child")
            verified[parent_event_seq] = _VerifiedModelBatch(
                parent_event_seq=parent_event_seq,
                children=tuple(batch_children), manifest=manifest,
            )
        finally:
            del snapshot

    for event_seq in requested_model_event_seqs:
        if model_events[event_seq][1].parent_event_seq not in verified:
            raise _EvidenceStorageDecodingError(
                "model evidence child has no verified parent"
            )
    return _ModelReadContext(
        operator_events=operator_events, model_events=model_events,
        requested_model_event_seqs=requested_model_event_seqs,
        parents=parents, batches=verified,
    )


def read_evidence_event(conn: sqlite3.Connection, project_id: str, event_seq: int) -> EvidenceEventEnvelope:
    stored_kind = conn.execute(
        "SELECT type = 'evidence.relation.model_conflict_candidate' AS is_model "
        "FROM events WHERE project_id = ? AND event_seq = ? AND type IN "
        "('evidence.relation.model_conflict_candidate', "
        "'evidence.relation.conflict_candidate', "
        "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes')",
        (project_id, event_seq),
    ).fetchone()
    is_relation = stored_kind is not None
    is_model = is_relation and stored_kind["is_model"] == 1
    try:
        if is_relation:
            history = _load_relation_history(
                conn, project_id, through_event_seq=event_seq
            )
            event = history.events.get(event_seq)
            if event is None or not any(
                view.audit.event_seq == event_seq for view in history.views
            ):
                raise ValueError("relation event is not in its authoritative prefix")
            row, payload = event
        else:
            try:
                row, payload = _load_event(conn, project_id, event_seq)
            except HTTPException as exc:
                if exc.status_code != 404:
                    raise
                # A marked parent can commit a child whose row is missing. Verify the
                # bounded parent prefix before treating the sequence as an ordinary miss.
                _load_model_read_context(
                    conn, project_id, through_event_seq=event_seq
                )
                raise
            read_context = _load_model_read_context(
                conn, project_id, through_event_seq=event_seq
            )
            if read_context.parents or read_context.requested_model_event_seqs:
                _load_relation_history(
                    conn,
                    project_id,
                    through_event_seq=event_seq,
                    load_commitments=True,
                    read_context=read_context,
                )
            else:
                _load_evidence_commitments(
                    conn,
                    project_id,
                    through_event_seq=event_seq,
                    read_context=read_context,
                )
        if is_model:
            return ModelConflictCandidateEvidenceEvent(
                project_id=project_id,
                execution_id=row["execution_id"],
                event_seq=event_seq,
                type=row["type"],
                actor_id=row["actor_id"],
                actor_kind="model",
                created_at=row["created_at"],
                payload=payload,
            )
        return EvidenceEvent(
            project_id=project_id,
            event_seq=event_seq,
            type=row["type"],
            actor_id=row["actor_id"],
            actor_kind="operator",
            created_at=row["created_at"],
            payload=payload,
        )
    except _RelationHistoryLimit as exc:
        raise _projection_too_large() from exc
    except HTTPException as exc:
        if isinstance(exc.detail, dict) and exc.detail.get("code") == "INVALID_RECEIPT":
            raise _invalid_projection() from exc
        raise
    except (
        _EvidenceStorageDecodingError, KeyError, TypeError, UnicodeError,
        ValueError, ValidationError,
    ) as exc:
        raise _invalid_projection() from exc


def _metadata(value: Any) -> dict[str, int]:
    if not isinstance(value, dict) or set(value) != {
        "knowledge_revision",
        "planning_revision",
        "event_seq",
    }:
        raise _invalid_receipt()
    if any(type(value[name]) is not int or not 0 <= value[name] <= _IJSON_MAX_INTEGER for name in value):
        raise _invalid_receipt()
    return value


def _stored_text(
    row: sqlite3.Row,
    name: str,
    *,
    nullable: bool = False,
) -> str | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type != "text" or type(value) is not bytes:
        raise _EvidenceStorageDecodingError(f"invalid stored text column: {name}")
    try:
        return value.decode("utf-8")
    except UnicodeError as exc:
        raise _EvidenceStorageDecodingError(
            f"invalid UTF-8 in stored text column: {name}"
        ) from exc


def _stored_integer(
    row: sqlite3.Row,
    name: str,
    *,
    nullable: bool = False,
) -> int | None:
    storage_type = row[f"{name}_type"]
    if nullable and storage_type == "null":
        return None
    value = row[f"{name}_bytes"]
    if storage_type != "integer" or type(value) is not bytes:
        raise _EvidenceStorageDecodingError(f"invalid stored integer column: {name}")
    try:
        decoded = value.decode("ascii")
        parsed = int(decoded)
    except (UnicodeError, ValueError) as exc:
        raise _EvidenceStorageDecodingError(
            f"invalid stored integer column: {name}"
        ) from exc
    if str(parsed) != decoded:
        raise _EvidenceStorageDecodingError(f"invalid stored integer column: {name}")
    return parsed


def _decode_version_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "project_id": _stored_text(row, "project_id"),
        "scope_id": _stored_text(row, "scope_id"),
        "generation": _stored_integer(row, "generation"),
        "scope_label": _stored_text(row, "scope_label"),
        "event_seq": _stored_integer(row, "event_seq"),
    }


def _decode_assertion_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "project_id": _stored_text(row, "project_id"),
        "fact_id": _stored_text(row, "fact_id"),
        "event_seq": _stored_integer(row, "event_seq"),
        "scope_id": _stored_text(row, "scope_id", nullable=True),
        "generation": _stored_integer(row, "generation", nullable=True),
    }


def _invalid_projection() -> HTTPException:
    return HTTPException(
        409,
        {
            "code": "INVALID_EVIDENCE_HISTORY",
            "message": "Stored evidence history cannot be projected safely",
        },
    )


_PROJECTION_TOO_LARGE = {
    "code": "EVIDENCE_PROJECTION_TOO_LARGE",
    "message": "Evidence projection exceeds the bounded read policy",
}


def _projection_too_large() -> HTTPException:
    return HTTPException(413, dict(_PROJECTION_TOO_LARGE))


def _evidence_capacity_error(
    component: CapacityComponent, observed_value: int, limit: int, unit: CapacityUnit, *,
    item_count: int, is_lower_bound: bool = False,
) -> ProjectionCapacityError:
    return ProjectionCapacityError(dict(_PROJECTION_TOO_LARGE), CapacityMeasurement(
        policy=EVIDENCE_CAPACITY_POLICY, component=component, observed_value=observed_value,
        limit=limit, unit=unit, item_count=item_count, is_lower_bound=is_lower_bound,
    ))


def _projection_audit_ref(
    conn: sqlite3.Connection,
    project_id: str,
    event_seq: int,
) -> tuple[EvidenceAuditRef, Any]:
    try:
        row, payload = _load_event(conn, project_id, event_seq, replay=True)
        return EvidenceAuditRef(
            event_seq=event_seq,
            event_type=row["type"],
            actor_id=row["actor_id"],
            actor_kind="operator",
            created_at=row["created_at"],
        ), payload
    except (HTTPException, TypeError, ValueError, ValidationError) as exc:
        raise _invalid_projection() from exc


def _relation_request_body(payload: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "command": payload.command,
        "expected_project_epoch": payload.expected_project_epoch,
        "reason": payload.reason,
        "evidence_ref": payload.evidence_ref.model_dump(mode="json"),
    }
    if isinstance(payload, (ConflictCandidateEventPayload, ConfirmConflictEventPayload)):
        body["fact_ids"] = payload.fact_ids
        if isinstance(payload, ConfirmConflictEventPayload):
            body["candidate_event_seq"] = payload.candidate_event_seq
    elif isinstance(payload, SupersedesEventPayload):
        body["replaced_fact_id"] = payload.replaced_fact_id
        body["replacement_fact_id"] = payload.replacement_fact_id
    else:
        raise ValueError("not a relation payload")
    return body


def _relation_ref_exists(
    conn: sqlite3.Connection, project_id: str, reference: Any
) -> bool:
    if isinstance(reference, FactEvidenceRef):
        row = conn.execute(
            "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
            (project_id, reference.fact_id),
        ).fetchone()
    elif isinstance(reference, ArtifactEvidenceRef):
        row = conn.execute(
            "SELECT media_type FROM artifacts WHERE project_id = ? AND artifact_id = ?",
            (project_id, reference.artifact_id),
        ).fetchone()
        if row is not None and row["media_type"] == EXECUTION_TRACE_MEDIA_TYPE:
            return False
    else:
        raise ValueError("unsupported evidence reference")
    return row is not None


def _load_evidence_commitments(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    through_event_seq: int | None = None,
    read_context: _ModelReadContext | None = None,
) -> _EvidenceCommitmentPrefix:
    parameters: list[Any] = [project_id]
    through = ""
    if through_event_seq is not None:
        through = " AND event_seq <= ?"
        parameters.append(through_event_seq)
    stored = conn.execute(
        f"SELECT {_bounded_storage_columns(('event_seq', _MAX_IJSON_INTEGER_BYTES))} "
        "FROM events "
        "WHERE project_id = ? AND type IN "
        "('evidence.condition.bound', 'evidence.condition.advanced', "
        "'evidence.condition.retracted', 'evidence.relation.conflict_candidate', "
        "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes')"
        f"{through} ORDER BY event_seq",
        parameters,
    ).fetchall()
    commitments: set[tuple[str, str]] = set()
    revision_anchor: _EvidenceRevisionAnchor | None = None
    try:
        if read_context is None:
            read_context = _load_model_read_context(
                conn, project_id, through_event_seq=through_event_seq
            )
        ordered: list[tuple[int, str, Any]] = [
            (_stored_integer(stored_seq, "event_seq"), "operator", None)
            for stored_seq in stored
        ]
        ordered.extend(
            (batch.children[-1][0]["event_seq"], "model", batch)
            for batch in read_context.batches.values()
        )
        for event_seq, origin, batch in sorted(ordered, key=lambda item: item[0]):
            if not 1 <= event_seq <= _IJSON_MAX_INTEGER:
                raise ValueError("invalid evidence event sequence")
            if origin == "model":
                row, payload = batch.children[0]
                commitment = (row["actor_id"], payload.apply_key_sha256)
                parent = read_context.parents[batch.parent_event_seq]
                basis = parent.payload.input_basis
                try:
                    _validate_evidence_revision_anchor_at_basis(
                        revision_anchor,
                        event_seq=basis.event_seq,
                        knowledge_revision=basis.knowledge_revision,
                        planning_revision=basis.planning_revision,
                    )
                except ValueError as exc:
                    raise _EvidenceRevisionError(
                        "model evidence revisions are inconsistent with its frozen basis"
                    ) from exc
                if not _post_apply_revisions_match(
                    basis_event_seq=basis.event_seq,
                    basis_knowledge_revision=basis.knowledge_revision,
                    basis_planning_revision=basis.planning_revision,
                    parent_event_seq=batch.parent_event_seq,
                    result_knowledge_revision=batch.manifest.knowledge_revision,
                    result_planning_revision=batch.manifest.planning_revision,
                    result_kind=parent.payload.result_kind,
                ):
                    raise _EvidenceRevisionError(
                        "model evidence revisions are inconsistent with its frozen basis"
                    )
                last_event_seq = batch.children[-1][0]["event_seq"]
                if last_event_seq != batch.parent_event_seq + len(batch.children):
                    raise _EvidenceRevisionError(
                        "model evidence children are inconsistent with event order"
                    )
                next_anchor = _EvidenceRevisionAnchor(
                    last_event_seq,
                    batch.manifest.knowledge_revision,
                    batch.manifest.planning_revision,
                )
            else:
                operator_event = read_context.operator_events.get(event_seq)
                if operator_event is None:
                    row, payload = _load_event(conn, project_id, event_seq, replay=True)
                else:
                    row, payload = operator_event
                commitment = (row["actor_id"], payload.submission_key_sha256)
                next_anchor = _validated_evidence_revision_transition(
                    revision_anchor,
                    event_seq=event_seq,
                    knowledge_revision=payload.knowledge_revision,
                    planning_revision=payload.planning_revision,
                )
            if commitment in commitments:
                raise ValueError("duplicate evidence actor/key commitment")
            commitments.add(commitment)
            revision_anchor = next_anchor
    except (_EvidenceRevisionError, _EvidenceStorageDecodingError):
        raise
    except (HTTPException, KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _EvidenceCommitmentError("invalid evidence commitment prefix") from exc
    return _EvidenceCommitmentPrefix(frozenset(commitments), revision_anchor)


def _load_relation_history(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    through_event_seq: int | None = None,
    load_commitments: bool = False,
    commitment_prefix: _EvidenceCommitmentPrefix | None = None,
    read_context: _ModelReadContext | None = None,
    historical: bool = False,
) -> _RelationHistory:
    if read_context is None:
        read_context = _load_model_read_context(
            conn,
            project_id,
            through_event_seq=through_event_seq,
            historical=historical,
        )
    ordered_stored = sorted(
        [(event_seq, False) for event_seq in read_context.operator_events]
        + [(event_seq, True) for event_seq in read_context.requested_model_event_seqs]
    )
    model_batches = read_context.batches

    project_storage = None
    if (ordered_stored or model_batches) and not historical:
        project_storage = conn.execute(
            f"SELECT {_PROJECT_CEILING_STORAGE_COLUMNS} FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()

    views: list[EvidenceRelationView] = []
    sequence: list[NormalizedEvidenceRelation] = []
    try:
        if (ordered_stored or model_batches) and not historical:
            if project_storage is None:
                raise ValueError("relation history has no Project")
            project_ceiling = {
                name: _stored_integer(project_storage, name)
                for name in (
                    "project_epoch", "knowledge_revision", "planning_revision", "event_seq"
                )
            }
            if any(
                not 0 <= project_ceiling[name] <= _IJSON_MAX_INTEGER
                for name in (
                    "project_epoch", "knowledge_revision", "planning_revision"
                )
            ) or not 0 <= project_ceiling["event_seq"] <= _SQLITE_MAX_INTEGER:
                raise ValueError("invalid Project history ceiling")
        else:
            project_ceiling = {}
        if commitment_prefix is None:
            commitment_prefix = (
                _load_evidence_commitments(
                    conn,
                    project_id,
                    through_event_seq=through_event_seq,
                    read_context=read_context,
                )
                if ordered_stored or model_batches or load_commitments
                else _EvidenceCommitmentPrefix(frozenset(), None)
            )
        previous_project_epoch: int | None = None
        for event_seq, is_model in ordered_stored:
            if not 1 <= event_seq <= _IJSON_MAX_INTEGER:
                raise ValueError("invalid relation event sequence")
            if is_model:
                row, payload = read_context.model_events[event_seq]
                if not historical and payload.event_seq > project_ceiling["event_seq"]:
                    raise ValueError("relation event exceeds the Project history ceiling")
                if not historical and (
                    payload.knowledge_revision > project_ceiling["knowledge_revision"]
                    or payload.planning_revision > project_ceiling["planning_revision"]
                    or payload.project_epoch > project_ceiling["project_epoch"]
                ):
                    raise ValueError("relation event exceeds the Project history ceiling")
                if previous_project_epoch is not None and payload.project_epoch < previous_project_epoch:
                    raise ValueError("relation epochs are inconsistent with event order")
                previous_project_epoch = payload.project_epoch
            else:
                row, payload = read_context.operator_events[event_seq]
                if row["type"] not in _OPERATOR_RELATION_EVENT_TYPES:
                    raise ValueError("invalid relation event type")
                expected_hash = canonical_request_hash(
                    method="POST",
                    path=f"/projects/{project_id}/evidence/commands",
                    body=_relation_request_body(payload),
                    identity=None,
                    expected_planning_revision=None,
                    expected_project_epoch=payload.expected_project_epoch,
                )
                if payload.request_hash != expected_hash:
                    raise ValueError("relation request commitment is invalid")
                if not historical and (
                    payload.event_seq > project_ceiling["event_seq"]
                    or payload.knowledge_revision > project_ceiling["knowledge_revision"]
                    or payload.planning_revision > project_ceiling["planning_revision"]
                    or payload.expected_project_epoch > project_ceiling["project_epoch"]
                ):
                    raise ValueError("relation event exceeds the Project history ceiling")
                if (
                    previous_project_epoch is not None
                    and payload.expected_project_epoch < previous_project_epoch
                ):
                    raise ValueError("relation epochs are inconsistent with event order")
                previous_project_epoch = payload.expected_project_epoch
            view, normalized, endpoints = _relation_view_from_event(row, payload)
            sequence.append(normalized)
            if not historical and (
                any(
                    conn.execute(
                        "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                        (project_id, fact_id),
                    ).fetchone() is None
                    for fact_id in endpoints
                )
                or not _relation_ref_exists(conn, project_id, payload.evidence_ref)
            ):
                raise ValueError("relation references a missing project object")
            views.append(view)
        if ordered_stored:
            anchor = commitment_prefix.revision_anchor
            if anchor is None:
                raise ValueError("relation history has no evidence revision anchor")
            if not historical:
                remaining_event_delta = project_ceiling["event_seq"] - anchor.event_seq
                remaining_knowledge_delta = (
                    project_ceiling["knowledge_revision"] - anchor.knowledge_revision
                )
                remaining_planning_delta = (
                    project_ceiling["planning_revision"] - anchor.planning_revision
                )
                if (
                    not 0 <= remaining_knowledge_delta <= remaining_event_delta
                    or not 0 <= remaining_planning_delta <= remaining_event_delta
                ):
                    raise ValueError("relation revisions are inconsistent with the Project tip")
    except HTTPException as exc:
        raise ValueError("invalid relation event") from exc
    state = _reduce_evidence_relation_sequence(sequence)
    if isinstance(state, RelationSequenceError):
        raise ValueError(f"invalid relation sequence: {state.code}")
    return _RelationHistory(
        views=tuple(views),
        sequence=tuple(sequence),
        state=state,
        commitment_prefix=commitment_prefix,
        events={
            **read_context.operator_events,
            **{
                event_seq: read_context.model_events[event_seq]
                for event_seq in read_context.requested_model_event_seqs
            },
        },
    )


def build_evidence_view(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    facts: list[Fact],
    steps: list[Step],
    commitment_prefix: _EvidenceCommitmentPrefix | None = None,
) -> EvidenceView | EvidenceViewV2 | None:
    """Project current-use assessment from immutable evidence history."""
    try:
        return _build_evidence_view(
            conn,
            project_id,
            facts=facts,
            steps=steps,
            commitment_prefix=commitment_prefix,
        )
    except HTTPException:
        raise
    except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _invalid_projection() from exc



def _build_evidence_view(
    conn: sqlite3.Connection,
    project_id: str,
    *,
    facts: list[Fact],
    steps: list[Step],
    commitment_prefix: _EvidenceCommitmentPrefix | None = None,
) -> EvidenceView | EvidenceViewV2 | None:
    operator_relation_aware = conn.execute(
        "SELECT 1 FROM events WHERE project_id = ? AND type IN "
        "('evidence.relation.conflict_candidate', "
        "'evidence.relation.conflict_confirmed', 'evidence.relation.supersedes') "
        "LIMIT 1",
        (project_id,),
    ).fetchone() is not None
    model_relation_aware = conn.execute(
        "SELECT 1 FROM events WHERE project_id = ? "
        "AND type = 'evidence.relation.model_conflict_candidate' LIMIT 1",
        (project_id,),
    ).fetchone() is not None
    marked_parent_aware = conn.execute(
        "SELECT 1 FROM events WHERE events.project_id = ? "
        f"AND {V5_MARKED_PARENT_EVENTS_PREDICATE} LIMIT 1",
        (project_id,),
    ).fetchone() is not None
    relation_aware = operator_relation_aware or model_relation_aware or marked_parent_aware
    if relation_aware:
        try:
            relation_history = _load_relation_history(
                conn, project_id, commitment_prefix=commitment_prefix
            )
        except _RelationHistoryLimit as exc:
            raise _projection_too_large() from exc
        except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            raise _invalid_projection() from exc
    else:
        relation_state = _reduce_evidence_relation_sequence(())
        if isinstance(relation_state, RelationSequenceError):
            raise _invalid_projection()
        relation_history = _RelationHistory(
            views=(),
            sequence=(),
            state=relation_state,
            commitment_prefix=_EvidenceCommitmentPrefix(frozenset(), None),
            events={},
        )

    condition_event_query = (
        "SELECT typeof(event_seq) AS event_seq_type, "
        "CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM events WHERE project_id = ? AND type IN "
        "('evidence.condition.bound', 'evidence.condition.advanced', "
        "'evidence.condition.retracted')"
    )
    if relation_aware:
        stored_event_ids = conn.execute(
            condition_event_query + " ORDER BY event_seq LIMIT ?",
            (project_id, MAX_EVIDENCE_CONDITION_TRANSITIONS + 1),
        ).fetchall()
        if len(stored_event_ids) > MAX_EVIDENCE_CONDITION_TRANSITIONS:
            raise _evidence_capacity_error(
                "evidence_condition_transitions", len(stored_event_ids), MAX_EVIDENCE_CONDITION_TRANSITIONS,
                "entries", item_count=len(stored_event_ids), is_lower_bound=True,
            )
    else:
        stored_event_ids = conn.execute(condition_event_query, (project_id,)).fetchall()

    stored_versions = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions WHERE project_id = ?",
        (project_id,),
    ).fetchall()
    stored_assertions = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions WHERE project_id = ?",
        (project_id,),
    ).fetchall()
    if (
        not stored_versions
        and not stored_assertions
        and not stored_event_ids
        and not relation_history.views
    ):
        return None

    fact_by_id = {fact.id: fact for fact in facts}
    if len(fact_by_id) != len(facts):
        raise _invalid_projection()

    condition_history: list[ConditionTransition] = []
    try:
        versions = [_decode_version_row(row) for row in stored_versions]
        assertions = [_decode_assertion_row(row) for row in stored_assertions]
        event_ids = [_stored_integer(row, "event_seq") for row in stored_event_ids]
        if len(event_ids) != len(set(event_ids)) or any(
            not 1 <= event_seq <= _IJSON_MAX_INTEGER for event_seq in event_ids
        ):
            raise ValueError("invalid evidence event sequence")
        if any(row["project_id"] != project_id for row in versions + assertions):
            raise ValueError("cross-project evidence history")

        version_by_ref: dict[tuple[str, int], dict[str, Any]] = {}
        versions_by_scope: dict[str, list[dict[str, Any]]] = {}
        version_audits: dict[tuple[str, int], EvidenceAuditRef] = {}
        for row in versions:
            ref = ConditionRef(scope_id=row["scope_id"], generation=row["generation"])
            if not 1 <= row["event_seq"] <= _IJSON_MAX_INTEGER:
                raise ValueError("invalid version event sequence")
            key = (ref.scope_id, ref.generation)
            if key in version_by_ref:
                raise ValueError("duplicate condition version")
            audit, payload = _projection_audit_ref(conn, project_id, row["event_seq"])
            if ref.generation == 1:
                valid_origin = (
                    isinstance(payload, BindConditionEventPayload)
                    and payload.condition_ref == ref
                    and payload.new_scope_label == row["scope_label"]
                )
            else:
                valid_origin = (
                    isinstance(payload, AdvanceConditionEventPayload)
                    and payload.condition_ref == ref
                    and payload.scope_label == row["scope_label"]
                )
            if not valid_origin:
                raise ValueError("condition version origin mismatch")
            version_by_ref[key] = row
            versions_by_scope.setdefault(ref.scope_id, []).append(row)
            version_audits[key] = audit

        heads: dict[str, dict[str, Any]] = {}
        for scope_id, scope_versions in versions_by_scope.items():
            ordered = sorted(scope_versions, key=lambda row: row["generation"])
            if [row["generation"] for row in ordered] != list(range(1, len(ordered) + 1)):
                raise ValueError("condition generations are not contiguous")
            if len({row["scope_label"] for row in ordered}) != 1:
                raise ValueError("condition label changed between generations")
            for predecessor, current in zip(ordered, ordered[1:]):
                _, payload = _projection_audit_ref(conn, project_id, current["event_seq"])
                expected = ConditionRef(
                    scope_id=scope_id, generation=predecessor["generation"]
                )
                if (
                    not isinstance(payload, AdvanceConditionEventPayload)
                    or payload.previous_ref != expected
                    or predecessor["event_seq"] >= current["event_seq"]
                ):
                    raise ValueError("condition predecessor mismatch")
            heads[scope_id] = ordered[-1]

        latest_assertions: dict[str, tuple[dict[str, Any], EvidenceAuditRef, Any]] = {}
        assertion_history: dict[str, list[tuple[dict[str, Any], Any]]] = {}
        for row in assertions:
            if row["fact_id"] not in fact_by_id or not 1 <= row["event_seq"] <= _IJSON_MAX_INTEGER:
                raise ValueError("assertion does not identify a projected Fact")
            audit, payload = _projection_audit_ref(conn, project_id, row["event_seq"])
            if row["scope_id"] is None and row["generation"] is None:
                valid_origin = (
                    isinstance(payload, RetractConditionEventPayload)
                    and payload.fact_id == row["fact_id"]
                )
            else:
                ref = ConditionRef(scope_id=row["scope_id"], generation=row["generation"])
                version = version_by_ref.get((ref.scope_id, ref.generation))
                valid_origin = (
                    version is not None
                    and version["event_seq"] <= row["event_seq"]
                    and isinstance(payload, BindConditionEventPayload)
                    and payload.fact_id == row["fact_id"]
                    and payload.condition_ref == ref
                )
            if not valid_origin:
                raise ValueError("Fact assertion origin mismatch")
            assertion_history.setdefault(row["fact_id"], []).append((row, payload))
            previous = latest_assertions.get(row["fact_id"])
            if previous is None or row["event_seq"] > previous[0]["event_seq"]:
                latest_assertions[row["fact_id"]] = (row, audit, payload)

        versions_by_event = {row["event_seq"]: row for row in versions}
        assertions_by_event = {row["event_seq"]: row for row in assertions}
        if len(versions_by_event) != len(versions) or len(assertions_by_event) != len(assertions):
            raise ValueError("duplicate evidence child event sequence")
        for event_seq in event_ids:
            _, payload = _projection_audit_ref(conn, project_id, event_seq)
            version = versions_by_event.get(event_seq)
            assertion = assertions_by_event.get(event_seq)
            if isinstance(payload, BindConditionEventPayload):
                expected_assertion = (
                    project_id,
                    payload.fact_id,
                    event_seq,
                    payload.condition_ref.scope_id,
                    payload.condition_ref.generation,
                )
                if assertion is None or tuple(assertion.values()) != expected_assertion:
                    raise ValueError("bound event assertion child mismatch")
                if payload.new_scope_label is None:
                    if version is not None:
                        raise ValueError("existing-condition bind has a version child")
                else:
                    expected_version = (
                        project_id,
                        payload.condition_ref.scope_id,
                        payload.condition_ref.generation,
                        payload.new_scope_label,
                        event_seq,
                    )
                    if version is None or tuple(version.values()) != expected_version:
                        raise ValueError("new-condition bind version child mismatch")
                if relation_aware:
                    condition_history.append(BindConditionTransition(
                        command="bind",
                        event_seq=event_seq,
                        fact_id=payload.fact_id,
                        condition_ref=payload.condition_ref,
                        creates_scope=payload.new_scope_label is not None,
                        expected_assertion_event_seq=payload.expected_assertion_event_seq,
                    ))
            elif isinstance(payload, AdvanceConditionEventPayload):
                expected_version = (
                    project_id,
                    payload.condition_ref.scope_id,
                    payload.condition_ref.generation,
                    payload.scope_label,
                    event_seq,
                )
                if (
                    version is None
                    or tuple(version.values()) != expected_version
                    or assertion is not None
                ):
                    raise ValueError("advance event child mismatch")
                if relation_aware:
                    condition_history.append(AdvanceConditionTransition(
                        command="advance",
                        event_seq=event_seq,
                        condition_ref=payload.condition_ref,
                    ))
            elif isinstance(payload, RetractConditionEventPayload):
                expected_assertion = (project_id, payload.fact_id, event_seq, None, None)
                if (
                    assertion is None
                    or tuple(assertion.values()) != expected_assertion
                    or version is not None
                ):
                    raise ValueError("retract event child mismatch")
                if relation_aware:
                    condition_history.append(RetractConditionTransition(
                        command="retract",
                        event_seq=event_seq,
                        fact_id=payload.fact_id,
                        expected_assertion_event_seq=payload.expected_assertion_event_seq,
                    ))
            else:  # pragma: no cover - typed event adapter closes this branch
                raise ValueError("unsupported evidence event")

        for fact_id, history in assertion_history.items():
            prior_row: dict[str, Any] | None = None
            for row, payload in sorted(history, key=lambda item: item[0]["event_seq"]):
                expected_seq = None if prior_row is None else prior_row["event_seq"]
                prior_ref = None
                if prior_row is not None and prior_row["scope_id"] is not None:
                    prior_ref = ConditionRef(
                        scope_id=prior_row["scope_id"], generation=prior_row["generation"]
                    )
                if isinstance(payload, BindConditionEventPayload):
                    if (
                        payload.expected_assertion_event_seq != expected_seq
                        or payload.previous_ref != prior_ref
                    ):
                        raise ValueError("bind assertion predecessor mismatch")
                elif isinstance(payload, RetractConditionEventPayload):
                    if (
                        expected_seq is None
                        or payload.expected_assertion_event_seq != expected_seq
                        or prior_ref is None
                        or payload.previous_ref != prior_ref
                    ):
                        raise ValueError("retract assertion predecessor mismatch")
                else:
                    raise ValueError("invalid assertion event")
                prior_row = row

        if relation_aware:
            condition_state = _reduce_condition_history(
                condition_history, fact_ids=fact_by_id.keys()
            )
            if set(condition_state.heads_by_scope) != set(heads):
                raise ValueError("condition reducer heads do not match storage")
            for scope_id, reduced_head in condition_state.heads_by_scope.items():
                stored_head = heads[scope_id]
                if (
                    stored_head["generation"] != reduced_head.condition_ref.generation
                    or stored_head["event_seq"] != reduced_head.event_seq
                ):
                    raise ValueError("condition reducer head does not match storage")
    except HTTPException as exc:
        if isinstance(exc.detail, dict) and exc.detail.get("code") == "INVALID_EVIDENCE_HISTORY":
            raise
        raise _invalid_projection() from exc
    except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _invalid_projection() from exc

    relation_views = list(relation_history.views)

    direct: dict[str, tuple[str, ConditionRef | None, ConditionRef | None, EvidenceAuditRef | None]] = {}
    if relation_aware:
        for fact_id in sorted(fact_by_id):
            derived = _condition_assessment(condition_state, fact_id)
            latest = latest_assertions.get(fact_id)
            direct[fact_id] = (
                derived.reason,
                derived.bound_ref,
                derived.current_ref,
                None if latest is None else latest[1],
            )
    else:
        for fact_id in sorted(fact_by_id):
            latest = latest_assertions.get(fact_id)
            if latest is None:
                direct[fact_id] = ("condition_never_bound", None, None, None)
                continue
            row, audit, payload = latest
            if row["scope_id"] is None:
                assert isinstance(payload, RetractConditionEventPayload)
                bound_ref = payload.previous_ref
                head = heads.get(bound_ref.scope_id)
                if head is None:
                    raise _invalid_projection()
                current_ref = ConditionRef(
                    scope_id=bound_ref.scope_id, generation=head["generation"]
                )
                direct[fact_id] = (
                    "condition_retracted", bound_ref, current_ref, audit
                )
                continue
            bound_ref = ConditionRef(
                scope_id=row["scope_id"], generation=row["generation"]
            )
            head = heads.get(bound_ref.scope_id)
            if head is None:
                raise _invalid_projection()
            current_ref = ConditionRef(
                scope_id=bound_ref.scope_id, generation=head["generation"]
            )
            reason = _bound_condition_reason(bound_ref, current_ref)
            direct[fact_id] = (reason, bound_ref, current_ref, audit)

    if relation_views:
        try:
            history_bytes = _canonical_condition_history_bytes(condition_history)
        except (TypeError, UnicodeError, rfc8785.CanonicalizationError) as exc:
            raise _invalid_projection() from exc
        if len(history_bytes) > MAX_EVIDENCE_CONDITION_HISTORY_BYTES:
            raise _evidence_capacity_error(
                "evidence_condition_history", len(history_bytes), MAX_EVIDENCE_CONDITION_HISTORY_BYTES,
                "utf8_bytes", item_count=len(condition_history),
            )

    reason_summaries: dict[str, Any] = {}
    root_reasons: dict[str, str] = {}
    for fact_id in sorted(fact_by_id):
        relation_reasons = set()
        if fact_id in relation_history.state.superseded_fact_ids:
            relation_reasons.add("superseded")
        if fact_id in relation_history.state.confirmed_fact_ids:
            relation_reasons.add("confirmed_conflict")
        if fact_id in relation_history.state.candidate_fact_ids:
            relation_reasons.add("conflict_candidate")
        summary = _summarize_evidence_reasons(
            relation_reasons=relation_reasons,
            condition_reason=direct[fact_id][0],
        )
        reason_summaries[fact_id] = summary
        if summary.root_reason is not None:
            root_reasons[fact_id] = summary.root_reason

    # Canonicalize once: targets are appended in Fact-ID order. Source order only
    # selects independent adjacency lists, so stable dedup needs no comparison sort.
    reverse_inferences: dict[str, list[str]] = {}
    for fact in sorted(facts, key=lambda item: item.id):
        if fact.kind != "inference":
            continue
        seen_sources: set[str] = set()
        for source_id in fact.source_fact_ids:
            if source_id in seen_sources:
                continue
            seen_sources.add(source_id)
            if source_id in fact_by_id:
                reverse_inferences.setdefault(source_id, []).append(fact.id)

    # Each node keeps O(1) state. Per-depth rank preserves lexicographic path ties.
    # value: (depth, root Fact, predecessor Fact, path rank, root reason)
    reached: dict[str, tuple[int, str, str | None, int, str]] = {}
    frontier: list[str] = []
    for rank, root_id in enumerate(sorted(root_reasons)):
        reached[root_id] = (0, root_id, None, rank, root_reasons[root_id])
        frontier.append(root_id)
    depth = 0
    while frontier:
        next_frontier: list[str] = []
        # frontier is already in stable path-rank order; adjacency is canonical.
        for fact_id in frontier:
            _, root_id, _, _, reason = reached[fact_id]
            for target_id in reverse_inferences.get(fact_id, ()):
                if target_id in reached:
                    continue
                rank = len(next_frontier)
                reached[target_id] = (depth + 1, root_id, fact_id, rank, reason)
                next_frontier.append(target_id)
        frontier = next_frontier
        depth += 1

    step_causes: list[tuple[Step, str, tuple[int, str, str | None, int, str]]] = []
    for step in sorted(steps, key=lambda item: item.id):
        if step.to is not None or step.concluded_at is not None or step.abandoned:
            continue
        candidates = [
            (source_id, reached[source_id])
            for source_id in set(step.from_)
            if source_id in reached
        ]
        if candidates:
            source_id, state = min(
                candidates,
                key=lambda item: (item[1][0], item[1][1], item[1][3], item[0]),
            )
            step_causes.append((step, source_id, state))

    output_entries = len(heads) + len(fact_by_id) + len(step_causes) + len(relation_views)
    review_entries = len(reached) + len(step_causes)
    path_ids = sum(state[0] + 1 for state in reached.values()) + sum(
        state[0] + 1 for _, _, state in step_causes
    )
    if output_entries > _MAX_EVIDENCE_OUTPUT_ENTRIES:
        raise _evidence_capacity_error(
            "evidence_entries", output_entries, _MAX_EVIDENCE_OUTPUT_ENTRIES, "entries", item_count=output_entries,
        )
    if review_entries > _MAX_EVIDENCE_REVIEW_ENTRIES:
        raise _evidence_capacity_error(
            "evidence_review_entries", review_entries, _MAX_EVIDENCE_REVIEW_ENTRIES, "entries", item_count=review_entries,
        )
    if path_ids > _MAX_EVIDENCE_PATH_IDS:
        raise _evidence_capacity_error(
            "evidence_path_ids", path_ids, _MAX_EVIDENCE_PATH_IDS, "path_ids", item_count=review_entries,
        )

    def review_path(fact_id: str) -> list[str]:
        path: list[str] = []
        current: str | None = fact_id
        while current is not None:
            path.append(current)
            current = reached[current][2]
        path.reverse()
        return path

    assessments: list[Any] = []
    relation_aware = bool(relation_views)
    for fact_id in sorted(fact_by_id):
        _, bound_ref, current_ref, assertion_event = direct[fact_id]
        summary = reason_summaries[fact_id]
        reached_cause = reached.get(fact_id)
        review = None
        if reached_cause is not None:
            _, root_id, _, _, cause_reason = reached_cause
            cause_type = EvidenceReviewCauseV2 if relation_aware else EvidenceReviewCause
            review = cause_type(
                reason_code=cause_reason,
                root_fact_id=root_id,
                path_fact_ids=review_path(fact_id),
            )
        assessment_type = EvidenceFactAssessmentV2 if relation_aware else EvidenceFactAssessment
        assessments.append(
            assessment_type(
                fact_id=fact_id,
                status=summary.status,
                reason_codes=list(summary.reason_codes),
                bound_ref=bound_ref,
                current_ref=current_ref,
                assertion_event=assertion_event,
                review=review,
            )
        )

    step_reviews: list[Any] = []
    for step, source_id, state in step_causes:
        _, root_id, _, _, cause_reason = state
        review_type = EvidenceStepReviewV2 if relation_aware else EvidenceStepReview
        cause_type = EvidenceReviewCauseV2 if relation_aware else EvidenceReviewCause
        step_reviews.append(
            review_type(
                step_id=step.id,
                from_fact_id=source_id,
                cause=cause_type(
                    reason_code=cause_reason,
                    root_fact_id=root_id,
                    path_fact_ids=review_path(source_id),
                ),
            )
        )

    if relation_aware:
        condition_heads = [
            EvidenceConditionHead(
                condition_ref=condition_state.heads_by_scope[scope_id].condition_ref,
                scope_label=heads[scope_id]["scope_label"],
                version_event=version_audits[
                    (
                        scope_id,
                        condition_state.heads_by_scope[
                            scope_id
                        ].condition_ref.generation,
                    )
                ],
            )
            for scope_id in sorted(condition_state.heads_by_scope)
        ]
        return EvidenceViewV2(
            policy="rabbit:evidence-current-use:v2",
            condition_heads=condition_heads,
            fact_assessments=assessments,
            step_reviews=step_reviews,
            relations=relation_views,
            condition_history=condition_history,
        )
    condition_heads = [
        EvidenceConditionHead(
            condition_ref=ConditionRef(
                scope_id=scope_id, generation=heads[scope_id]["generation"]
            ),
            scope_label=heads[scope_id]["scope_label"],
            version_event=version_audits[
                (scope_id, heads[scope_id]["generation"])
            ],
        )
        for scope_id in sorted(heads)
    ]
    return EvidenceView(
        policy="rabbit:evidence-current-use:v1",
        condition_heads=condition_heads,
        fact_assessments=assessments,
        step_reviews=step_reviews,
    )


def _prevalidate_evidence_receipt_storage(
    conn: sqlite3.Connection,
    *,
    scope_key: str,
    actor_id: str,
    submission_key: str,
) -> None:
    row = conn.execute(
        "SELECT "
        "typeof(scope_key) AS scope_key_type, CAST(scope_key AS BLOB) AS scope_key_bytes, "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(actor_id) AS actor_id_type, CAST(actor_id AS BLOB) AS actor_id_bytes, "
        "typeof(submission_key) AS submission_key_type, "
        "CAST(submission_key AS BLOB) AS submission_key_bytes, "
        "typeof(request_hash) AS request_hash_type, CAST(request_hash AS BLOB) AS request_hash_bytes, "
        "typeof(method) AS method_type, CAST(method AS BLOB) AS method_bytes, "
        "typeof(path) AS path_type, CAST(path AS BLOB) AS path_bytes, "
        "typeof(execution_id) AS execution_id_type, CAST(execution_id AS BLOB) AS execution_id_bytes, "
        "typeof(response_body_json) AS response_body_json_type, "
        "CAST(response_body_json AS BLOB) AS response_body_json_bytes, "
        "typeof(response_meta_json) AS response_meta_json_type, "
        "CAST(response_meta_json AS BLOB) AS response_meta_json_bytes, "
        "typeof(status_code) AS status_code_type, CAST(status_code AS BLOB) AS status_code_bytes, "
        "typeof(created_at) AS created_at_type, CAST(created_at AS BLOB) AS created_at_bytes "
        "FROM receipts WHERE scope_key = ? AND actor_id = ? AND submission_key = ?",
        (scope_key, actor_id, submission_key),
    ).fetchone()
    if row is None:
        return
    for name in (
        "scope_key",
        "actor_id",
        "submission_key",
        "request_hash",
        "method",
        "path",
        "response_body_json",
        "response_meta_json",
        "created_at",
    ):
        _stored_text(row, name)
    _stored_text(row, "project_id", nullable=True)
    _stored_text(row, "execution_id", nullable=True)
    _stored_integer(row, "status_code")


def _version_row(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    condition_ref: ConditionRef,
    maximum_event_seq: int,
) -> dict[str, Any]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions "
        "WHERE project_id = ? AND scope_id = ? AND generation = ?",
        (project_id, condition_ref.scope_id, condition_ref.generation),
    ).fetchone()
    if stored is None:
        raise _invalid_receipt()
    row = _decode_version_row(stored)
    if (
        row["project_id"] != project_id
        or row["scope_id"] != condition_ref.scope_id
        or type(row["generation"]) is not int
        or row["generation"] != condition_ref.generation
        or type(row["event_seq"]) is not int
        or row["event_seq"] > maximum_event_seq
    ):
        raise _invalid_receipt()
    _, origin = _load_event(conn, project_id, row["event_seq"], replay=True)
    if condition_ref.generation == 1:
        if (
            not isinstance(origin, BindConditionEventPayload)
            or origin.condition_ref != condition_ref
            or origin.new_scope_label != row["scope_label"]
        ):
            raise _invalid_receipt()
    elif (
        not isinstance(origin, AdvanceConditionEventPayload)
        or origin.condition_ref != condition_ref
        or origin.scope_label != row["scope_label"]
    ):
        raise _invalid_receipt()
    return row


def _prior_assertion(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    fact_id: str,
    expected_event_seq: int | None,
    before_event_seq: int,
) -> tuple[dict[str, Any] | None, ConditionRef | None]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions "
        "WHERE project_id = ? AND fact_id = ? AND event_seq < ? "
        "ORDER BY event_seq DESC LIMIT 1",
        (project_id, fact_id, before_event_seq),
    ).fetchone()
    if expected_event_seq is None:
        if stored is not None:
            raise _invalid_receipt()
        return None, None
    if stored is None:
        raise _invalid_receipt()
    latest = _decode_assertion_row(stored)
    if (
        latest["project_id"] != project_id
        or latest["fact_id"] != fact_id
        or type(latest["event_seq"]) is not int
        or latest["event_seq"] != expected_event_seq
    ):
        raise _invalid_receipt()
    _, origin = _load_event(conn, project_id, expected_event_seq, replay=True)
    if latest["scope_id"] is None and latest["generation"] is None:
        if not isinstance(origin, RetractConditionEventPayload) or origin.fact_id != fact_id:
            raise _invalid_receipt()
        return latest, None
    try:
        ref = ConditionRef(scope_id=latest["scope_id"], generation=latest["generation"])
    except ValidationError as exc:
        raise _invalid_receipt() from exc
    if (
        not isinstance(origin, BindConditionEventPayload)
        or origin.fact_id != fact_id
        or origin.condition_ref != ref
    ):
        raise _invalid_receipt()
    _version_row(
        conn,
        project_id=project_id,
        condition_ref=ref,
        maximum_event_seq=expected_event_seq,
    )
    return latest, ref


def _assert_replay_rows(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    command: Any,
    result: Any,
    payload: Any,
) -> None:
    stored_assertion = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions WHERE project_id = ? AND event_seq = ?",
        (project_id, result.event_seq),
    ).fetchone()
    assertion = (
        None if stored_assertion is None else _decode_assertion_row(stored_assertion)
    )
    stored_version = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions WHERE project_id = ? AND event_seq = ?",
        (project_id, result.event_seq),
    ).fetchone()
    version = None if stored_version is None else _decode_version_row(stored_version)

    if isinstance(result, (ConflictCandidateResult, ConfirmConflictResult, SupersedesResult)):
        if assertion is not None or version is not None:
            raise _invalid_receipt()
        try:
            history = _load_relation_history(
                conn, project_id, through_event_seq=result.event_seq
            )
        except (_RelationHistoryLimit, KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            raise _invalid_receipt() from exc
        if not history.views or history.views[-1].audit.event_seq != result.event_seq:
            raise _invalid_receipt()
        return
    _load_evidence_commitments(
        conn, project_id, through_event_seq=result.event_seq
    )
    if isinstance(result, BindConditionResult):
        expected_assertion = (
            project_id,
            result.fact_id,
            result.event_seq,
            result.condition_ref.scope_id,
            result.condition_ref.generation,
        )
        if assertion is None or tuple(assertion.values()) != expected_assertion:
            raise _invalid_receipt()
        if result.assertion_event_seq != result.event_seq:
            raise _invalid_receipt()
        _, previous_ref = _prior_assertion(
            conn,
            project_id=project_id,
            fact_id=result.fact_id,
            expected_event_seq=command.expected_assertion_event_seq,
            before_event_seq=result.event_seq,
        )
        if (
            payload.expected_assertion_event_seq != command.expected_assertion_event_seq
            or payload.previous_ref != previous_ref
        ):
            raise _invalid_receipt()
        if result.scope_created:
            expected_version = (
                project_id,
                result.condition_ref.scope_id,
                1,
                payload.new_scope_label,
                result.event_seq,
            )
            if (
                result.condition_ref.generation != 1
                or payload.new_scope_label is None
                or version is None
                or tuple(version.values()) != expected_version
            ):
                raise _invalid_receipt()
        else:
            if version is not None or payload.new_scope_label is not None:
                raise _invalid_receipt()
            _version_row(
                conn,
                project_id=project_id,
                condition_ref=result.condition_ref,
                maximum_event_seq=result.event_seq - 1,
            )
    elif isinstance(result, AdvanceConditionResult):
        expected_version = (
            project_id,
            result.condition_ref.scope_id,
            result.condition_ref.generation,
            payload.scope_label,
            result.event_seq,
        )
        if (
            assertion is not None
            or version is None
            or tuple(version.values()) != expected_version
        ):
            raise _invalid_receipt()
        if (
            result.previous_ref.scope_id != result.condition_ref.scope_id
            or result.condition_ref.generation != result.previous_ref.generation + 1
        ):
            raise _invalid_receipt()
        predecessor = _version_row(
            conn,
            project_id=project_id,
            condition_ref=result.previous_ref,
            maximum_event_seq=result.event_seq - 1,
        )
        if predecessor["scope_label"] != payload.scope_label:
            raise _invalid_receipt()
    elif isinstance(result, RetractConditionResult):
        expected_assertion = (project_id, result.fact_id, result.event_seq, None, None)
        if (
            version is not None
            or assertion is None
            or tuple(assertion.values()) != expected_assertion
        ):
            raise _invalid_receipt()
        if result.assertion_event_seq != result.event_seq:
            raise _invalid_receipt()
        _, previous_ref = _prior_assertion(
            conn,
            project_id=project_id,
            fact_id=result.fact_id,
            expected_event_seq=command.expected_assertion_event_seq,
            before_event_seq=result.event_seq,
        )
        if (
            previous_ref is None
            or payload.expected_assertion_event_seq != command.expected_assertion_event_seq
            or payload.previous_ref != previous_ref
        ):
            raise _invalid_receipt()
    else:  # pragma: no cover - discriminated adapter closes this branch
        raise _invalid_receipt()


def _validate_replay(
    conn: sqlite3.Connection,
    *,
    receipt: Any,
    project_id: str,
    command: Any,
    actor_id: str,
    submission_key: str,
    request_hash: str,
    path: str,
) -> tuple[Any, dict[str, int]]:
    try:
        if (
            receipt.scope_key != f"project:{project_id}"
            or receipt.project_id != project_id
            or receipt.actor_id != actor_id
            or receipt.submission_key != submission_key
            or receipt.request_hash != request_hash
            or receipt.method != "POST"
            or receipt.path != path
            or receipt.execution_id is not None
            or receipt.status_code != 200
        ):
            raise _invalid_receipt()
        result = _RESULT_ADAPTER.validate_python(receipt.response_body, strict=True)
        metadata = _metadata(receipt.response_meta)
        if result.project_id != project_id or result.event_seq != metadata["event_seq"]:
            raise _invalid_receipt()
        event, payload = _load_event(conn, project_id, result.event_seq, replay=True)
        if (
            metadata
            != {
                "knowledge_revision": payload.knowledge_revision,
                "planning_revision": payload.planning_revision,
                "event_seq": payload.event_seq,
            }
            or event["actor_id"] != actor_id
            or event["created_at"] != receipt.created_at
            or payload.command != command.command
            or payload.reason != command.reason
            or payload.request_hash != request_hash
            or payload.submission_key_sha256
            != hashlib.sha256(submission_key.encode("utf-8")).hexdigest()
        ):
            raise _invalid_receipt()

        if isinstance(command, BindConditionCommand):
            if (
                not isinstance(result, BindConditionResult)
                or not isinstance(payload, BindConditionEventPayload)
                or result.fact_id != command.fact_id
                or payload.fact_id != command.fact_id
                or payload.expected_assertion_event_seq
                != command.expected_assertion_event_seq
                or payload.condition_ref != result.condition_ref
                or payload.new_scope_label != command.new_scope_label
            ):
                raise _invalid_receipt()
            if command.condition_ref is not None and result.condition_ref != command.condition_ref:
                raise _invalid_receipt()
            if result.scope_created != (command.new_scope_label is not None):
                raise _invalid_receipt()
        elif isinstance(command, AdvanceConditionCommand):
            if (
                not isinstance(result, AdvanceConditionResult)
                or not isinstance(payload, AdvanceConditionEventPayload)
                or result.previous_ref.scope_id != command.scope_id
                or result.previous_ref.generation != command.expected_generation
                or payload.previous_ref != result.previous_ref
                or payload.condition_ref != result.condition_ref
            ):
                raise _invalid_receipt()
        elif isinstance(command, RetractConditionCommand):
            if (
                not isinstance(result, RetractConditionResult)
                or not isinstance(payload, RetractConditionEventPayload)
                or result.fact_id != command.fact_id
                or payload.fact_id != command.fact_id
                or payload.expected_assertion_event_seq
                != command.expected_assertion_event_seq
                or payload.previous_ref != result.previous_ref
            ):
                raise _invalid_receipt()
        elif isinstance(command, ConflictCandidateCommand):
            if (
                not isinstance(result, ConflictCandidateResult)
                or not isinstance(payload, ConflictCandidateEventPayload)
                or result.fact_ids != command.fact_ids
                or payload.fact_ids != command.fact_ids
                or result.evidence_ref != command.evidence_ref
                or payload.evidence_ref != command.evidence_ref
                or payload.expected_project_epoch != command.expected_project_epoch
            ):
                raise _invalid_receipt()
        elif isinstance(command, ConfirmConflictCommand):
            if (
                not isinstance(result, ConfirmConflictResult)
                or not isinstance(payload, ConfirmConflictEventPayload)
                or result.fact_ids != command.fact_ids
                or payload.fact_ids != command.fact_ids
                or result.evidence_ref != command.evidence_ref
                or payload.evidence_ref != command.evidence_ref
                or result.candidate_event_seq != command.candidate_event_seq
                or payload.candidate_event_seq != command.candidate_event_seq
                or payload.expected_project_epoch != command.expected_project_epoch
            ):
                raise _invalid_receipt()
        elif isinstance(command, SupersedesCommand):
            if (
                not isinstance(result, SupersedesResult)
                or not isinstance(payload, SupersedesEventPayload)
                or result.replaced_fact_id != command.replaced_fact_id
                or payload.replaced_fact_id != command.replaced_fact_id
                or result.replacement_fact_id != command.replacement_fact_id
                or payload.replacement_fact_id != command.replacement_fact_id
                or result.evidence_ref != command.evidence_ref
                or payload.evidence_ref != command.evidence_ref
                or payload.expected_project_epoch != command.expected_project_epoch
            ):
                raise _invalid_receipt()
        else:  # pragma: no cover - request discriminator closes this branch
            raise _invalid_receipt()
        _assert_replay_rows(
            conn,
            project_id=project_id,
            command=command,
            result=result,
            payload=payload,
        )
        return result, metadata
    except HTTPException:
        raise
    except (RecursionError, TypeError, ValueError, ValidationError) as exc:
        raise _invalid_receipt() from exc


def _latest_assertion(
    conn: sqlite3.Connection, project_id: str, fact_id: str
) -> dict[str, Any] | None:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(fact_id) AS fact_id_type, CAST(fact_id AS BLOB) AS fact_id_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes "
        "FROM fact_condition_assertions WHERE project_id = ? AND fact_id = ?",
        (project_id, fact_id),
    ).fetchall()
    try:
        rows = [_decode_assertion_row(row) for row in stored]
        if any(
            row["project_id"] != project_id
            or row["fact_id"] != fact_id
            or not 1 <= row["event_seq"] <= _IJSON_MAX_INTEGER
            or ((row["scope_id"] is None) != (row["generation"] is None))
            for row in rows
        ):
            raise ValueError("invalid Fact assertion history")
        for row in rows:
            if row["scope_id"] is not None:
                ConditionRef(scope_id=row["scope_id"], generation=row["generation"])
        return max(rows, key=lambda row: row["event_seq"], default=None)
    except HTTPException as exc:
        raise _invalid_projection() from exc
    except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _invalid_projection() from exc


def _scope_versions(
    conn: sqlite3.Connection, project_id: str, scope_id: str
) -> list[dict[str, Any]]:
    stored = conn.execute(
        "SELECT "
        "typeof(project_id) AS project_id_type, CAST(project_id AS BLOB) AS project_id_bytes, "
        "typeof(scope_id) AS scope_id_type, CAST(scope_id AS BLOB) AS scope_id_bytes, "
        "typeof(generation) AS generation_type, CAST(generation AS BLOB) AS generation_bytes, "
        "typeof(scope_label) AS scope_label_type, CAST(scope_label AS BLOB) AS scope_label_bytes, "
        "typeof(event_seq) AS event_seq_type, CAST(event_seq AS BLOB) AS event_seq_bytes "
        "FROM evidence_condition_versions WHERE project_id = ? AND scope_id = ?",
        (project_id, scope_id),
    ).fetchall()
    try:
        rows = [_decode_version_row(row) for row in stored]
        for row in rows:
            label = row["scope_label"]
            if not label.strip() or len(label.encode("utf-8")) > 256:
                raise ValueError("invalid condition scope label")
            ref = ConditionRef(scope_id=row["scope_id"], generation=row["generation"])
            if (
                row["project_id"] != project_id
                or ref.scope_id != scope_id
                or not 1 <= row["event_seq"] <= _IJSON_MAX_INTEGER
            ):
                raise ValueError("invalid condition version history")
        if len({row["generation"] for row in rows}) != len(rows):
            raise ValueError("duplicate condition generation")
        return rows
    except HTTPException as exc:
        raise _invalid_projection() from exc
    except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
        raise _invalid_projection() from exc


def command_evidence(
    *,
    project_id: str,
    command: EvidenceCommand,
    actor_id: str,
    submission_key: str,
) -> tuple[EvidenceCommandResult, dict[str, int], bool]:
    path = f"/projects/{project_id}/evidence/commands"
    try:
        request_hash = canonical_request_hash(
            method="POST",
            path=path,
            body=command.model_dump(mode="json"),
            identity=None,
            expected_planning_revision=None,
            expected_project_epoch=command.expected_project_epoch,
        )
    except rfc8785.CanonicalizationError as exc:
        raise HTTPException(422, "Request cannot be canonicalized") from exc

    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        try:
            _prevalidate_evidence_receipt_storage(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
            )
            receipt = load_receipt(
                conn,
                scope_key=f"project:{project_id}",
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                strict_stored_json=True,
            )
        except IdempotencyConflict as exc:
            raise _conflict("IDEMPOTENCY_CONFLICT", str(exc)) from exc
        except (
            RecursionError,
            TypeError,
            UnicodeError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            raise _invalid_receipt() from exc

        if receipt is not None:
            result, metadata = _validate_replay(
                conn,
                receipt=receipt,
                project_id=project_id,
                command=command,
                actor_id=actor_id,
                submission_key=submission_key,
                request_hash=request_hash,
                path=path,
            )
            return result, metadata, True

        try:
            relation_history = _load_relation_history(
                conn, project_id, load_commitments=True
            )
        except _RelationHistoryLimit as exc:
            raise _conflict(
                "EVIDENCE_RELATION_LIMIT", "Evidence relation history exceeds its limit"
            ) from exc
        except _EvidenceCommitmentError as exc:
            raise _invalid_receipt() from exc
        except (KeyError, TypeError, UnicodeError, ValueError, ValidationError) as exc:
            raise _conflict(
                "INVALID_EVIDENCE_HISTORY", "Stored evidence history cannot be extended safely"
            ) from exc
        key_digest = hashlib.sha256(submission_key.encode("utf-8")).hexdigest()
        if (actor_id, key_digest) in relation_history.commitment_prefix.commitments:
            raise _invalid_receipt()
        if (
            isinstance(
                command,
                (ConflictCandidateCommand, ConfirmConflictCommand, SupersedesCommand),
            )
            and len(relation_history.sequence) >= MAX_EVIDENCE_RELATION_EVENTS
        ):
            raise _conflict(
                "EVIDENCE_RELATION_LIMIT", "Evidence relation history reached its limit"
            )

        project = conn.execute(
            "SELECT protocol_mode, status, project_epoch, knowledge_revision, "
            "planning_revision, event_seq FROM projects WHERE id = ?",
            (project_id,),
        ).fetchone()
        if project is None:
            raise HTTPException(404, "Project not found")
        if project["protocol_mode"] != "strict_v1":
            raise _conflict("LEGACY_PROJECT", "Legacy projects require an explicit strict_v1 upgrade")
        if project["status"] not in {"active", "stopped", "completed"}:
            raise HTTPException(403, f"Project is {project['status']}")
        if project["project_epoch"] != command.expected_project_epoch:
            raise _conflict("PROJECT_EPOCH_CONFLICT", "Project epoch is stale")
        if any(
            type(project[name]) is not int or not 0 <= project[name] < _IJSON_MAX_INTEGER
            for name in ("knowledge_revision", "planning_revision", "event_seq")
        ):
            raise _conflict("REVISION_LIMIT", "Project revision cannot be advanced")
        committed_metadata = {
            "knowledge_revision": project["knowledge_revision"] + 1,
            "planning_revision": project["planning_revision"] + 1,
            "event_seq": project["event_seq"] + 1,
        }
        try:
            prospective_prefix = relation_history.commitment_prefix.extended(
                actor_id=actor_id,
                submission_key_sha256=key_digest,
                event_seq=committed_metadata["event_seq"],
                knowledge_revision=committed_metadata["knowledge_revision"],
                planning_revision=committed_metadata["planning_revision"],
            )
        except _EvidenceRevisionError as exc:
            raise _conflict(
                "INVALID_EVIDENCE_HISTORY",
                "Stored evidence history cannot be extended safely",
            ) from exc

        scope_created = False
        label: str | None = None
        previous_ref: ConditionRef | None = None
        condition_ref: ConditionRef | None = None
        fact_id: str | None = None

        if isinstance(command, BindConditionCommand):
            fact_id = command.fact_id
            if conn.execute(
                "SELECT 1 FROM facts WHERE id = ? AND project_id = ?",
                (fact_id, project_id),
            ).fetchone() is None:
                raise HTTPException(404, "Fact not found")
            latest = _latest_assertion(conn, project_id, fact_id)
            latest_seq = None if latest is None else latest["event_seq"]
            if latest_seq != command.expected_assertion_event_seq:
                raise _conflict("ASSERTION_CONFLICT", "Fact condition assertion is stale")
            if latest is not None and latest["scope_id"] is not None:
                previous_ref = ConditionRef(
                    scope_id=latest["scope_id"], generation=latest["generation"]
                )
            if command.new_scope_label is not None:
                condition_ref = ConditionRef(scope_id=f"ecs_{uuid.uuid4().hex}", generation=1)
                label = command.new_scope_label
                scope_created = True
            else:
                assert command.condition_ref is not None
                versions = _scope_versions(
                    conn, project_id, command.condition_ref.scope_id
                )
                version = next(
                    (
                        row for row in versions
                        if row["generation"] == command.condition_ref.generation
                    ),
                    None,
                )
                if version is None:
                    raise HTTPException(404, "Evidence condition version not found")
                condition_ref = command.condition_ref
            if (
                latest is not None
                and latest["scope_id"] == condition_ref.scope_id
                and latest["generation"] == condition_ref.generation
            ):
                raise _conflict("NO_CHANGE", "Fact is already bound to this condition version")
            payload = BindConditionEventPayload(
                command="bind",
                fact_id=fact_id,
                expected_assertion_event_seq=command.expected_assertion_event_seq,
                previous_ref=previous_ref,
                condition_ref=condition_ref,
                new_scope_label=label,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["bind"]
        elif isinstance(command, AdvanceConditionCommand):
            versions = _scope_versions(conn, project_id, command.scope_id)
            if not versions:
                raise HTTPException(404, "Evidence condition scope not found")
            head = max(versions, key=lambda row: row["generation"])
            if head["generation"] != command.expected_generation:
                raise _conflict("GENERATION_CONFLICT", "Evidence condition generation is stale")
            if command.expected_generation >= _IJSON_MAX_INTEGER:
                raise _conflict("GENERATION_LIMIT", "Evidence condition generation cannot be advanced")
            previous_ref = ConditionRef(
                scope_id=command.scope_id, generation=command.expected_generation
            )
            condition_ref = ConditionRef(
                scope_id=command.scope_id, generation=command.expected_generation + 1
            )
            label = head["scope_label"]
            payload = AdvanceConditionEventPayload(
                command="advance",
                previous_ref=previous_ref,
                condition_ref=condition_ref,
                scope_label=label,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["advance"]
        elif isinstance(command, RetractConditionCommand):
            fact_id = command.fact_id
            if conn.execute(
                "SELECT 1 FROM facts WHERE id = ? AND project_id = ?",
                (fact_id, project_id),
            ).fetchone() is None:
                raise HTTPException(404, "Fact not found")
            latest = _latest_assertion(conn, project_id, fact_id)
            if latest is None or latest["event_seq"] != command.expected_assertion_event_seq:
                raise _conflict("ASSERTION_CONFLICT", "Fact condition assertion is stale")
            if latest["scope_id"] is None or latest["generation"] is None:
                raise _conflict("NO_CHANGE", "Fact condition is already retracted")
            previous_ref = ConditionRef(
                scope_id=latest["scope_id"], generation=latest["generation"]
            )
            payload = RetractConditionEventPayload(
                command="retract",
                fact_id=fact_id,
                expected_assertion_event_seq=command.expected_assertion_event_seq,
                previous_ref=previous_ref,
                reason=command.reason,
                request_hash=request_hash,
                submission_key_sha256=hashlib.sha256(submission_key.encode("utf-8")).hexdigest(),
                **committed_metadata,
            )
            event_type = _EVENT_TYPES["retract"]
        elif isinstance(command, (ConflictCandidateCommand, ConfirmConflictCommand, SupersedesCommand)):
            if isinstance(command, (ConflictCandidateCommand, ConfirmConflictCommand)):
                endpoints = command.fact_ids
            else:
                endpoints = [command.replaced_fact_id, command.replacement_fact_id]
            if any(
                conn.execute(
                    "SELECT 1 FROM facts WHERE project_id = ? AND id = ?",
                    (project_id, endpoint),
                ).fetchone() is None
                for endpoint in endpoints
            ) or not _relation_ref_exists(conn, project_id, command.evidence_ref):
                raise HTTPException(404, "Evidence relation reference not found")

            if isinstance(command, (ConflictCandidateCommand, ConfirmConflictCommand)):
                prospective = NormalizedEvidenceRelation(
                    command=command.command,
                    event_seq=committed_metadata["event_seq"],
                    fact_ids=tuple(command.fact_ids),
                    candidate_event_seq=(
                        command.candidate_event_seq
                        if isinstance(command, ConfirmConflictCommand)
                        else None
                    ),
                )
            else:
                prospective = NormalizedEvidenceRelation(
                    command="supersedes",
                    event_seq=committed_metadata["event_seq"],
                    fact_ids=(command.replaced_fact_id, command.replacement_fact_id),
                )
            reduced = _reduce_evidence_relation_sequence(
                relation_history.sequence + (prospective,)
            )
            if isinstance(reduced, RelationSequenceError):
                if reduced.code == "RELATION_EXISTS":
                    message = {
                        "conflict_candidate": "Conflict relation already exists",
                        "confirm_conflict": "Conflict confirmation already exists",
                        "supersedes": "Supersession relation already exists",
                    }[command.command]
                    raise _conflict("RELATION_EXISTS", message)
                if reduced.code == "RELATION_PREDECESSOR_CONFLICT":
                    raise _conflict(
                        "RELATION_PREDECESSOR_CONFLICT",
                        "Conflict candidate predecessor does not match",
                    )
                if reduced.code == "SUPERSESSION_CONFLICT":
                    raise _conflict(
                        "SUPERSESSION_CONFLICT", "Fact already has an outgoing replacement"
                    )
                if reduced.code == "SUPERSESSION_CYCLE":
                    raise _conflict(
                        "SUPERSESSION_CYCLE", "Supersession would create a cycle"
                    )
                raise _conflict(
                    "INVALID_EVIDENCE_HISTORY",
                    "Stored evidence history cannot be extended safely",
                )

            if isinstance(command, ConflictCandidateCommand):
                payload = ConflictCandidateEventPayload(
                    command="conflict_candidate",
                    fact_ids=command.fact_ids,
                    evidence_ref=command.evidence_ref,
                    authority="operator_report",
                    expected_project_epoch=command.expected_project_epoch,
                    reason=command.reason,
                    request_hash=request_hash,
                    submission_key_sha256=key_digest,
                    **committed_metadata,
                )
            elif isinstance(command, ConfirmConflictCommand):
                payload = ConfirmConflictEventPayload(
                    command="confirm_conflict",
                    fact_ids=command.fact_ids,
                    candidate_event_seq=command.candidate_event_seq,
                    evidence_ref=command.evidence_ref,
                    authority="operator_confirmation",
                    expected_project_epoch=command.expected_project_epoch,
                    reason=command.reason,
                    request_hash=request_hash,
                    submission_key_sha256=key_digest,
                    **committed_metadata,
                )
            else:
                old = command.replaced_fact_id
                new = command.replacement_fact_id
                payload = SupersedesEventPayload(
                    command="supersedes",
                    replaced_fact_id=old,
                    replacement_fact_id=new,
                    evidence_ref=command.evidence_ref,
                    authority="operator_correction",
                    expected_project_epoch=command.expected_project_epoch,
                    reason=command.reason,
                    request_hash=request_hash,
                    submission_key_sha256=key_digest,
                    **committed_metadata,
                )
            event_type = _EVENT_TYPES[command.command]
        else:  # pragma: no cover - request discriminator closes this branch
            raise HTTPException(422, "Unsupported evidence command")

        revisions = record_planning_change(
            conn,
            project_id,
            event_type,
            actor_id,
            payload.model_dump(mode="json"),
            increment_knowledge=True,
        )
        event_seq = revisions["event_seq"]
        if revisions != committed_metadata:
            raise RuntimeError("evidence event revisions do not match the committed payload")

        if isinstance(command, BindConditionCommand):
            assert condition_ref is not None and fact_id is not None
            if scope_created:
                conn.execute(
                    "INSERT INTO evidence_condition_versions "
                    "(project_id, scope_id, generation, scope_label, event_seq) VALUES (?, ?, ?, ?, ?)",
                    (project_id, condition_ref.scope_id, condition_ref.generation, label, event_seq),
                )
            conn.execute(
                "INSERT INTO fact_condition_assertions "
                "(project_id, fact_id, event_seq, scope_id, generation) VALUES (?, ?, ?, ?, ?)",
                (project_id, fact_id, event_seq, condition_ref.scope_id, condition_ref.generation),
            )
            result: Any = BindConditionResult(
                command="bind",
                project_id=project_id,
                event_seq=event_seq,
                fact_id=fact_id,
                condition_ref=condition_ref,
                scope_created=scope_created,
                assertion_event_seq=event_seq,
            )
        elif isinstance(command, AdvanceConditionCommand):
            assert condition_ref is not None and previous_ref is not None and label is not None
            conn.execute(
                "INSERT INTO evidence_condition_versions "
                "(project_id, scope_id, generation, scope_label, event_seq) VALUES (?, ?, ?, ?, ?)",
                (project_id, condition_ref.scope_id, condition_ref.generation, label, event_seq),
            )
            result = AdvanceConditionResult(
                command="advance",
                project_id=project_id,
                event_seq=event_seq,
                previous_ref=previous_ref,
                condition_ref=condition_ref,
            )
        elif isinstance(command, RetractConditionCommand):
            assert previous_ref is not None and fact_id is not None
            conn.execute(
                "INSERT INTO fact_condition_assertions "
                "(project_id, fact_id, event_seq, scope_id, generation) VALUES (?, ?, ?, NULL, NULL)",
                (project_id, fact_id, event_seq),
            )
            result = RetractConditionResult(
                command="retract",
                project_id=project_id,
                event_seq=event_seq,
                fact_id=fact_id,
                previous_ref=previous_ref,
                assertion_event_seq=event_seq,
            )
        elif isinstance(command, ConflictCandidateCommand):
            result = ConflictCandidateResult(
                command="conflict_candidate",
                project_id=project_id,
                event_seq=event_seq,
                fact_ids=command.fact_ids,
                evidence_ref=command.evidence_ref,
            )
        elif isinstance(command, ConfirmConflictCommand):
            result = ConfirmConflictResult(
                command="confirm_conflict",
                project_id=project_id,
                event_seq=event_seq,
                fact_ids=command.fact_ids,
                evidence_ref=command.evidence_ref,
                candidate_event_seq=command.candidate_event_seq,
            )
        else:
            assert isinstance(command, SupersedesCommand)
            result = SupersedesResult(
                command="supersedes",
                project_id=project_id,
                event_seq=event_seq,
                replaced_fact_id=command.replaced_fact_id,
                replacement_fact_id=command.replacement_fact_id,
                evidence_ref=command.evidence_ref,
            )

        if (
            isinstance(
                command,
                (ConflictCandidateCommand, ConfirmConflictCommand, SupersedesCommand),
            )
            or relation_history.views
        ):
            from cairn.server.automation import build_decision_snapshot

            staged_project = conn.execute(
                "SELECT * FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if staged_project is None:
                raise RuntimeError("project disappeared during evidence command")
            build_decision_snapshot(
                conn,
                staged_project,
                evidence_commitment_prefix=prospective_prefix,
            )

        event = conn.execute(
            "SELECT created_at FROM events WHERE project_id = ? AND event_seq = ?",
            (project_id, event_seq),
        ).fetchone()
        if event is None:
            raise RuntimeError("evidence event was not recorded")
        metadata = {
            "knowledge_revision": revisions["knowledge_revision"],
            "planning_revision": revisions["planning_revision"],
            "event_seq": event_seq,
        }
        record_receipt(
            conn,
            scope_key=f"project:{project_id}",
            project_id=project_id,
            actor_id=actor_id,
            submission_key=submission_key,
            request_hash=request_hash,
            method="POST",
            path=path,
            execution_id=None,
            status_code=200,
            response_body=result.model_dump(mode="json"),
            response_meta=metadata,
            created_at=event["created_at"],
        )
        return result, metadata, False
