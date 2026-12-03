"""Validate one recorded or in-process mock reply against a frozen offline claim."""

from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import sqlite3
from typing import Literal

from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import DECISION_CONTEXT_FILENAME
from cairn.dispatcher.decision_review_sheet import decision_review_budget_material_sha256
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.shadow_decide import (
    SHADOW_POLICY, load_pinned_decide_prompt, parse_pinned_decide_output, render_shadow_decide_prompt,
)
from cairn.dispatcher.workers.adapters.mock import mock_shadow_decide_output
from cairn.server.commands import IdempotencyConflict, canonical_json_bytes, strict_json_loads
from cairn.server.shadow_review_store import (
    MAX_SHADOW_REPLY_UTF8_BYTES, ShadowReviewHistoryError, ShadowReviewRecord,
    _find_shadow_review_record, _write_shadow_review_record,
)


@dataclass(frozen=True, slots=True)
class ShadowReviewValidationFailure:
    basis_fingerprint: str
    code: Literal["invalid_review"] = field(default="invalid_review", init=False)


def _bounded_reply_bytes(reply: str | None) -> bytes | None:
    if type(reply) is not str or not 2 <= len(reply) <= MAX_SHADOW_REPLY_UTF8_BYTES:
        return None
    try:
        encoded = reply.encode("utf-8")
    except UnicodeError:
        return None
    return encoded if len(encoded) <= MAX_SHADOW_REPLY_UTF8_BYTES else None


def run_shadow_review(
    conn: sqlite3.Connection, *, snapshot_bytes: bytes, identity: DecisionIdentity, project_id: str,
    project_created_at: str, contract_bytes: bytes, reply: str | None = None, use_mock: bool = False,
    timed_out: bool = False, provider_failed: bool = False,
) -> ShadowReviewRecord | ShadowReviewValidationFailure:
    """Use the frozen v5 pin inside the caller's offline BEGIN IMMEDIATE.

    The caller supplies the trusted contract bytes. With use_mock, the only
    possible reply producer is the in-process pinned mock template. Otherwise
    reply is the already delivered raw text (None for no reply). No live worker,
    PlanDelta normalization, publication, referral, or retry is available here.
    """
    pin = derive_decision_context_pin(
        snapshot_bytes, identity, project_id=project_id, project_created_at=project_created_at, policy=SHADOW_POLICY,
    )
    frozen = pin.frozen
    review = frozen.review
    assert review is not None  # A selected-v5 pin requires the frozen review member.
    resources = review.resources
    if resources.max_steps < 1:
        raise ValueError("invalid pinned shadow step limit")
    if type(contract_bytes) is not bytes or not contract_bytes or sha256(contract_bytes).hexdigest() != resources.contract_sha256:
        raise ValueError("shadow contract differs from frozen resource digest")
    if use_mock and (resources.prompt_group != "mock" or reply is not None or timed_out or provider_failed):
        raise ValueError("shadow mock requires its pinned resource and no external reply")

    key = (project_id, project_created_at, identity.execution_id, frozen.reference.event_seq)
    existing = _find_shadow_review_record(conn, key)
    files = dict(pin.model_package().staged_files())
    prompt_pin = {
        "policy": resources.policy, "contract": resources.contract, "group": resources.prompt_group,
        "prompt_sha256": resources.prompt_sha256,
    }
    binding = {
        "basis": frozen.reference.model_dump(mode="json"), "resources": resources.model_dump(mode="json"),
        "context_sha256": pin.sha256,
    }
    if existing is not None:
        load_pinned_decide_prompt(**prompt_pin)
        stored_request = strict_json_loads(existing.request_json)
        if any(stored_request.get(name) != value for name, value in binding.items()):
            raise IdempotencyConflict("shadow review identity already binds a different frozen pin")
        if use_mock:
            reply = existing.untrusted_reply_utf8.decode("utf-8")
    else:
        prompt = render_shadow_decide_prompt(
            **prompt_pin, frozen=frozen, files=files, decision_context_ref=DECISION_CONTEXT_FILENAME,
            max_steps=resources.max_steps,
        )
        if use_mock:
            try:
                reply = mock_shadow_decide_output(prompt)
            except ValueError:
                reply = None

    raw = _bounded_reply_bytes(reply)
    if existing is not None and (timed_out or provider_failed or raw != existing.untrusted_reply_utf8):
        raise IdempotencyConflict("shadow review identity already binds a different reply")
    parsed = None
    if raw is not None:
        card_bindings = {candidate.card.card_ref: candidate.binding.model_dump(mode="json") for candidate in review.cards}
        try:
            parsed = parse_pinned_decide_output(
                reply, policy=resources.policy, contract=resources.contract, frozen=frozen,
                files=files, card_bindings=card_bindings, max_steps=resources.max_steps,
                timed_out=timed_out, provider_failed=provider_failed,
            )
        except ValueError:
            pass
    if parsed is None:
        if existing is not None:
            raise ShadowReviewHistoryError("committed shadow reply failed frozen validation")
        return ShadowReviewValidationFailure(decision_review_budget_material_sha256(frozen.detail, review))

    assert parsed.review is not None and raw is not None
    data = parsed.data or {}
    request_json = canonical_json_bytes(binding | {
        "disposition": parsed.kind,
        "review": parsed.review.model_dump(mode="json"),
        "checks": [
            {"goal_id": row["goal_id"], "source_fact_ids": row["from"], "check": row["check"]}
            for row in data.get("steps", [])
        ],
        "terminal_limitation": data if parsed.kind == "terminal_limitation" else None,
        "untrusted_reply_sha256": sha256(raw).hexdigest(),
    })
    if existing is not None:
        if existing.request_json != request_json:
            raise ShadowReviewHistoryError("committed shadow review differs from its frozen reply")
        return existing
    return _write_shadow_review_record(conn, key, request_json, raw)
