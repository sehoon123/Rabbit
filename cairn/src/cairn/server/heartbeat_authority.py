from __future__ import annotations

from dataclasses import dataclass
import hashlib
from typing import Any

import rfc8785

from cairn.server.commands import strict_json_loads

# This is internal execution storage, not a public result.  It deliberately uses
# an existing nullable execution column so the receipt authority format does not
# change the pinned schema migrations.
_HEARTBEAT_STORAGE_VERSION = 1
_MAX_HEARTBEAT_STORAGE_BYTES = 9 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class HeartbeatChainTip:
    chain_sha256: str
    created_at: str
    lease_expires_at: str


def _is_sha256(value: Any) -> bool:
    return (
        type(value) is str
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def decode_execution_heartbeat_storage(
    value: Any,
    *,
    allow_legacy_snapshot: bool,
) -> tuple[bytes | None, HeartbeatChainTip | None]:
    """Decode the exact canonical internal snapshot/heartbeat envelope.

    Decision executions historically store the frozen Project snapshot directly
    in ``input_snapshot_json``.  That legacy shape remains readable until the
    first heartbeat, when the same snapshot is wrapped with the receipt-chain
    tip.  Execute executions have no snapshot and use a null member.
    """
    if value is None:
        return None, None
    if type(value) is not str:
        raise ValueError("execution heartbeat storage is not text")
    raw = value.encode("utf-8")
    if len(raw) > _MAX_HEARTBEAT_STORAGE_BYTES:
        raise ValueError("execution heartbeat storage exceeds its bound")
    decoded = strict_json_loads(value)
    if type(decoded) is not dict:
        raise ValueError("execution heartbeat storage has the wrong shape")
    if set(decoded) != {"heartbeat_chain", "snapshot", "version"}:
        if allow_legacy_snapshot:
            return raw, None
        raise ValueError("execution heartbeat storage has the wrong shape")
    if decoded["version"] != _HEARTBEAT_STORAGE_VERSION:
        raise ValueError("execution heartbeat storage has an unknown version")
    chain = decoded["heartbeat_chain"]
    if (
        type(chain) is not dict
        or set(chain) != {"chain_sha256", "created_at", "lease_expires_at", "version"}
        or chain.get("version") != _HEARTBEAT_STORAGE_VERSION
        or not _is_sha256(chain.get("chain_sha256"))
        or type(chain.get("created_at")) is not str
        or type(chain.get("lease_expires_at")) is not str
    ):
        raise ValueError("execution heartbeat chain tip has the wrong shape")
    try:
        canonical = rfc8785.dumps(decoded)
    except rfc8785.CanonicalizationError as exc:
        raise ValueError("execution heartbeat storage is not canonicalizable") from exc
    if canonical != raw:
        raise ValueError("execution heartbeat storage is not canonical")
    snapshot = decoded["snapshot"]
    snapshot_bytes = None if snapshot is None else rfc8785.dumps(snapshot)
    return snapshot_bytes, HeartbeatChainTip(
        chain_sha256=chain["chain_sha256"],
        created_at=chain["created_at"],
        lease_expires_at=chain["lease_expires_at"],
    )


def encode_execution_heartbeat_storage(
    *,
    snapshot_bytes: bytes | None,
    tip: HeartbeatChainTip,
) -> str:
    snapshot: Any = None
    if snapshot_bytes is not None:
        snapshot = strict_json_loads(snapshot_bytes.decode("utf-8"))
    payload = {
        "heartbeat_chain": {
            "chain_sha256": tip.chain_sha256,
            "created_at": tip.created_at,
            "lease_expires_at": tip.lease_expires_at,
            "version": _HEARTBEAT_STORAGE_VERSION,
        },
        "snapshot": snapshot,
        "version": _HEARTBEAT_STORAGE_VERSION,
    }
    try:
        encoded = rfc8785.dumps(payload)
    except rfc8785.CanonicalizationError as exc:
        raise ValueError("execution heartbeat storage cannot be canonicalized") from exc
    if len(encoded) > _MAX_HEARTBEAT_STORAGE_BYTES:
        raise ValueError("execution heartbeat storage exceeds its bound")
    return encoded.decode("utf-8")


def heartbeat_member_digest(member: dict[str, Any]) -> str:
    try:
        return hashlib.sha256(rfc8785.dumps(member)).hexdigest()
    except rfc8785.CanonicalizationError as exc:
        raise ValueError("heartbeat chain member cannot be canonicalized") from exc
