"""Server-side Librarian: lossless finding deduplication and lightweight evidence audit.

Reuses ``reporting.py``'s LLM provider plumbing without introducing any dispatcher
worker role, lease machinery, or mid-run interference. Raw ``findings`` rows are
never modified or deleted; curation results live in ``finding_curations`` and fold
into reports and vulnerability views losslessly.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

from fastapi import HTTPException

from cairn.server import db, reporting

LOG = logging.getLogger("cairn.server.librarian")

VALID_EVIDENCE_STATUSES: frozenset[str] = frozenset({
    "verified",
    "partial",
    "unverified",
    "contradicted",
})

_EVIDENCE_RANK: dict[str, int] = {
    "verified": 0,
    "partial": 1,
    "unverified": 2,
    "contradicted": 3,
}

_MAX_FIELD_CHARS = 1200
_MAX_PROMPT_CHARS = 48_000

_LOCKS_GUARD = threading.Lock()
_PROJECT_LOCKS: dict[str, threading.Lock] = {}

_LIBRARIAN_SYSTEM_PROMPT = """You are a senior security report librarian curating raw findings from an autonomous security assessment.
You work across all assessment domains (Web, API, Mobile, Network, Active Directory, Cloud, Binary, CTF).

Your two jobs in a single JSON response:
1. Semantic Deduplication:
   - Cluster ONLY findings that represent the SAME root cause on the SAME vulnerable component/endpoint/parameter/asset/service/AD-edge/binary-function.
   - NEVER merge findings with different endpoints or parameters, different hosts/services (unless genuinely one shared root cause), different AD ACL paths/principals, different binary bugs, or cause-vs-consequence stages of an attack chain (e.g., SSRF vs downstream internal RCE, XSS vs downstream SQLi). When uncertain, keep findings separate.
   - For each cluster, pick ONE canonical finding (`canonical_finding_id: null`) — always choose the member with the strongest direct verified proof, NEVER letting an unverified high-severity speculation override a confirmed finding. Set every duplicate member's `canonical_finding_id` to that canonical finding's `finding_id`.
2. Lightweight Evidence Audit:
   - Judge each finding's `evidence_status` strictly from the provided verbatim `description`, `verification`, `verification_detail`, linked `fact`, and `artifact_excerpts`:
     - "verified": direct observed target output/exchange proves the claimed vulnerability and impact.
     - "partial": real vulnerability signal observed, but full exploitability or claimed impact is not yet completely proven.
     - "unverified": speculative, indirect, third-party note, or lacks concrete observed target proof.
     - "contradicted": observed target output or linked fact refutes or shows mitigation of the claimed issue.
   - Write a concise 1-sentence `rationale` strictly in English explaining the evidence verdict and (if duplicate) why it folds into the canonical finding, regardless of the language of the input findings.
   - Preserve technical artifacts, URLs, paths, parameters, credentials, tokens, hashes, keys, flags, and commands verbatim (NEVER mask or redact).

Return ONE valid JSON object ONLY with exact schema:
{"items": [{"finding_id": "v001", "canonical_finding_id": null, "evidence_status": "verified", "rationale": "..."}]}
Include every input `finding_id` exactly once. Do not invent IDs."""


def _utcnow() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _project_lock(project_id: str) -> threading.Lock:
    with _LOCKS_GUARD:
        lock = _PROJECT_LOCKS.get(project_id)
        if lock is None:
            lock = threading.Lock()
            _PROJECT_LOCKS[project_id] = lock
        return lock


def _truncate(text: str | None, limit: int = _MAX_FIELD_CHARS) -> str:
    raw = (text or "").strip()
    if len(raw) <= limit:
        return raw
    return raw[:limit] + "... [truncated]"


def _raw_verification_rank(verification: str | None) -> int:
    val = (verification or "").strip().lower()
    if val.startswith(("confirmed", "verified")):
        return 0
    if val.startswith("partial"):
        return 1
    if not val or val.startswith("unverified"):
        return 2
    return 1


def _heuristic_evidence_status(finding: dict[str, Any], fact: dict[str, Any] | None) -> str:
    """Conservative fallback status when an active finding is omitted by the model."""
    ver = (finding.get("verification") or "").strip().lower()
    fact_kind = (fact.get("kind") or "").strip().lower() if fact else ""
    test_result = (fact.get("test_result") or "").strip().lower() if fact else ""
    if fact_kind == "negative_result" and test_result == "not_observed" and not ver.startswith(("confirmed", "verified")):
        return "contradicted"
    if ver.startswith(("confirmed", "verified")):
        return "verified"
    if ver.startswith("partial"):
        return "partial"
    return "unverified"


def _load_active_finding_cards(
    conn: sqlite3.Connection,
    project_id: str,
) -> tuple[dict[str, Any], list[dict[str, Any]], str]:
    project_row = conn.execute(
        "SELECT id, title, status, mode FROM projects WHERE id=?",
        (project_id,),
    ).fetchone()
    if project_row is None:
        raise HTTPException(404, "Project not found")
    project = dict(project_row)

    rows = conn.execute(
        "SELECT id FROM findings "
        "WHERE project_id=? AND COALESCE(review_status, 'confirmed') != 'ignored' "
        "ORDER BY created_at ASC, id ASC",
        (project_id,),
    ).fetchall()

    cards: list[dict[str, Any]] = []
    fp_entries: list[dict[str, Any]] = []
    for row in rows:
        ctx = reporting.load_finding_context(
            conn,
            project_id,
            row["id"],
            include_report_context=False,
            include_curated_duplicates=False,
        )
        f = ctx["finding"]
        fact = ctx["fact"]
        artifact_excerpts = [
            {
                "id": a["id"],
                "sha256": a["sha256"][:12],
                "excerpt": _truncate(a.get("text"), 800),
            }
            for a in ctx["artifacts"][:3]
            if a.get("text")
        ]
        cards.append({
            "finding_id": f["id"],
            "kind": f.get("kind") or "security_vulnerability",
            "severity": (f.get("severity") or "info").lower(),
            "title": f.get("title") or f["id"],
            "location": f.get("location") or "",
            "verification": f.get("verification") or "",
            "verification_detail": _truncate(f.get("verification_detail"), _MAX_FIELD_CHARS),
            "description": _truncate(ctx["expanded_finding_description"] or f.get("description"), _MAX_FIELD_CHARS),
            "fact_id": f.get("fact_id"),
            "fact_kind": (fact.get("kind") if fact else None),
            "fact_test_result": (fact.get("test_result") if fact else None),
            "fact_excerpt": _truncate(ctx["expanded_fact_description"], _MAX_FIELD_CHARS),
            "capabilities": [
                {"type": c.get("type"), "scope": c.get("scope")}
                for c in ctx["capabilities"][:6]
            ],
            "artifact_excerpts": artifact_excerpts,
            # Internal metadata for post-validation (stripped before LLM prompt).
            "_finding": f,
            "_fact": fact,
        })
        fp_entries.append({
            "id": f["id"],
            "evidence_fingerprint": ctx["evidence_fingerprint"],
        })

    fingerprint = hashlib.sha256(
        json.dumps({"project_id": project_id, "findings": fp_entries}, sort_keys=True).encode("utf-8")
    ).hexdigest()[:24]
    return project, cards, fingerprint


def _normalize_curation_items(
    raw_payload: dict[str, Any],
    cards: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Enforce hard structural invariants on Librarian LLM output.

    Guarantees:
    - Every active finding_id appears exactly once; unknown IDs are dropped.
    - ``canonical_finding_id`` references an active finding (or None for canonical).
    - Transitive chains (A -> B -> C) are flattened and cycles are deterministically broken.
    - Coupled severity/verification invariant: an unverified/contradicted member can
      never remain the canonical parent of a cluster containing a verified member.
    """
    card_by_id = {c["finding_id"]: c for c in cards}
    active_ids = set(card_by_id)

    raw_items = raw_payload.get("items")
    if not isinstance(raw_items, list):
        raise reporting.ReportModelError("Librarian response missing 'items' list", status_code=502)

    parsed: dict[str, dict[str, Any]] = {}
    for entry in raw_items:
        if not isinstance(entry, dict):
            continue
        fid = str(entry.get("finding_id") or "").strip()
        if fid not in active_ids or fid in parsed:
            continue
        raw_canon = entry.get("canonical_finding_id")
        canon = str(raw_canon).strip() if isinstance(raw_canon, str) and raw_canon.strip() else None
        if canon == fid or canon not in active_ids:
            canon = None

        raw_status = str(entry.get("evidence_status") or "").strip().lower()
        if raw_status not in VALID_EVIDENCE_STATUSES:
            raw_status = _heuristic_evidence_status(card_by_id[fid]["_finding"], card_by_id[fid]["_fact"])

        # Deterministic guard: an execution_error fact with unverified raw verification
        # cannot be stamped verified.
        fact = card_by_id[fid]["_fact"]
        raw_ver_rank = _raw_verification_rank(card_by_id[fid]["_finding"].get("verification"))
        if fact and (fact.get("kind") or "").lower() == "execution_error" and raw_ver_rank >= 2 and raw_status == "verified":
            raw_status = "unverified"

        rationale = " ".join(str(entry.get("rationale") or "").split())[:500]
        parsed[fid] = {
            "finding_id": fid,
            "canonical_finding_id": canon,
            "evidence_status": raw_status,
            "rationale": rationale,
        }

    if cards and not parsed:
        raise reporting.ReportModelError(
            "Librarian response matched no active findings", status_code=502
        )

    # Fill any omitted active findings deterministically so nothing is ever lost.
    for card in cards:
        fid = card["finding_id"]
        if fid not in parsed:
            parsed[fid] = {
                "finding_id": fid,
                "canonical_finding_id": None,
                "evidence_status": _heuristic_evidence_status(card["_finding"], card["_fact"]),
                "rationale": "",
            }

    def _member_strength(fid: str) -> tuple[int, int, int, str]:
        """Lower tuple sorts first (strongest verified representative wins)."""
        ev_rank = _EVIDENCE_RANK.get(parsed[fid]["evidence_status"], 2)
        raw_v = _raw_verification_rank(card_by_id[fid]["_finding"].get("verification"))
        sev_rank = reporting.SEVERITY_RANK.get(card_by_id[fid]["severity"], 9)
        # Verification strength ALWAYS outranks severity so an unverified critical
        # guess can never outrank a verified high finding.
        return (ev_rank, raw_v, sev_rank, fid)

    # Flatten chains and break any cycles deterministically.
    parent: dict[str, str | None] = {fid: item["canonical_finding_id"] for fid, item in parsed.items()}
    root_of: dict[str, str] = {}

    for fid in sorted(active_ids):
        if fid in root_of:
            continue
        path: list[str] = []
        seen_idx: dict[str, int] = {}
        cur: str | None = fid
        while cur is not None and cur not in root_of:
            if cur in seen_idx:
                cycle = path[seen_idx[cur]:]
                chosen = min(cycle, key=_member_strength)
                for node in path:
                    root_of[node] = chosen
                break
            seen_idx[cur] = len(path)
            path.append(cur)
            cur = parent.get(cur)
        else:
            resolved_root = root_of[cur] if cur is not None else path[-1]
            for node in path:
                root_of[node] = resolved_root

    # Enforce coupled severity/verification per cluster: if a cluster's current root
    # is unverified/contradicted while another cluster member is verified (or raw-confirmed),
    # promote the strongest verified member to canonical.
    clusters: dict[str, list[str]] = {}
    for fid, root in root_of.items():
        clusters.setdefault(root, []).append(fid)

    final_parent: dict[str, str | None] = {}
    for root, members in clusters.items():
        if len(members) == 1:
            final_parent[members[0]] = None
            continue
        root_ev = _EVIDENCE_RANK.get(parsed[root]["evidence_status"], 2)
        root_raw = _raw_verification_rank(card_by_id[root]["_finding"].get("verification"))
        best = min(members, key=_member_strength)
        best_ev = _EVIDENCE_RANK.get(parsed[best]["evidence_status"], 2)
        best_raw = _raw_verification_rank(card_by_id[best]["_finding"].get("verification"))
        # Promote if current root is weaker in verification tier than best member.
        chosen_root = best if (best_ev, best_raw) < (root_ev, root_raw) else root
        for m in members:
            final_parent[m] = None if m == chosen_root else chosen_root

    result: list[dict[str, Any]] = []
    for card in cards:
        fid = card["finding_id"]
        item = parsed[fid]
        result.append({
            "finding_id": fid,
            "canonical_finding_id": final_parent[fid],
            "evidence_status": item["evidence_status"],
            "rationale": item["rationale"],
        })
    return result


def _build_user_prompt(project: dict[str, Any], cards: list[dict[str, Any]]) -> str:
    lang_hint = "English (keep technical terms and raw artifacts verbatim)"

    count = max(1, len(cards))
    # Dynamically scale per-card excerpts so small projects retain rich detail while
    # large projects (30-150+ findings) stay compact and finish within LLM timeouts.
    per_card_budget = min(3600, max(180, (_MAX_PROMPT_CHARS - count * 450) // count))
    title_limit = 120 if count > 50 else 200
    location_limit = 100 if count > 50 else 200
    detail_limit = min(_MAX_FIELD_CHARS, max(90, per_card_budget * 35 // 100))
    desc_limit = min(_MAX_FIELD_CHARS, max(90, per_card_budget * 35 // 100))
    fact_limit = min(_MAX_FIELD_CHARS, per_card_budget * 15 // 100) if per_card_budget >= 700 else 0
    include_caps = per_card_budget >= 420
    if per_card_budget >= 1800:
        max_artifacts, art_limit = 2, min(600, per_card_budget * 15 // 100)
    elif per_card_budget >= 700:
        max_artifacts, art_limit = 1, min(300, per_card_budget * 15 // 100)
    else:
        max_artifacts, art_limit = 0, 0

    clean_cards: list[dict[str, Any]] = []
    for card in cards:
        item: dict[str, Any] = {
            "finding_id": card["finding_id"],
            "kind": card.get("kind") or "security_vulnerability",
            "severity": card.get("severity") or "info",
            "title": _truncate(card.get("title"), title_limit),
            "location": _truncate(card.get("location"), location_limit),
            "verification": _truncate(card.get("verification"), detail_limit),
        }
        ver_detail = _truncate(card.get("verification_detail"), detail_limit)
        if ver_detail:
            item["verification_detail"] = ver_detail
        desc = _truncate(card.get("description"), desc_limit)
        if desc:
            item["description"] = desc
        if card.get("fact_id"):
            item["fact_id"] = card["fact_id"]
        if card.get("fact_kind"):
            item["fact_kind"] = card["fact_kind"]
        if card.get("fact_test_result"):
            item["fact_test_result"] = card["fact_test_result"]
        if fact_limit > 0:
            fact_excerpt = _truncate(card.get("fact_excerpt"), fact_limit)
            if fact_excerpt and fact_excerpt != desc:
                item["fact_excerpt"] = fact_excerpt
        if include_caps:
            caps = card.get("capabilities") or []
            if caps:
                item["capabilities"] = caps[:4]
        if max_artifacts > 0:
            arts = [
                {
                    "id": a["id"],
                    "sha256": a["sha256"],
                    "excerpt": _truncate(a.get("excerpt"), art_limit),
                }
                for a in (card.get("artifact_excerpts") or [])[:max_artifacts]
                if a.get("excerpt")
            ]
            if arts:
                item["artifact_excerpts"] = arts
        clean_cards.append(item)

    project_card = {
        "id": project["id"],
        "title": _truncate(project.get("title") or project["id"], 200),
        "mode": project.get("mode"),
        "rationale_language": lang_hint,
    }
    prefix = (
        "Curate the following raw findings for deduplication and evidence grounding, "
        "writing every rationale strictly in English.\n"
        "Return strict JSON matching the schema in your instructions.\n\n"
    )

    def render(items: list[dict[str, Any]], project_fields: dict[str, Any]) -> str:
        return prefix + json.dumps(
            {"project": project_fields, "findings": items}, ensure_ascii=False, separators=(",", ":")
        )

    prompt = render(clean_cards, project_card)
    if len(prompt) <= _MAX_PROMPT_CHARS:
        return prompt

    identifiers = {"finding_id", "fact_id"}
    references = [{key: text for key, text in item.items() if key in identifiers} for item in clean_cards]
    compact_project = {"id": project["id"]}
    if len(render(references, compact_project)) > _MAX_PROMPT_CHARS:
        raise HTTPException(413, "Finding references exceed the report curation input limit")

    # Recheck the serialized size after clipping prose, never the IDs.
    prose = {"title", "location", "verification", "verification_detail", "description", "fact_excerpt"}
    optional = {"fact_excerpt", "artifact_excerpts", "capabilities"}
    for limit in (160, 80, 40, 20, 10, 5):
        compact_cards = [
            {
                key: value[:limit] if key in prose else value
                for key, value in item.items() if limit >= 80 or key not in optional
            }
            for item in clean_cards
        ]
        prompt = render(compact_cards, compact_project)
        if len(prompt) <= _MAX_PROMPT_CHARS:
            return prompt

    raise HTTPException(422, "Finding evidence cannot fit within the report curation input limit")


def _summarize_curation(
    project_id: str,
    items: list[dict[str, Any]],
    *,
    cached: bool,
    model: str | None,
    findings_fingerprint: str,
) -> dict[str, Any]:
    evidence_counts = {k: 0 for k in ("verified", "partial", "unverified", "contradicted")}
    canonical_count = 0
    duplicate_count = 0
    for item in items:
        if item.get("canonical_finding_id"):
            duplicate_count += 1
        else:
            canonical_count += 1
        st = item.get("evidence_status") or "unverified"
        if st in evidence_counts:
            evidence_counts[st] += 1
    return {
        "project_id": project_id,
        "cached": cached,
        "model": model,
        "findings_fingerprint": findings_fingerprint,
        "total_findings": len(items),
        "canonical_count": canonical_count,
        "duplicate_count": duplicate_count,
        "evidence_counts": evidence_counts,
        "items": items,
    }


def curate_project_findings(
    project_id: str,
    dispatch_config: dict[str, Any] | None = None,
    *,
    force: bool = False,
) -> dict[str, Any]:
    """Run (or return cached) Librarian deduplication + evidence audit for a project."""
    with db.get_conn() as conn:
        if conn.execute("SELECT 1 FROM projects WHERE id=?", (project_id,)).fetchone() is None:
            raise HTTPException(404, "Project not found")
    lock = _project_lock(project_id)
    with lock:
        with db.get_conn() as conn:
            project, cards, fingerprint = _load_active_finding_cards(conn, project_id)
            if not cards:
                # Clear stale curation rows if project has no active findings.
                conn.execute("BEGIN IMMEDIATE")
                conn.execute("DELETE FROM finding_curations WHERE project_id=?", (project_id,))
                return _summarize_curation(
                    project_id,
                    [],
                    cached=True,
                    model=None,
                    findings_fingerprint=fingerprint,
                )

            existing = reporting.load_project_curations(conn, project_id)
            active_ids = {c["finding_id"] for c in cards}
            if (
                not force
                and existing
                and active_ids.issubset(existing.keys())
                and all(existing[fid]["findings_fingerprint"] == fingerprint for fid in active_ids)
            ):
                ordered = [
                    {
                        "finding_id": c["finding_id"],
                        "canonical_finding_id": existing[c["finding_id"]]["canonical_finding_id"],
                        "evidence_status": existing[c["finding_id"]]["evidence_status"],
                        "rationale": existing[c["finding_id"]]["rationale"] or "",
                    }
                    for c in cards
                ]
                cached_model = existing[cards[0]["finding_id"]].get("model")
                return _summarize_curation(
                    project_id,
                    ordered,
                    cached=True,
                    model=cached_model,
                    findings_fingerprint=fingerprint,
                )

        # Resolve model and invoke LLM strictly outside any SQLite connection/transaction.
        config = reporting.resolve_model_provider_config(dispatch_config or {})
        user_prompt = _build_user_prompt(project, cards)
        raw_text = reporting._invoke_model_provider(config, _LIBRARIAN_SYSTEM_PROMPT, user_prompt)
        parsed = reporting._parse_model_report_json(raw_text, preferred_keys=("items",))
        normalized = _normalize_curation_items(parsed, cards)

        now = _utcnow()
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            # Re-verify which findings still exist to preserve FK integrity under concurrency.
            still_active = {
                r["id"]
                for r in conn.execute(
                    "SELECT id FROM findings WHERE project_id=? AND COALESCE(review_status, 'confirmed') != 'ignored'",
                    (project_id,),
                ).fetchall()
            }
            # Replace the project's curation snapshot atomically so stale rows from
            # concurrently unignored findings can never form 2-hop chains.
            conn.execute("DELETE FROM finding_curations WHERE project_id=?", (project_id,))
            persisted: list[dict[str, Any]] = []
            for item in normalized:
                fid = item["finding_id"]
                if fid not in still_active:
                    continue
                canon = item["canonical_finding_id"]
                if canon is not None and canon not in still_active:
                    canon = None
                conn.execute(
                    "INSERT OR REPLACE INTO finding_curations("
                    "project_id, finding_id, canonical_finding_id, evidence_status, "
                    "rationale, model, findings_fingerprint, updated_at"
                    ") VALUES(?,?,?,?,?,?,?,?)",
                    (
                        project_id,
                        fid,
                        canon,
                        item["evidence_status"],
                        item["rationale"],
                        config.model,
                        fingerprint,
                        now,
                    ),
                )
                persisted.append({**item, "canonical_finding_id": canon})

        return _summarize_curation(
            project_id,
            persisted,
            cached=False,
            model=config.model,
            findings_fingerprint=fingerprint,
        )


def try_auto_curate_project(
    project_id: str,
    dispatch_config: dict[str, Any] | None = None,
) -> bool:
    """Best-effort curation for opt-in auto_curate report paths; never raises on model failure."""
    try:
        curate_project_findings(project_id, dispatch_config, force=False)
        return True
    except (reporting.ReportModelError, HTTPException) as exc:
        LOG.info("skipping auto-curation for project=%s: %s", project_id, exc)
        return False
    except Exception:
        LOG.warning("auto-curation failed unexpectedly for project=%s", project_id, exc_info=True)
        return False
