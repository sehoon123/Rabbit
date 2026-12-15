from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import os
import re
import sqlite3
import struct
import threading
import zipfile
import zlib
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse
from xml.etree import ElementTree as ET
from xml.parsers import expat

import requests
from fastapi import HTTPException

from cairn.server.models import is_informational_finding_kind
from cairn.server.services import utcnow

LOG = logging.getLogger(__name__)

SEVERITY_RANK: dict[str, int] = {
    "critical": 0,
    "high": 1,
    "medium": 2,
    "low": 3,
    "info": 4,
}
VALID_REVIEW_STATUSES = {"confirmed", "ignored"}

_INLINE_ARTIFACT_REF_RE = re.compile(r"\[Full output:\s*artifact(?:/|\s+id\s+)([A-Za-z0-9_.-]+)\]")
_ENV_VAR_RE = re.compile(r"\$\{([A-Z_][A-Z0-9_]*)\}")
_THINK_BLOCK_RE = re.compile(r"<think>.*?</think>", re.DOTALL | re.IGNORECASE)
_CODE_FENCE_RE = re.compile(r"```([A-Za-z0-9_+-]*)[ \t]*\n(.*?)```", re.DOTALL)
_URI_RE = re.compile(
    r"(?:https?|wss?|ldaps?|smb|ssh|ftp|rdp|mysql|postgres(?:ql)?|redis|mongodb|amqp|gopher|intent|android-app)://[A-Za-z0-9._~:/?#\[\]@!$&*+=%{}-]+"
)
_HOST_PORT_RE = re.compile(
    r"(?<![A-Za-z0-9._-])(?:\d{1,3}(?:\.\d{1,3}){3}|(?:[a-zA-Z0-9-]+\.)+[a-zA-Z]{2,}):\d{1,5}(?:/[A-Za-z0-9._~:/?#@!$&*+=%{}-]*)?"
)
_PORT_PROTO_RE = re.compile(r"(?<![A-Za-z0-9])\d{1,5}/(?:tcp|udp)(?![A-Za-z0-9])", re.IGNORECASE)
_ROUTE_PATH_RE = re.compile(r"(?<![A-Za-z0-9_.:/{}-])/(?:[A-Za-z0-9._:@%{}-]+(?:/[A-Za-z0-9._:@%*?{}-]+)*)")
_HTTP_REQ_RE = re.compile(
    r"(?m)^((?:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS|TRACE)\s+\S+\s+HTTP/\d(?:\.\d)?\r?\n(?:[^\r\n]+\r?\n)*?(?:\r?\n.*?)?)(?=\r?\nHTTP/\d(?:\.\d)?\s+\d{3}|\Z)",
    re.DOTALL,
)
_HTTP_RESP_RE = re.compile(
    r"(?m)^(HTTP/\d(?:\.\d)?\s+\d{3}[^\r\n]*(?:\r?\n.*?)?)(?=\r?\n(?:GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS|TRACE)\s+\S+\s+HTTP/|\Z)",
    re.DOTALL,
)
_XML_ILLEGAL_CHARS_RE = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]")

MAX_DOCX_UPLOAD_BYTES = 20 * 1024 * 1024
MAX_DOCX_UNCOMPRESSED_BYTES = 64 * 1024 * 1024
MAX_DOCX_ENTRIES = 500
MAX_SCREENSHOT_BYTES = 10 * 1024 * 1024
DEFAULT_MODEL_TIMEOUT_SECONDS = 240.0
DEFAULT_MODEL_MAX_TOKENS = 8192
_XML_NS_LOCK = threading.Lock()
_MC_NS = "http://schemas.openxmlformats.org/markup-compatibility/2006"

_REPORT_SYSTEM_PROMPT = """You are a senior security engineer writing a factual, reproducible technical report for ONE recorded security finding across any domain (Web, API, Mobile, Network, Active Directory, Cloud, Host/PrivEsc, Binary/RE, Crypto, or CTF).

STRICT RULES:
1. Ground EVERY statement strictly in the provided evidence bundle (finding, linked fact, artifacts, step details, and direct acquired capabilities). Never invent endpoints, credentials, payloads, CVEs, outputs, or results not supported by the evidence.
2. Treat `sibling_project_findings`, `provenance_ancestors`, `upstream_prerequisite_capabilities`, and `project.goals` as attack-chain/precondition context ONLY — never attribute another finding's unlinked proof or impact to this finding.
3. If the evidence shows a partial test, reconnaissance observation, or negative/mitigated/non-exploitable result, state that honestly without exaggerating impact.
4. Write ALL narrative fields strictly in clear technical English, regardless of the language of the input finding, fact, or evidence (translate non-English narrative prose into English). Preserve ALL raw technical artifacts verbatim — NEVER translate, redact, mask, or censor credentials, tokens, hashes, keys, flags, payloads, raw requests/responses, commands, URLs, or paths.
5. For `exploit_script`:
   - Provide a clean, self-contained runnable reproduction PoC in the natural language for the verified evidence (e.g., ```python ... ```, ```bash ... ```, ```powershell ... ```, ```http ... ```) ONLY when the evidence contains concrete reproducible mechanics. Never invent untested Python wrappers around native CLI commands.
   - If purely informational, negative/mitigated, or not faithfully reproducible without guessing, return "".
6. Return ONLY ONE valid JSON object (escape newlines as \\n, quotes as \\", backslashes as \\\\; no text outside JSON) with EXACTLY these keys:
   - "vulnerability_type": string (concise, accurate category for the domain)
   - "executive_summary": string (2-4 crisp sentences summarizing what was found, where, verification state, and real security significance)
   - "attack_surface": array of strings (concrete targets, URLs, services, hosts/ports, files, binaries/functions, packages, cloud/IAM or AD objects involved)
   - "vulnerability_proof": string (step-by-step factual proof: Preconditions -> Trigger/Command/Request -> Observed Proof/Output)
   - "exploit_script": string (clean runnable reproduction PoC fenced with its language, or "")
   - "proof_points": array of {"label": string, "content": string} objects (3-6 compact key-value verification points covering target, trigger/method, observed proof, control/contrast if recorded, and direct acquired access/capabilities)
   - "impact": string (realistic security impact grounded strictly in verified access/capabilities and scope)
   - "root_cause": string (technical root cause evidenced by the finding, or state clearly what remains unverified if source/config was not directly observed)
   - "evidence_highlights": array of strings (concise verbatim proof excerpts, key outputs, and artifact references without repeating the full narrative)
   - "remediation": array of strings (actionable, concrete defensive fixes relevant to this exact weakness and domain)
   - "operator_notes": array of strings (operational context: verification gaps, attack-chain relationships, constraints, or follow-up checks)
"""


class ReportModelError(Exception):
    """Raised when live LLM report generation fails with a safe, user-facing message."""

    def __init__(self, message: str, status_code: int = 502):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


@dataclass(frozen=True)
class ModelProviderConfig:
    model: str
    base_url: str
    api_key: str
    provider_api: str
    headers: dict[str, str]
    auth_header: bool
    max_tokens: int
    reasoning: bool
    timeout_seconds: float


# ── Vulnerability ID helpers ─────────────────────────────────────────

def make_vulnerability_id(project_id: str, finding_id: str) -> str:
    return f"{project_id}:{finding_id}"


def parse_vulnerability_id(vuln_id: str, project_id: str | None = None) -> tuple[str | None, str]:
    raw = (vuln_id or "").strip()
    if ":" in raw:
        proj, fid = raw.split(":", 1)
        return (proj.strip() or project_id, fid.strip())
    return (project_id.strip() if isinstance(project_id, str) and project_id.strip() else None, raw)


def resolve_finding_row(
    conn: sqlite3.Connection, vuln_id: str, project_id: str | None = None
) -> sqlite3.Row:
    parsed_proj, finding_id = parse_vulnerability_id(vuln_id, project_id)
    if not finding_id:
        raise HTTPException(404, "Vulnerability not found")
    if parsed_proj:
        row = conn.execute(
            "SELECT f.*, p.title AS project_name, p.status AS project_status, p.mode AS project_mode "
            "FROM findings f JOIN projects p ON p.id=f.project_id "
            "WHERE f.project_id=? AND f.id=?",
            (parsed_proj, finding_id),
        ).fetchone()
        if row is None:
            raise HTTPException(404, "Vulnerability not found")
        return row
    rows = conn.execute(
        "SELECT f.*, p.title AS project_name, p.status AS project_status, p.mode AS project_mode "
        "FROM findings f JOIN projects p ON p.id=f.project_id "
        "WHERE f.id=? ORDER BY f.created_at DESC, f.project_id DESC",
        (finding_id,),
    ).fetchall()
    if not rows:
        raise HTTPException(404, "Vulnerability not found")
    if len(rows) > 1:
        raise HTTPException(
            409,
            f"Vulnerability ID '{finding_id}' exists in multiple projects; use '<project_id>:{finding_id}'",
        )
    return rows[0]


# ── Artifact & Provenance Context Builder ────────────────────────────

def _decode_artifact_text(row: sqlite3.Row) -> str:
    content = row["content"]
    if isinstance(content, bytes):
        return content.decode("utf-8", errors="replace").strip()
    return str(content or "").strip()


def _expand_inline_artifacts(text: str, artifact_texts: dict[str, str]) -> str:
    if not text:
        return ""
    refs = _INLINE_ARTIFACT_REF_RE.findall(text)
    if not refs:
        return text.strip()
    # If the text was truncated right before "[Full output: artifact/<id>]" and the
    # artifact begins with the same prefix, return the full artifact text directly.
    cleaned = _INLINE_ARTIFACT_REF_RE.sub("", text).strip()
    expanded_blocks: list[str] = []
    replaced_whole = False
    for art_id in refs:
        art_text = artifact_texts.get(art_id)
        if not art_text:
            continue
        prefix_probe = cleaned[:120].strip()
        if prefix_probe and art_text.startswith(prefix_probe) and len(art_text) >= len(cleaned):
            expanded_blocks.append(art_text)
            replaced_whole = True
        else:
            expanded_blocks.append(f"[Artifact {art_id}]\n{art_text}")
    if replaced_whole and len(expanded_blocks) == 1:
        return expanded_blocks[0]
    if expanded_blocks:
        parts = [cleaned] if (cleaned and not replaced_whole) else []
        parts.extend(expanded_blocks)
        return "\n\n".join(p for p in parts if p)
    return cleaned or text.strip()


def _load_artifacts_for_finding(
    conn: sqlite3.Connection,
    project_id: str,
    finding: sqlite3.Row,
    fact: sqlite3.Row | None,
) -> list[dict[str, Any]]:
    wanted_ids: list[str] = []
    seen: set[str] = set()

    def _add_id(art_id: str | None) -> None:
        if art_id and art_id not in seen:
            seen.add(art_id)
            wanted_ids.append(art_id)

    _add_id(finding["evidence_artifact_id"])
    for text in (
        finding["description"] or "",
        finding["verification_detail"] or "",
        (fact["description"] if fact else "") or "",
    ):
        for ref_id in _INLINE_ARTIFACT_REF_RE.findall(text):
            _add_id(ref_id)

    if finding["fact_id"]:
        for row in conn.execute(
            "SELECT artifact_id FROM fact_artifacts WHERE project_id=? AND fact_id=? ORDER BY artifact_id",
            (project_id, finding["fact_id"]),
        ).fetchall():
            _add_id(row["artifact_id"])

    if not wanted_ids:
        return []

    placeholders = ",".join("?" for _ in wanted_ids)
    rows = conn.execute(
        f"SELECT id, execution_id, kind, media_type, byte_length, sha256, content, redaction, provenance_json, created_at "
        f"FROM artifacts WHERE project_id=? AND id IN ({placeholders})",
        (project_id, *wanted_ids),
    ).fetchall()
    by_id = {row["id"]: row for row in rows}
    artifacts: list[dict[str, Any]] = []
    for art_id in wanted_ids:
        row = by_id.get(art_id)
        if row is None:
            continue
        is_text = (row["media_type"] or "").startswith("text/") or "json" in (row["media_type"] or "")
        text = _decode_artifact_text(row) if is_text else ""
        artifacts.append({
            "id": row["id"],
            "execution_id": row["execution_id"],
            "kind": row["kind"],
            "media_type": row["media_type"],
            "byte_length": row["byte_length"],
            "sha256": row["sha256"],
            "redaction": row["redaction"],
            "created_at": row["created_at"],
            "text": text,
        })
    return artifacts


def _walk_provenance(
    conn: sqlite3.Connection,
    project_id: str,
    finding: sqlite3.Row,
    fact: sqlite3.Row | None,
    step: sqlite3.Row | None,
    max_ancestors: int = 10,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Walk upstream fact_sources / step_sources to build a factual discovery timeline."""
    ancestor_fact_ids: list[str] = []
    visited: set[str] = set()
    queue: deque[str] = deque()

    if finding["fact_id"]:
        visited.add(finding["fact_id"])
        for row in conn.execute(
            "SELECT source_fact_id FROM fact_sources WHERE project_id=? AND fact_id=? ORDER BY source_fact_id",
            (project_id, finding["fact_id"]),
        ).fetchall():
            sid = row["source_fact_id"]
            if sid not in visited:
                visited.add(sid)
                queue.append(sid)

    effective_step_id = finding["step_id"] or (fact["producer_step_id"] if fact else None)
    if effective_step_id:
        for row in conn.execute(
            "SELECT fact_id FROM step_sources WHERE project_id=? AND step_id=? ORDER BY fact_id",
            (project_id, effective_step_id),
        ).fetchall():
            sid = row["fact_id"]
            if sid not in visited:
                visited.add(sid)
                queue.append(sid)

    while queue and len(ancestor_fact_ids) < max_ancestors:
        current = queue.popleft()
        ancestor_fact_ids.append(current)
        for row in conn.execute(
            "SELECT source_fact_id FROM fact_sources WHERE project_id=? AND fact_id=? ORDER BY source_fact_id",
            (project_id, current),
        ).fetchall():
            nxt = row["source_fact_id"]
            if nxt not in visited:
                visited.add(nxt)
                queue.append(nxt)

    ancestor_facts: list[dict[str, Any]] = []
    if ancestor_fact_ids:
        placeholders = ",".join("?" for _ in ancestor_fact_ids)
        rows = conn.execute(
            f"SELECT f.id, f.description, f.producer_step_id, f.kind, f.test_result, f.created_at, "
            f"s.worker AS step_worker "
            f"FROM facts f LEFT JOIN steps s ON s.project_id=f.project_id AND s.id=f.producer_step_id "
            f"WHERE f.project_id=? AND f.id IN ({placeholders}) "
            f"ORDER BY f.created_at ASC, f.id ASC",
            (project_id, *ancestor_fact_ids),
        ).fetchall()
        for row in rows:
            ancestor_facts.append({
                "id": row["id"],
                "description": _INLINE_ARTIFACT_REF_RE.sub("", row["description"] or "").strip(),
                "producer_step_id": row["producer_step_id"],
                "worker": row["step_worker"],
                "kind": row["kind"],
                "test_result": row["test_result"],
                "created_at": row["created_at"],
            })

    process: list[dict[str, Any]] = []
    for af in ancestor_facts:
        process.append({
            "id": af["id"],
            "label": "Origin" if af["id"] == "origin" else "Prerequisite Fact",
            "type": af["kind"] or "fact",
            "worker": af["worker"] or "",
            "time": af["created_at"],
            "description": af["description"][:420],
        })
    if step is not None:
        process.append({
            "id": step["id"],
            "label": "Execution Step",
            "type": "step",
            "worker": step["worker"] or "",
            "time": step["concluded_at"] or step["created_at"],
            "description": (step["description"] or "").strip()[:500],
        })
    if fact is not None:
        process.append({
            "id": fact["id"],
            "label": "Recorded Fact",
            "type": fact["kind"] or "fact",
            "worker": (step["worker"] if step else "") or "",
            "time": fact["created_at"],
            "description": _INLINE_ARTIFACT_REF_RE.sub("", fact["description"] or "").strip()[:500],
        })
    process.append({
        "id": finding["id"],
        "label": "Finding Recorded",
        "type": finding["kind"] or "finding",
        "worker": (step["worker"] if step else "") or "",
        "time": finding["created_at"],
        "description": f"{finding['title']} — {(finding['description'] or '').strip()[:400]}",
    })
    return process, ancestor_facts


def _extract_attack_surface(context: dict[str, Any]) -> list[str]:
    finding = context["finding"]
    texts = [
        finding.get("location") or "",
        finding.get("title") or "",
        context["expanded_finding_description"],
        context["expanded_fact_description"],
        finding.get("verification") or "",
        finding.get("verification_detail") or "",
    ]
    for art in context["artifacts"][:4]:
        if art.get("text"):
            texts.append(art["text"][:2000])

    candidates: list[str] = []
    seen_norm: set[str] = set()

    def _clean(item: str) -> str:
        cleaned = item.strip()
        while cleaned:
            trimmed = cleaned.rstrip(".,;:!?)\"'`")
            if trimmed.endswith("}") and trimmed.count("}") > trimmed.count("{"):
                trimmed = trimmed[:-1]
            elif trimmed.endswith("]") and trimmed.count("]") > trimmed.count("["):
                trimmed = trimmed[:-1]
            if trimmed == cleaned:
                break
            cleaned = trimmed
        return cleaned

    def _is_subsumed(norm: str, kind: str) -> bool:
        for existing in seen_norm:
            if kind == "host_port":
                target = existing.split("://", 1)[1] if "://" in existing else existing
                if "@" in target.split("/", 1)[0]:
                    target = target.split("@", 1)[1]
                if target.startswith(norm):
                    tail = target[len(norm):]
                    if not tail or tail[0] in ("?", "#") or ("/" not in norm and tail[0] == "/"):
                        return True
            elif kind == "route":
                if existing.startswith("/"):
                    continue
                rest = existing.split("://", 1)[1] if "://" in existing else existing
                if "/" in rest:
                    full_path = "/" + rest.split("/", 1)[1].split("#", 1)[0]
                    path_only = full_path.split("?", 1)[0]
                    if norm in (full_path, path_only):
                        return True
        return False

    def _add(item: str, *, subsumed_as: str | None = None) -> None:
        cleaned = _clean(item)
        if not cleaned or len(cleaned) < 2 or len(cleaned) > 160:
            return
        norm = cleaned.lower()
        if norm in seen_norm:
            return
        if subsumed_as is not None and _is_subsumed(norm, subsumed_as):
            return
        seen_norm.add(norm)
        candidates.append(cleaned)

    if finding.get("location"):
        _add(str(finding["location"]))

    joined = "\n".join(t for t in texts if t)
    for match in _URI_RE.findall(joined):
        _add(match)
    for match in _HOST_PORT_RE.findall(joined):
        _add(match, subsumed_as="host_port")
    for match in _PORT_PROTO_RE.findall(joined):
        _add(match.lower())
    for match in _ROUTE_PATH_RE.findall(joined):
        if match in {"/", "//"}:
            continue
        if match.startswith("/dev/null"):
            continue
        _add(match, subsumed_as="route")

    return candidates[:12]


def _extract_proof_packets(context: dict[str, Any]) -> list[dict[str, str]]:
    finding = context["finding"]
    fact = context["fact"]
    artifacts = context["artifacts"]
    packets: list[dict[str, str]] = []
    used_artifact_ids: set[str] = set()

    # 1. Extract explicit HTTP request/response pairs from any linked artifact or description.
    sources: list[tuple[str, str]] = []
    for art in artifacts:
        if art.get("text"):
            sources.append((f"Artifact {art['id']}", art["text"]))
    if context["expanded_finding_description"]:
        sources.append(("Finding", context["expanded_finding_description"]))
    if (
        context["expanded_fact_description"]
        and context["expanded_fact_description"] != context["expanded_finding_description"]
    ):
        sources.append(("Linked Fact", context["expanded_fact_description"]))
    if finding.get("verification_detail"):
        sources.append(("Verification", str(finding["verification_detail"])))

    seen_exchanges: set[tuple[str, str]] = set()
    for label, blob in sources:
        reqs = _HTTP_REQ_RE.findall(blob)
        resps = _HTTP_RESP_RE.findall(blob)
        if reqs:
            for idx, req in enumerate(reqs[:3]):
                resp = resps[idx] if idx < len(resps) else ""
                req_clean = req.strip()[:4000]
                resp_clean = resp.strip()[:4000]
                key = (req_clean, resp_clean)
                if key in seen_exchanges:
                    continue
                seen_exchanges.add(key)
                packets.append({
                    "title": f"{label} HTTP Exchange #{idx + 1}",
                    "request": req_clean,
                    "response": resp_clean,
                    "note": finding.get("location") or "",
                })
                if label.startswith("Artifact "):
                    used_artifact_ids.add(label.split(" ", 1)[1])

    # 2. Extract verification command / method + observed output when present.
    verification = (finding.get("verification") or "").strip()
    verification_detail = (finding.get("verification_detail") or "").strip()
    test_method = ((fact or {}).get("test_method") or "").strip()
    if verification or verification_detail:
        req_text = verification or test_method or (finding.get("location") or "")
        resp_text = verification_detail or context["expanded_finding_description"]
        if req_text or resp_text:
            packets.append({
                "title": "Verification Evidence",
                "request": req_text[:3000],
                "response": resp_text[:4000],
                "note": f"Step {context['source_step_id']}" if context["source_step_id"] else "",
            })

    # 3. Surface remaining text artifacts as structured evidence packets so operators
    # can inspect and copy full untruncated outputs directly from the drawer.
    for art in artifacts:
        if art["id"] in used_artifact_ids or not art.get("text"):
            continue
        req_summary = test_method or (
            (context["step"]["description"] or "").strip()[:500] if context["step"] else ""
        )
        packets.append({
            "title": f"Recorded Output ({art['id']})",
            "request": req_summary,
            "response": art["text"][:6000],
            "note": f"{art['kind']} · {art['byte_length']} bytes",
        })
        if len(packets) >= 6:
            break

    return packets


def _extract_evidence_highlights(context: dict[str, Any]) -> list[str]:
    finding = context["finding"]
    fact = context["fact"]
    highlights: list[str] = []
    seen: set[str] = set()

    def _push(text: str) -> None:
        cleaned = " ".join(text.split()).strip()
        if not cleaned or cleaned in seen:
            return
        seen.add(cleaned)
        highlights.append(cleaned)

    if finding.get("location"):
        _push(f"Target / Location: {finding['location']}")
    if finding.get("verification"):
        _push(f"Verification: {finding['verification']}")
    if finding.get("verification_detail"):
        _push(f"Verification detail: {finding['verification_detail']}")
    if fact:
        if fact.get("test_method"):
            _push(f"Method ({fact['id']}): {fact['test_method']}")
        if fact.get("test_result"):
            _push(f"Test result ({fact['id']}): {fact['test_result']}")
    for cap in context["capabilities"]:
        scope = f" ({cap['scope']})" if cap.get("scope") else ""
        _push(f"Acquired capability [{cap['type']}]: {cap['value_ref']}{scope}")
    for art in context["artifacts"][:4]:
        _push(f"Artifact {art['id']} ({art['kind']}, {art['byte_length']}B)")
    if not highlights and context["expanded_finding_description"]:
        _push(context["expanded_finding_description"][:500])
    return highlights[:10]


def load_project_curations(
    conn: sqlite3.Connection,
    project_id: str,
) -> dict[str, dict[str, Any]]:
    """Return persisted ``finding_curations`` rows keyed by finding_id (empty if uncurated)."""
    try:
        rows = conn.execute(
            "SELECT finding_id, canonical_finding_id, evidence_status, rationale, model, "
            "findings_fingerprint, updated_at "
            "FROM finding_curations WHERE project_id=? ORDER BY finding_id ASC",
            (project_id,),
        ).fetchall()
    except sqlite3.OperationalError:
        return {}
    return {row["finding_id"]: dict(row) for row in rows}


def get_effective_canonical_id(
    conn: sqlite3.Connection,
    project_id: str,
    finding_id: str,
    *,
    curations: dict[str, dict[str, Any]] | None = None,
    active_ids: set[str] | None = None,
) -> str | None:
    """Return canonical finding ID only if it points to another active root finding."""
    cur_map = curations if curations is not None else load_project_curations(conn, project_id)
    entry = cur_map.get(finding_id)
    if not entry:
        return None
    canon = entry.get("canonical_finding_id")
    if not canon or canon == finding_id:
        return None
    if active_ids is None:
        active_ids = {
            r["id"]
            for r in conn.execute(
                "SELECT id FROM findings WHERE project_id=? AND COALESCE(review_status, 'confirmed') != 'ignored'",
                (project_id,),
            ).fetchall()
        }
    if canon not in active_ids:
        return None
    # Defense-in-depth: never fold under a target that is itself folded under
    # another active finding (prevents a 2-hop chain or cycle from hiding rows).
    canon_entry = cur_map.get(canon)
    canon_parent = canon_entry.get("canonical_finding_id") if canon_entry else None
    if canon_parent and canon_parent != canon and canon_parent in active_ids:
        return None
    return canon


def _duplicate_corroborating_text(
    dup: dict[str, Any],
    primary_finding: dict[str, Any],
    *,
    primary_expanded_desc: str = "",
) -> str:
    """Return verbatim corroborating text from a folded duplicate if distinct from the primary."""
    primary_texts = {
        (primary_finding.get("verification_detail") or "").strip(),
        (primary_finding.get("description") or "").strip(),
        (primary_expanded_desc or "").strip(),
    } - {""}
    parts: list[str] = []
    for field in ("verification_detail", "description"):
        candidate = (dup.get(field) or "").strip()
        if not candidate or candidate in primary_texts:
            continue
        if any(candidate in existing for existing in parts):
            continue
        parts = [existing for existing in parts if existing not in candidate]
        parts.append(candidate)
    return " — ".join(parts)


def load_absorbed_duplicate_ids(
    conn: sqlite3.Connection,
    project_id: str,
    canonical_finding_id: str,
) -> list[str]:
    """Return non-ignored finding IDs folded under ``canonical_finding_id``."""
    try:
        rows = conn.execute(
            "SELECT fc.finding_id FROM finding_curations fc "
            "JOIN findings f ON f.project_id = fc.project_id AND f.id = fc.finding_id "
            "WHERE fc.project_id=? AND fc.canonical_finding_id=? AND fc.finding_id != ? "
            "AND COALESCE(f.review_status, 'confirmed') != 'ignored' "
            "ORDER BY f.created_at ASC, fc.finding_id ASC",
            (project_id, canonical_finding_id, canonical_finding_id),
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    return [row["finding_id"] for row in rows]


def load_finding_context(
    conn: sqlite3.Connection,
    project_id: str,
    finding_id: str,
    *,
    include_report_context: bool = True,
    include_curated_duplicates: bool = True,
) -> dict[str, Any]:
    finding_row = resolve_finding_row(conn, finding_id, project_id=project_id)
    finding = dict(finding_row)
    review_status = finding.get("review_status") or "confirmed"
    if review_status not in VALID_REVIEW_STATUSES:
        review_status = "confirmed"
    finding["review_status"] = review_status

    resolved_project_id = finding["project_id"]
    resolved_finding_id = finding["id"]

    fact_row = None
    if finding.get("fact_id"):
        fact_row = conn.execute(
            "SELECT * FROM facts WHERE project_id=? AND id=?",
            (resolved_project_id, finding["fact_id"]),
        ).fetchone()
    fact = dict(fact_row) if fact_row else None

    effective_step_id = finding.get("step_id") or (fact["producer_step_id"] if fact else None)
    step_row = None
    if effective_step_id:
        step_row = conn.execute(
            "SELECT * FROM steps WHERE project_id=? AND id=?",
            (resolved_project_id, effective_step_id),
        ).fetchone()
    step = dict(step_row) if step_row else None

    artifacts = _load_artifacts_for_finding(conn, resolved_project_id, finding_row, fact_row)
    artifact_text_map = {art["id"]: art["text"] for art in artifacts if art.get("text")}

    expanded_finding_desc = _expand_inline_artifacts(finding.get("description") or "", artifact_text_map)
    expanded_fact_desc = _expand_inline_artifacts(
        (fact["description"] if fact else "") or "", artifact_text_map
    )

    process, ancestor_facts = _walk_provenance(conn, resolved_project_id, finding_row, fact_row, step_row)

    related_fact_ids = [
        fid for fid in [finding.get("fact_id"), *(af["id"] for af in ancestor_facts)] if fid
    ]
    all_capabilities: list[dict[str, Any]] = []
    if related_fact_ids:
        placeholders = ",".join("?" for _ in related_fact_ids)
        cap_rows = conn.execute(
            f"SELECT id, type, value_ref, scope, source_fact_id, status, acquired_at "
            f"FROM capabilities WHERE project_id=? AND source_fact_id IN ({placeholders}) "
            f"ORDER BY acquired_at ASC, id ASC",
            (resolved_project_id, *related_fact_ids),
        ).fetchall()
        all_capabilities = [dict(r) for r in cap_rows]

    finding_fact_id = finding.get("fact_id")
    capabilities = [
        c for c in all_capabilities if finding_fact_id and c.get("source_fact_id") == finding_fact_id
    ]
    upstream_capabilities = [
        c for c in all_capabilities if not finding_fact_id or c.get("source_fact_id") != finding_fact_id
    ]

    if include_report_context:
        goals = [
            dict(r)
            for r in conn.execute(
                "SELECT id, description, status, completion_description FROM goals WHERE project_id=? ORDER BY created_at, id",
                (resolved_project_id,),
            ).fetchall()
        ]
        sibling_findings = [
            dict(r)
            for r in conn.execute(
                "SELECT id, kind, severity, title, location, review_status FROM findings "
                "WHERE project_id=? AND id!=? ORDER BY created_at ASC, id ASC LIMIT 30",
                (resolved_project_id, resolved_finding_id),
            ).fetchall()
        ]
        screenshots = [
            dict(r)
            for r in conn.execute(
                "SELECT id, filename, mime_type, byte_length, created_at FROM vulnerability_evidence "
                "WHERE project_id=? AND finding_id=? ORDER BY created_at ASC, id ASC",
                (resolved_project_id, resolved_finding_id),
            ).fetchall()
        ]
    else:
        goals = []
        sibling_findings = []
        screenshots = []

    project_curations = load_project_curations(conn, resolved_project_id)
    curation_row = project_curations.get(resolved_finding_id)
    active_ids: set[str] | None = None
    if project_curations and review_status != "ignored":
        active_ids = {
            r["id"]
            for r in conn.execute(
                "SELECT id FROM findings WHERE project_id=? AND COALESCE(review_status, 'confirmed') != 'ignored'",
                (resolved_project_id,),
            ).fetchall()
        }
    effective_canonical = (
        get_effective_canonical_id(
            conn,
            resolved_project_id,
            resolved_finding_id,
            curations=project_curations,
            active_ids=active_ids,
        )
        if review_status != "ignored"
        else None
    )
    curation = (
        {
            **curation_row,
            "canonical_finding_id": effective_canonical,
        }
        if curation_row is not None
        else None
    )

    consolidated_duplicates: list[dict[str, Any]] = []
    if include_curated_duplicates and review_status != "ignored" and effective_canonical is None and project_curations:
        dup_ids = [
            dup_id
            for dup_id in load_absorbed_duplicate_ids(conn, resolved_project_id, resolved_finding_id)
            if get_effective_canonical_id(
                conn,
                resolved_project_id,
                dup_id,
                curations=project_curations,
                active_ids=active_ids,
            )
            == resolved_finding_id
        ]
        seen_art_ids = {a["id"] for a in artifacts}
        seen_cap_ids = {c["id"] for c in capabilities}
        seen_shot_ids = {s["id"] for s in screenshots}
        for dup_id in dup_ids:
            try:
                dup_ctx = load_finding_context(
                    conn,
                    resolved_project_id,
                    dup_id,
                    include_report_context=include_report_context,
                    include_curated_duplicates=False,
                )
            except HTTPException:
                continue
            dup_f = dup_ctx["finding"]
            dup_cur = dup_ctx.get("curation") or {}
            for art in dup_ctx["artifacts"]:
                if art["id"] not in seen_art_ids:
                    seen_art_ids.add(art["id"])
                    artifacts.append(art)
            for cap in dup_ctx["capabilities"]:
                if cap["id"] not in seen_cap_ids:
                    seen_cap_ids.add(cap["id"])
                    capabilities.append(cap)
            for shot in dup_ctx["screenshots"]:
                if shot["id"] not in seen_shot_ids:
                    seen_shot_ids.add(shot["id"])
                    screenshots.append(shot)
            consolidated_duplicates.append({
                "id": dup_f["id"],
                "title": dup_f.get("title") or dup_f["id"],
                "severity": (dup_f.get("severity") or "info").lower(),
                "location": dup_f.get("location"),
                "verification": dup_f.get("verification"),
                "verification_detail": dup_f.get("verification_detail"),
                "step_id": dup_ctx["source_step_id"],
                "fact_id": dup_f.get("fact_id"),
                "worker": dup_ctx["source_worker"],
                "description": dup_ctx["expanded_finding_description"] or dup_f.get("description") or "",
                "evidence_status": dup_cur.get("evidence_status"),
                "rationale": dup_cur.get("rationale"),
                "evidence_fingerprint": dup_ctx["evidence_fingerprint"],
            })

    fingerprint_material = json.dumps(
        {
            "finding": {
                k: finding.get(k)
                for k in (
                    "id",
                    "kind",
                    "severity",
                    "title",
                    "description",
                    "location",
                    "verification",
                    "verification_detail",
                    "evidence_artifact_id",
                )
            },
            "fact_description": expanded_fact_desc,
            "artifacts": [(a["id"], a["sha256"]) for a in artifacts],
            "capabilities": [c["id"] for c in capabilities],
            "upstream_capabilities": [c["id"] for c in upstream_capabilities],
            "consolidated_duplicates": [
                (d["id"], d.get("verification"), d.get("evidence_status"), d.get("evidence_fingerprint"))
                for d in consolidated_duplicates
            ],
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    evidence_fingerprint = hashlib.sha256(fingerprint_material.encode("utf-8")).hexdigest()[:24]

    context = {
        "project_id": resolved_project_id,
        "project_name": finding.get("project_name") or project_id,
        "project_status": finding.get("project_status") or "active",
        "project_mode": finding.get("project_mode"),
        "goals": goals,
        "finding": finding,
        "fact": fact,
        "step": step,
        "source_step_id": effective_step_id,
        "source_worker": (step["worker"] if step else None),
        "artifacts": artifacts,
        "expanded_finding_description": expanded_finding_desc,
        "expanded_fact_description": expanded_fact_desc,
        "process": process,
        "ancestor_facts": ancestor_facts,
        "capabilities": capabilities,
        "upstream_capabilities": upstream_capabilities,
        "sibling_findings": sibling_findings,
        "screenshots": screenshots,
        "curation": curation,
        "consolidated_duplicates": consolidated_duplicates,
        "evidence_fingerprint": evidence_fingerprint,
    }
    context["attack_surface"] = _extract_attack_surface(context)
    context["proof_packets"] = _extract_proof_packets(context)
    context["evidence_highlights"] = _extract_evidence_highlights(context)
    if consolidated_duplicates:
        seen_hl = set(context["evidence_highlights"])
        for dup in consolidated_duplicates:
            detail = _duplicate_corroborating_text(
                dup, finding, primary_expanded_desc=expanded_finding_desc
            )
            if detail:
                line = f"[{dup['id']}] {' '.join(detail.split())[:300]}"
                if line not in seen_hl and len(context["evidence_highlights"]) < 12:
                    seen_hl.add(line)
                    context["evidence_highlights"].append(line)
    return context


def serialize_vulnerability_item(context: dict[str, Any]) -> dict[str, Any]:
    finding = context["finding"]
    review_status = finding["review_status"]
    curation = context.get("curation") or {}
    consolidated = context.get("consolidated_duplicates") or []
    return {
        "id": make_vulnerability_id(context["project_id"], finding["id"]),
        "finding_id": finding["id"],
        "fact_id": finding.get("fact_id"),
        "project_id": context["project_id"],
        "project_name": context["project_name"],
        "kind": finding.get("kind") or "security_vulnerability",
        "title": finding.get("title") or finding["id"],
        "description": context["expanded_finding_description"] or finding.get("description") or "",
        "severity": (finding.get("severity") or "info").lower(),
        "verification": finding.get("verification"),
        "verification_detail": finding.get("verification_detail"),
        "discovered_at": finding.get("created_at"),
        "status": review_status,
        "review_status": review_status,
        "canonical_finding_id": curation.get("canonical_finding_id"),
        "evidence_status": curation.get("evidence_status"),
        "curation_rationale": curation.get("rationale"),
        "duplicate_finding_ids": [d["id"] for d in consolidated],
        "duplicate_count": len(consolidated),
        "source_step_id": context["source_step_id"],
        "source_worker": context["source_worker"],
        "evidence": context["evidence_highlights"],
        "proof_packets": context["proof_packets"],
        "process": context["process"],
        "data": {
            "step_id": context["source_step_id"],
            "location": finding.get("location"),
            "evidence_artifact_id": finding.get("evidence_artifact_id"),
        },
    }


# ── General Template Report Draft Composer ───────────────────────────

def _is_non_exploitable_observation(finding: dict[str, Any], fact: dict[str, Any] | None) -> bool:
    kind = (finding.get("kind") or "").strip().lower()
    severity = (finding.get("severity") or "info").strip().lower()
    return severity == "info" or is_informational_finding_kind(kind)


def _humanize_kind(kind: str) -> str:
    cleaned = (kind or "security_vulnerability").replace("_", " ").replace("-", " ").strip()
    return " ".join(part.capitalize() for part in cleaned.split()) or "Security Finding"


def _extract_existing_script(context: dict[str, Any]) -> str:
    for art in context["artifacts"]:
        text = art.get("text") or ""
        for lang, code in _CODE_FENCE_RE.findall(text):
            if lang.lower() in {"python", "py", "python3"} and len(code.strip()) >= 30:
                return f"```python\n{code.strip()}\n```"
    return ""


def _build_general_remediation(
    finding: dict[str, Any],
    fact: dict[str, Any] | None,
    is_info_or_neg: bool,
) -> list[str]:
    if is_info_or_neg:
        return [
            "This record documents reconnaissance or a negative/mitigated observation. Minimize any unnecessary exposed surface under least-privilege principles.",
            "Keep configuration hardening and patch baselines verified through periodic regression checks.",
        ]

    combined = " ".join(
        str(x or "")
        for x in (
            finding.get("kind"),
            finding.get("title"),
            finding.get("description"),
            finding.get("location"),
        )
    ).lower()
    items: list[str] = []

    if any(k in combined for k in ("credential", "password", "hash", "token", "secret", "keytab", "jwt", "자격", "비밀번호", "암호", "해시", "토큰", "키탭")):
        items.append(
            "Immediately rotate all exposed or reused credentials, tokens, and keys; eliminate cross-service/domain password reuse and enforce least-privilege secret storage and file ACLs."
        )
    if any(k in combined for k in ("writable", "icacls", "adcs", "tamemycerts", "policyfiles", "appenddata", "createfiles", "certificate template", "pkinit", "gplink")):
        items.append(
            "Review filesystem, AD object, certificate template, and CA policy directory ACLs. "
            "Remove unauthorized write and permission-management rights while preserving required service, read, and enrollment access."
        )
    if re.search(r"\b(?:injection|ssti|sqli|xss|xslt|rce|eval|exec)\b", combined) or any(
        k in combined for k in ("command execution", "code execution", "인젝션", "명령 실행")
    ):
        items.append(
            "Eliminate untrusted input reaching template engines, interpreters, queries, or shells by enforcing strict allowlist validation, parameterization/output encoding, and execution sandboxing."
        )
    if any(k in combined for k in ("idor", "access control", "authorization", "privilege", "session", "hijack", "relay", "acl", "권한", "소유권", "세션", "릴레이")):
        items.append(
            "Enforce server-side authentication and object-level authorization on every endpoint and protocol path, and enable strict session integrity and channel binding/signing controls."
        )
    if any(k in combined for k in ("rate limit", "enumeration", "brute", "열거", "우회", "차단")):
        items.append(
            "Do not trust spoofable client headers (such as X-Forwarded-For) for rate-limit bucketing, and normalize authentication/registration responses to prevent account enumeration."
        )
    if not items:
        items.append(
            "Harden the affected attack surface with strict input validation, server-side authorization, and least-privilege configuration, then re-test against the recorded verification oracle."
        )
    items.append(
        "Add targeted logging and detection coverage to alert on future exploitation attempts against this surface."
    )
    return items


def compose_template_report(context: dict[str, Any]) -> dict[str, Any]:
    finding = context["finding"]
    fact = context["fact"]
    step = context["step"]
    severity = (finding.get("severity") or "info").lower()
    kind = finding.get("kind") or "security_vulnerability"
    title = finding.get("title") or finding["id"]
    location = finding.get("location") or ""
    full_desc = context["expanded_finding_description"] or finding.get("description") or ""
    full_fact = context["expanded_fact_description"] or ""
    verification = (finding.get("verification") or "").strip()
    verification_detail = (finding.get("verification_detail") or "").strip()

    is_info_or_neg = _is_non_exploitable_observation(finding, fact)

    # Executive summary: concise, complete, never mid-word chopped
    summary_parts = [title]
    if location:
        summary_parts.append(f"({location})")
    lead = full_desc.strip()
    if lead and lead != title:
        summary_text = f"{' '.join(summary_parts)} — {lead}"
    else:
        summary_text = " ".join(summary_parts)

    # Full factual proof combining finding, verification, and linked fact/artifact text
    proof_sections: list[str] = []
    if full_desc:
        proof_sections.append(full_desc)
    if verification:
        proof_sections.append(f"[Verification] {verification}")
    if verification_detail and verification_detail not in full_desc:
        proof_sections.append(f"[Verification Detail] {verification_detail}")
    if full_fact and full_fact[:100] not in full_desc:
        proof_sections.append(f"[Linked Fact {fact['id']}]\n{full_fact}")
    vulnerability_proof = "\n\n".join(proof_sections).strip() or title

    # Structured proof points
    proof_points: list[dict[str, str]] = []
    if location:
        proof_points.append({
            "label": "Target / Location",
            "content": location,
        })
    if verification or verification_detail or (fact and fact.get("test_result")):
        ver_bits = [x for x in (verification, verification_detail) if x]
        if not ver_bits and fact and fact.get("test_result"):
            ver_bits.append(f"test_result={fact['test_result']}")
        proof_points.append({
            "label": "Verification",
            "content": " — ".join(ver_bits),
        })
    if fact and fact.get("test_method"):
        proof_points.append({
            "label": "Test Method",
            "content": str(fact["test_method"]).strip(),
        })
    elif step and step.get("description"):
        proof_points.append({
            "label": "Execution Step",
            "content": str(step["description"]).strip()[:500],
        })
    if context["capabilities"]:
        cap_lines = [
            f"{c['type']}: {c['value_ref']}" + (f" ({c['scope']})" if c.get("scope") else "")
            for c in context["capabilities"]
        ]
        proof_points.append({
            "label": "Acquired Capabilities",
            "content": "; ".join(cap_lines),
        })
    if context["artifacts"]:
        art_summary = ", ".join(f"{a['id']} ({a['byte_length']}B)" for a in context["artifacts"][:5])
        proof_points.append({
            "label": "Evidence Artifacts",
            "content": art_summary,
        })

    # Honest impact & root cause grounded strictly in recorded evidence
    if is_info_or_neg:
        impact = (
            f"Recorded as a [{severity.upper()}] informational or negative observation. "
            "No direct exploitation or privilege escalation was confirmed from this item alone."
        )
        root_cause = (
            "Observed environment/service characteristic or an existing control/patch that prevented exploitation along the tested path."
        )
    else:
        cap_note = ""
        if context["capabilities"]:
            scopes = [c.get("scope") or c["value_ref"] for c in context["capabilities"][:3]]
            cap_note = f" Confirmed acquired capabilities: {', '.join(scopes)}."
        impact = (
            f"Assessed as a [{severity.upper()}] {kind} finding. "
            f"Exploitation along the recorded path compromises confidentiality, integrity, availability, or trust boundaries.{cap_note}"
        )
        root_cause = (
            verification_detail
            or (fact.get("test_question") if fact else None)
            or "Insufficient validation, authorization enforcement, or secret/configuration hardening on the affected surface. Use 'Regenerate with model' for deeper technical synthesis."
        )

    operator_notes: list[str] = []
    if context["source_step_id"] or context["source_worker"]:
        operator_notes.append(
            f"Source: step={context['source_step_id'] or '-'}, worker={context['source_worker'] or '-'}, fact={finding.get('fact_id') or '-'}"
        )
    if fact:
        operator_notes.append(
            f"Fact classification: kind={fact.get('kind')}, test_result={fact.get('test_result') or 'unspecified'}"
        )
    if context["ancestor_facts"]:
        chain = " -> ".join(af["id"] for af in context["ancestor_facts"][-6:])
        operator_notes.append(f"Provenance chain: {chain} -> {finding.get('fact_id') or finding['id']}")
    if context["screenshots"]:
        operator_notes.append(f"Attached screenshots: {len(context['screenshots'])}")

    return {
        "composer_source": "template",
        "composer_model": None,
        "vulnerability_type": _humanize_kind(kind),
        "executive_summary": summary_text,
        "attack_surface": context["attack_surface"],
        "vulnerability_proof": vulnerability_proof,
        "exploit_script": _extract_existing_script(context),
        "proof_points": proof_points,
        "impact": impact,
        "root_cause": str(root_cause).strip(),
        "evidence_highlights": context["evidence_highlights"],
        "remediation": _build_general_remediation(finding, fact, is_info_or_neg),
        "operator_notes": operator_notes,
    }


# ── Model Provider Config & Live LLM Report Composer ─────────────────

def _expand_trusted_env_value(value: object) -> str:
    if value is None:
        return ""
    text = str(value)
    return _ENV_VAR_RE.sub(lambda m: os.environ.get(m.group(1), m.group(0)), text).strip()


def resolve_model_provider_config(dispatch_config: dict[str, Any]) -> ModelProviderConfig:
    """Resolve LLM connection settings from trusted on-disk dispatch.yaml + server env."""
    merged_env: dict[str, str] = {}

    common_env = dispatch_config.get("common_env")
    if isinstance(common_env, dict):
        for k, v in common_env.items():
            if isinstance(k, str):
                merged_env[k] = _expand_trusted_env_value(v)

    workers = dispatch_config.get("workers")
    selected_worker: dict[str, Any] | None = None
    if isinstance(workers, list):
        preferred_name = (os.environ.get("CAIRN_REPORT_MODEL_WORKER") or "").strip()
        if preferred_name:
            for w in workers:
                if isinstance(w, dict) and w.get("name") == preferred_name:
                    selected_worker = w
                    break
        if selected_worker is None:
            for w in workers:
                if not isinstance(w, dict) or not w.get("enabled", True):
                    continue
                if w.get("type", "pi") != "pi":
                    continue
                w_env = w.get("env") if isinstance(w.get("env"), dict) else {}
                if w_env.get("PI_BASE_URL") or w_env.get("PI_MODEL") or merged_env.get("PI_BASE_URL"):
                    selected_worker = w
                    break
        if selected_worker is not None and isinstance(selected_worker.get("env"), dict):
            for k, v in selected_worker["env"].items():
                if isinstance(k, str):
                    expanded = _expand_trusted_env_value(v)
                    if expanded:
                        merged_env[k] = expanded

    def _pick(*env_keys: str, default: str = "") -> str:
        for key in env_keys:
            val = (os.environ.get(key) or "").strip()
            if val and not _ENV_VAR_RE.fullmatch(val):
                return val
        for key in env_keys:
            val = (merged_env.get(key) or "").strip()
            if val and not _ENV_VAR_RE.fullmatch(val):
                return val
        return default

    model = _pick("CAIRN_REPORT_MODEL", "PI_MODEL", "OPENAI_MODEL")
    base_url = _pick("CAIRN_REPORT_BASE_URL", "PI_BASE_URL", "OPENAI_BASE_URL")
    api_key = _pick("CAIRN_REPORT_API_KEY", "PI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY")
    provider_api = _pick(
        "CAIRN_REPORT_PROVIDER_API", "PI_PROVIDER_API", default="openai-completions"
    ).lower()

    if not base_url:
        if (os.environ.get("OPENAI_API_KEY") or "").strip():
            base_url = "https://api.openai.com/v1"
            provider_api = "openai-completions"
        elif (os.environ.get("ANTHROPIC_API_KEY") or "").strip():
            base_url = "https://api.anthropic.com"
            provider_api = "anthropic-messages"

    if not model or not base_url or not api_key:
        raise ReportModelError(
            "Report model provider is not configured (set PI_MODEL, PI_BASE_URL, PI_API_KEY in dispatch.yaml or CAIRN_REPORT_* env vars)",
            status_code=503,
        )

    if any(ch in base_url for ch in ("\r", "\n")):
        raise ReportModelError("Report model base URL must not contain newlines", status_code=503)
    try:
        parsed_url = urlparse(base_url)
        _ = parsed_url.port
    except ValueError as exc:
        raise ReportModelError("Report model base URL must be a valid http(s) URL", status_code=503) from exc
    if parsed_url.scheme not in {"http", "https"} or not parsed_url.netloc:
        raise ReportModelError("Report model base URL must be a valid http(s) URL", status_code=503)

    def _validate_header_string(val: str, field_name: str) -> str:
        if any(ch in val for ch in ("\r", "\n")):
            raise ReportModelError(f"Invalid newline in {field_name}", status_code=503)
        try:
            val.encode("latin-1")
        except UnicodeEncodeError as exc:
            raise ReportModelError(f"Non-ASCII characters are not supported in {field_name}", status_code=503) from exc
        return val

    _validate_header_string(api_key, "API key")

    headers: dict[str, str] = {}
    raw_headers = ""
    for key in ("CAIRN_REPORT_HEADERS_JSON", "PI_PROVIDER_HEADERS_JSON"):
        candidate = (os.environ.get(key) or "").strip()
        if candidate:
            raw_headers = candidate
            break
    if not raw_headers:
        selected_env = (
            selected_worker.get("env")
            if isinstance(selected_worker, dict) and isinstance(selected_worker.get("env"), dict)
            else {}
        )
        for key in ("CAIRN_REPORT_HEADERS_JSON", "PI_PROVIDER_HEADERS_JSON"):
            raw_val = selected_env.get(key) or (common_env.get(key) if isinstance(common_env, dict) else None)
            if raw_val:
                raw_headers = str(raw_val).strip()
                break
    if raw_headers:
        if _ENV_VAR_RE.fullmatch(raw_headers):
            raw_headers = _expand_trusted_env_value(raw_headers)
        if raw_headers and not _ENV_VAR_RE.fullmatch(raw_headers):
            try:
                decoded_headers = json.loads(raw_headers)
                if isinstance(decoded_headers, dict):
                    for hk, hv in decoded_headers.items():
                        if isinstance(hk, str) and isinstance(hv, str) and hk.strip():
                            expanded_val = _expand_trusted_env_value(hv)
                            if expanded_val and _ENV_VAR_RE.fullmatch(expanded_val) is None:
                                headers[_validate_header_string(hk.strip(), "header name")] = _validate_header_string(
                                    expanded_val, "header value"
                                )
            except json.JSONDecodeError as exc:
                raise ReportModelError("Invalid PI_PROVIDER_HEADERS_JSON configuration", status_code=503) from exc

    auth_header = _pick("CAIRN_REPORT_PROVIDER_AUTH_HEADER", "PI_PROVIDER_AUTH_HEADER").lower() in {
        "1",
        "true",
        "yes",
    }
    reasoning = _pick("CAIRN_REPORT_MODEL_REASONING", "PI_MODEL_REASONING").lower() in {
        "1",
        "true",
        "yes",
    }

    max_tokens = DEFAULT_MODEL_MAX_TOKENS
    raw_max = _pick("CAIRN_REPORT_MAX_TOKENS", "PI_MODEL_MAX_TOKENS")
    if raw_max.isdigit():
        configured_max = int(raw_max)
        if configured_max >= 512:
            max_tokens = min(configured_max, 65536)

    timeout_seconds = DEFAULT_MODEL_TIMEOUT_SECONDS
    raw_timeout = _pick("CAIRN_REPORT_TIMEOUT_SECONDS")
    if raw_timeout:
        try:
            parsed_timeout = float(raw_timeout)
            if 5.0 <= parsed_timeout <= 600.0:
                timeout_seconds = parsed_timeout
        except ValueError:
            pass

    return ModelProviderConfig(
        model=model,
        base_url=base_url.rstrip("/"),
        api_key=api_key,
        provider_api=provider_api,
        headers=headers,
        auth_header=auth_header,
        max_tokens=max_tokens,
        reasoning=reasoning,
        timeout_seconds=timeout_seconds,
    )


def _slice_head_tail(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    marker_budget = 40
    if max_chars <= marker_budget + 20:
        return text[:max_chars]
    usable = max_chars - marker_budget
    head = int(usable * 0.6)
    tail = usable - head
    omitted = len(text) - head - tail
    return f"{text[:head]}\n... [omitted {omitted} chars] ...\n{text[-tail:]}"


def _build_model_user_prompt(context: dict[str, Any]) -> str:
    finding = context["finding"]
    fact = context["fact"]
    step = context["step"]

    inlined_artifact_ids = set(_INLINE_ARTIFACT_REF_RE.findall(finding.get("description") or ""))
    if fact:
        inlined_artifact_ids.update(_INLINE_ARTIFACT_REF_RE.findall(fact.get("description") or ""))

    linked_artifacts: list[dict[str, Any]] = []
    for art in context["artifacts"][:4]:
        entry: dict[str, Any] = {
            "id": art["id"],
            "kind": art["kind"],
            "media_type": art["media_type"],
            "byte_length": art["byte_length"],
        }
        if art["id"] in inlined_artifact_ids and art.get("text"):
            entry["inlined_in_description"] = True
        else:
            entry["content"] = _slice_head_tail(art.get("text") or "", 4000)
        linked_artifacts.append(entry)

    payload = {
        "report_language": "English",
        "project": {
            "id": context["project_id"],
            "title": context["project_name"],
            "mode": context["project_mode"],
            "status": context["project_status"],
            "goals": [
                {
                    "id": g["id"],
                    "description": g["description"],
                    "status": g["status"],
                    "completion_description": g.get("completion_description"),
                }
                for g in context["goals"][:6]
            ],
        },
        "finding": {
            "id": finding["id"],
            "kind": finding.get("kind"),
            "severity": finding.get("severity"),
            "title": finding.get("title"),
            "location": finding.get("location"),
            "verification": finding.get("verification"),
            "verification_detail": finding.get("verification_detail"),
            "description": _slice_head_tail(context["expanded_finding_description"], 6000),
            "discovered_at": finding.get("created_at"),
        },
        "linked_fact": (
            {
                "id": fact["id"],
                "kind": fact.get("kind"),
                "test_result": fact.get("test_result"),
                "test_key": fact.get("test_key"),
                "test_question": fact.get("test_question"),
                "test_method": fact.get("test_method"),
                "description": _slice_head_tail(context["expanded_fact_description"], 6000),
            }
            if fact
            else None
        ),
        "producing_step": (
            {
                "id": step["id"],
                "worker": step.get("worker"),
                "description": _slice_head_tail(step.get("description") or "", 2000),
            }
            if step
            else None
        ),
        "linked_artifacts": linked_artifacts,
        "acquired_capabilities": [
            {
                "id": cap["id"],
                "type": cap["type"],
                "value_ref": cap["value_ref"],
                "scope": cap.get("scope"),
                "source_fact_id": cap.get("source_fact_id"),
            }
            for cap in context["capabilities"][:10]
        ],
        "upstream_prerequisite_capabilities": [
            {
                "id": cap["id"],
                "type": cap["type"],
                "value_ref": cap["value_ref"],
                "scope": cap.get("scope"),
                "source_fact_id": cap.get("source_fact_id"),
            }
            for cap in context.get("upstream_capabilities", [])[:8]
        ],
        "provenance_ancestors": [
            {
                "id": af["id"],
                "kind": af.get("kind"),
                "test_result": af.get("test_result"),
                "description": _slice_head_tail(af["description"], 800),
            }
            for af in context["ancestor_facts"][:8]
        ],
        "sibling_project_findings": [
            {
                "id": sf["id"],
                "severity": sf["severity"],
                "kind": sf["kind"],
                "title": sf["title"],
                "location": sf.get("location"),
            }
            for sf in context["sibling_findings"][:15]
        ],
        "attached_screenshots": [s["filename"] for s in context["screenshots"]],
        "consolidated_duplicate_findings": [
            {
                "id": d["id"],
                "title": d["title"],
                "location": d.get("location"),
                "verification": d.get("verification"),
                "verification_detail": _slice_head_tail(d.get("verification_detail") or "", 1500),
                "description": _slice_head_tail(d.get("description") or "", 2000),
                "step_id": d.get("step_id"),
                "fact_id": d.get("fact_id"),
            }
            for d in context.get("consolidated_duplicates", [])[:8]
        ],
    }
    return (
        "Compose a thorough, strictly evidence-grounded technical vulnerability report JSON object "
        "in English for the target finding below.\n\n"
        f"```json\n{json.dumps(payload, ensure_ascii=False, indent=2)}\n```"
    )


def _extract_llm_response_text(provider_api: str, body: dict[str, Any]) -> str:
    if provider_api == "anthropic-messages":
        blocks = body.get("content")
        if isinstance(blocks, list):
            parts = [
                str(block.get("text", ""))
                for block in blocks
                if isinstance(block, dict) and block.get("type") == "text" and block.get("text")
            ]
            if parts:
                return "\n".join(parts).strip()
    if provider_api == "openai-responses":
        output_text = body.get("output_text")
        if isinstance(output_text, str) and output_text.strip():
            return output_text.strip()
        output = body.get("output")
        if isinstance(output, list):
            parts: list[str] = []
            for item in output:
                if not isinstance(item, dict):
                    continue
                contents = item.get("content")
                if not isinstance(contents, list):
                    continue
                for content in contents:
                    if isinstance(content, dict) and isinstance(content.get("text"), str):
                        parts.append(content["text"])
            if parts:
                return "\n".join(parts).strip()

    choices = body.get("choices")
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, dict):
            message = first.get("message")
            if isinstance(message, dict):
                content = message.get("content")
                if isinstance(content, str) and content.strip():
                    return content.strip()
                if isinstance(content, list):
                    parts = [
                        str(part.get("text", ""))
                        for part in content
                        if isinstance(part, dict) and part.get("text")
                    ]
                    if parts:
                        return "\n".join(parts).strip()
            text = first.get("text")
            if isinstance(text, str) and text.strip():
                return text.strip()
    raise ReportModelError("Model response contained no usable text content", status_code=502)


def _invoke_model_provider(config: ModelProviderConfig, system_prompt: str, user_prompt: str) -> str:
    headers = {"Content-Type": "application/json", **config.headers}
    has_auth = any(k.lower() == "authorization" for k in headers)
    has_x_api_key = any(k.lower() == "x-api-key" for k in headers)

    if config.provider_api == "anthropic-messages":
        url = (
            f"{config.base_url}/messages"
            if config.base_url.endswith("/v1")
            else f"{config.base_url}/v1/messages"
        )
        headers.setdefault("anthropic-version", "2023-06-01")
        if config.auth_header:
            if not has_auth:
                headers["Authorization"] = f"Bearer {config.api_key}"
        elif not has_x_api_key:
            headers["x-api-key"] = config.api_key
        payload: dict[str, Any] = {
            "model": config.model,
            "max_tokens": config.max_tokens,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }
    elif config.provider_api == "openai-responses":
        url = f"{config.base_url}/responses"
        if not has_auth:
            headers["Authorization"] = f"Bearer {config.api_key}"
        payload = {
            "model": config.model,
            "instructions": system_prompt,
            "input": user_prompt,
            "max_output_tokens": config.max_tokens,
        }
    else:
        url = f"{config.base_url}/chat/completions"
        if not has_auth:
            headers["Authorization"] = f"Bearer {config.api_key}"
        payload = {
            "model": config.model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            "max_tokens": config.max_tokens,
        }
        if not config.reasoning:
            payload["temperature"] = 0.2

    try:
        response = requests.post(
            url,
            headers=headers,
            json=payload,
            timeout=config.timeout_seconds,
            allow_redirects=False,
        )
    except requests.Timeout as exc:
        LOG.warning("report model request timed out model=%s timeout=%s", config.model, config.timeout_seconds)
        raise ReportModelError(
            f"Report model request timed out after {int(config.timeout_seconds)}s",
            status_code=504,
        ) from exc
    except (requests.RequestException, UnicodeEncodeError) as exc:
        LOG.warning("report model connection failed model=%s error=%s", config.model, type(exc).__name__)
        raise ReportModelError(
            f"Failed to connect to report model endpoint ({type(exc).__name__})",
            status_code=502,
        ) from exc

    if response.status_code >= 300 and response.status_code < 400:
        raise ReportModelError(
            f"Report model endpoint returned unexpected redirect (HTTP {response.status_code})",
            status_code=502,
        )

    if response.status_code >= 400:
        detail = ""
        try:
            err_json = response.json()
            if isinstance(err_json, dict):
                err_obj = err_json.get("error")
                if isinstance(err_obj, dict) and isinstance(err_obj.get("message"), str):
                    detail = err_obj["message"]
                elif isinstance(err_json.get("message"), str):
                    detail = err_json["message"]
                elif isinstance(err_json.get("detail"), str):
                    detail = err_json["detail"]
        except ValueError:
            pass
        safe_detail = detail[:200].strip() if detail else ""
        LOG.warning(
            "report model upstream error model=%s status=%d", config.model, response.status_code
        )
        msg = (
            f"Report model returned HTTP {response.status_code}: {safe_detail}"
            if safe_detail
            else f"Report model returned HTTP {response.status_code}"
        )
        raise ReportModelError(msg, status_code=502)

    try:
        body = response.json()
    except ValueError as exc:
        raise ReportModelError("Report model returned non-JSON HTTP response", status_code=502) from exc
    if not isinstance(body, dict):
        raise ReportModelError("Report model returned unexpected JSON payload", status_code=502)
    return _extract_llm_response_text(config.provider_api, body)


def _parse_model_report_json(
    raw_text: str,
    *,
    preferred_keys: tuple[str, ...] = ("executive_summary", "vulnerability_proof"),
) -> dict[str, Any]:
    cleaned = _THINK_BLOCK_RE.sub("", raw_text or "").strip()
    if not cleaned:
        raise ReportModelError("Report model returned an empty draft", status_code=502)
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass

    # Try fenced JSON blocks (newest first), preferring blocks with expected keys.
    fenced_fallback: dict[str, Any] | None = None
    for lang, block in reversed(_CODE_FENCE_RE.findall(cleaned)):
        if lang.lower() in {"", "json"}:
            try:
                obj = json.loads(block.strip())
                if isinstance(obj, dict):
                    if not preferred_keys or any(key in obj for key in preferred_keys):
                        return obj
                    if fenced_fallback is None:
                        fenced_fallback = obj
            except json.JSONDecodeError:
                continue

    # Fallback: scan balanced top-level JSON objects from the end, preferring
    # objects containing expected schema keys (and otherwise the widest dict).
    decoder = json.JSONDecoder()
    fallback_obj: dict[str, Any] | None = None
    fallback_span = -1
    for idx in range(len(cleaned) - 1, -1, -1):
        if cleaned[idx] != "{":
            continue
        try:
            obj, end = decoder.raw_decode(cleaned, idx)
            if isinstance(obj, dict):
                if preferred_keys and any(key in obj for key in preferred_keys):
                    return obj
                span = end - idx
                if span > fallback_span:
                    fallback_obj = obj
                    fallback_span = span
        except json.JSONDecodeError:
            continue
    if fenced_fallback is not None:
        return fenced_fallback
    if fallback_obj is not None:
        return fallback_obj
    raise ReportModelError("Report model did not return a valid JSON report draft", status_code=502)


def _normalize_str(value: object, fallback: str = "") -> str:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return fallback


def _normalize_str_list(value: object, fallback: list[str]) -> list[str]:
    if isinstance(value, list):
        items = [
            str(item).strip()
            for item in value
            if not isinstance(item, bool) and isinstance(item, (str, int, float)) and str(item).strip()
        ]
        if items:
            return items
    elif isinstance(value, str) and value.strip():
        lines = [line.lstrip("-*• ").strip() for line in value.splitlines() if line.strip()]
        if lines:
            return lines
    return list(fallback)


def _normalize_proof_points(value: object, fallback: list[dict[str, str]]) -> list[dict[str, str]]:
    if not isinstance(value, list):
        return list(fallback)
    points: list[dict[str, str]] = []
    for entry in value:
        if isinstance(entry, dict):
            label = str(entry.get("label") or entry.get("title") or "").strip()
            content = str(entry.get("content") or entry.get("detail") or entry.get("value") or "").strip()
            if label and content:
                points.append({"label": label, "content": content})
        elif isinstance(entry, str) and entry.strip():
            points.append({"label": "Proof", "content": entry.strip()})
    return points or list(fallback)


def _normalize_exploit_script(value: object) -> str:
    if not isinstance(value, str):
        return ""
    stripped = value.strip()
    if not stripped or stripped.lower() in {"none", "n/a", "null"}:
        return ""
    fence_match = re.fullmatch(r"```([A-Za-z0-9_+-]*)[ \t]*\r?\n(.*?)```", stripped, re.DOTALL)
    if fence_match:
        lang = fence_match.group(1).strip() or "text"
        inner = fence_match.group(2).strip()
        return f"```{lang}\n{inner}\n```" if inner else ""
    return stripped


def normalize_model_report(
    raw_obj: dict[str, Any], template_fallback: dict[str, Any], model_name: str
) -> dict[str, Any]:
    # Require substantive model-authored content rather than accepting an empty shell.
    has_substance = any(
        isinstance(raw_obj.get(field), str) and len(raw_obj[field].strip()) >= 15
        for field in ("executive_summary", "vulnerability_proof", "impact", "root_cause")
    )
    if not has_substance:
        raise ReportModelError("Report model returned an incomplete draft", status_code=502)

    return {
        "composer_source": "model",
        "composer_model": model_name,
        "vulnerability_type": _normalize_str(
            raw_obj.get("vulnerability_type"), template_fallback["vulnerability_type"]
        ),
        "executive_summary": _normalize_str(
            raw_obj.get("executive_summary"), template_fallback["executive_summary"]
        ),
        "attack_surface": _normalize_str_list(
            raw_obj.get("attack_surface"), template_fallback["attack_surface"]
        ),
        "vulnerability_proof": _normalize_str(
            raw_obj.get("vulnerability_proof"), template_fallback["vulnerability_proof"]
        ),
        "exploit_script": _normalize_exploit_script(raw_obj.get("exploit_script")),
        "proof_points": _normalize_proof_points(
            raw_obj.get("proof_points"), template_fallback["proof_points"]
        ),
        "impact": _normalize_str(raw_obj.get("impact"), template_fallback["impact"]),
        "root_cause": _normalize_str(raw_obj.get("root_cause"), template_fallback["root_cause"]),
        "evidence_highlights": _normalize_str_list(
            raw_obj.get("evidence_highlights"), template_fallback["evidence_highlights"]
        ),
        "remediation": _normalize_str_list(
            raw_obj.get("remediation"), template_fallback["remediation"]
        ),
        "operator_notes": _normalize_str_list(
            raw_obj.get("operator_notes"), template_fallback["operator_notes"]
        ),
    }


def get_cached_model_report(
    conn: sqlite3.Connection, project_id: str, finding_id: str
) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT source, model, report_json FROM vulnerability_reports WHERE project_id=? AND finding_id=?",
        (project_id, finding_id),
    ).fetchone()
    if row is None:
        return None
    try:
        payload = json.loads(row["report_json"])
    except (ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    payload["composer_source"] = row["source"] or "model"
    payload["composer_model"] = row["model"]
    return payload


def save_cached_model_report(
    conn: sqlite3.Connection,
    project_id: str,
    finding_id: str,
    report: dict[str, Any],
    evidence_fingerprint: str,
) -> None:
    conn.execute(
        "INSERT INTO vulnerability_reports(project_id, finding_id, source, model, report_json, evidence_fingerprint, updated_at) "
        "VALUES(?,?,?,?,?,?,?) "
        "ON CONFLICT(project_id, finding_id) DO UPDATE SET "
        "source=excluded.source, model=excluded.model, report_json=excluded.report_json, "
        "evidence_fingerprint=excluded.evidence_fingerprint, updated_at=excluded.updated_at",
        (
            project_id,
            finding_id,
            report.get("composer_source") or "model",
            report.get("composer_model"),
            json.dumps(report, ensure_ascii=False),
            evidence_fingerprint,
            utcnow(),
        ),
    )


def compose_model_report(
    context: dict[str, Any], dispatch_config: dict[str, Any]
) -> dict[str, Any]:
    template_fallback = compose_template_report(context)
    provider = resolve_model_provider_config(dispatch_config)
    user_prompt = _build_model_user_prompt(context)
    raw_text = _invoke_model_provider(provider, _REPORT_SYSTEM_PROMPT, user_prompt)
    parsed = _parse_model_report_json(raw_text)
    return normalize_model_report(parsed, template_fallback, provider.model)


# ── Markdown / CSV / JSON Exporters ──────────────────────────────────

def _strip_script_fences(script: str) -> str:
    stripped = script.strip()
    match = re.fullmatch(r"```[A-Za-z0-9_+-]*[ \t]*\r?\n(.*?)```", stripped, re.DOTALL)
    if match:
        return match.group(1).strip()
    return stripped


def _split_script_fence(script: str) -> tuple[str, str]:
    stripped = script.strip()
    match = re.fullmatch(r"```([A-Za-z0-9_+-]*)[ \t]*\r?\n(.*?)```", stripped, re.DOTALL)
    if match:
        lang = match.group(1).strip() or "text"
        return lang, match.group(2).strip()
    return "text", stripped


def render_vulnerabilities_markdown(
    bundles: list[tuple[dict[str, Any], dict[str, Any]]], title: str = "Vulnerability Report"
) -> str:
    sorted_bundles = sorted(
        bundles,
        key=lambda pair: (
            SEVERITY_RANK.get((pair[0]["finding"].get("severity") or "info").lower(), 9),
            pair[0]["project_id"],
            pair[0]["finding"]["id"],
        ),
    )
    counts = {k: 0 for k in ("critical", "high", "medium", "low", "info")}
    for ctx, _ in sorted_bundles:
        sev = (ctx["finding"].get("severity") or "info").lower()
        counts[sev] = counts.get(sev, 0) + 1

    lines: list[str] = [
        f"# {title}",
        "",
        f"- Generated: {utcnow()}",
        f"- Total Findings: {len(sorted_bundles)}",
        f"- Severity Breakdown: Critical {counts['critical']} · High {counts['high']} · Medium {counts['medium']} · Low {counts['low']} · Info {counts['info']}",
        "",
        "## Summary Table",
        "",
        "| ID | Project | Severity | Status | Title | Target |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    def _md_cell(value: object) -> str:
        return " ".join(str(value or "").splitlines()).replace("|", "\\|").strip() or "-"

    for ctx, _ in sorted_bundles:
        f = ctx["finding"]
        vid = make_vulnerability_id(ctx["project_id"], f["id"])
        sev = (f.get("severity") or "info").upper()
        st = f.get("review_status") or "confirmed"
        lines.append(
            f"| `{vid}` | {_md_cell(ctx['project_name'])} | **{sev}** | {st} | "
            f"{_md_cell(f.get('title'))} | {_md_cell(f.get('location'))} |"
        )

    for idx, (ctx, report) in enumerate(sorted_bundles, start=1):
        f = ctx["finding"]
        vid = make_vulnerability_id(ctx["project_id"], f["id"])
        sev = (f.get("severity") or "info").upper()
        lines.extend([
            "",
            "---",
            "",
            f"## {idx}. [{sev}] {f['title']}",
            "",
            f"- **ID**: `{vid}`",
            f"- **Project**: {ctx['project_name']} (`{ctx['project_id']}`)",
            f"- **Category**: {report.get('vulnerability_type') or f.get('kind')}",
            f"- **Review Status**: {f.get('review_status') or 'confirmed'}",
            f"- **Source Step / Fact**: `{ctx['source_step_id'] or '-'}` / `{f.get('fact_id') or '-'}` (Worker: `{ctx['source_worker'] or '-'}`)",
            f"- **Discovered At**: {f.get('created_at') or '-'}",
        ])
        if report.get("composer_source") == "model":
            lines.append(f"- **Report Source**: Model ({report.get('composer_model') or 'configured'})")
        if ctx.get("curation") and ctx["curation"].get("evidence_status"):
            ev_line = f"- **Evidence Audit**: {ctx['curation']['evidence_status']}"
            if ctx["curation"].get("rationale"):
                ev_line += f" — {ctx['curation']['rationale']}"
            lines.append(ev_line)
        if ctx.get("consolidated_duplicates"):
            dup_refs = ", ".join(f"`{d['id']}`" for d in ctx["consolidated_duplicates"])
            lines.append(f"- **Consolidated Duplicates**: {dup_refs}")
        if report.get("attack_surface"):
            lines.append(f"- **Attack Surface**: {', '.join(f'`{s}`' for s in report['attack_surface'])}")

        lines.extend(["", "### Executive Summary", "", report.get("executive_summary") or ""])
        lines.extend(["", "### Vulnerability Proof", "", report.get("vulnerability_proof") or ""])

        if ctx.get("consolidated_duplicates"):
            extra_proofs = []
            for d in ctx["consolidated_duplicates"]:
                corr = _duplicate_corroborating_text(
                    d, f, primary_expanded_desc=ctx.get("expanded_finding_description") or ""
                )
                if corr:
                    formatted_corr = "\n  ".join(corr.splitlines())
                    extra_proofs.append(
                        f"- `{d['id']}` ({d.get('step_id') or '-'} / {d.get('fact_id') or '-'}): {formatted_corr}"
                    )
            if extra_proofs:
                lines.extend(["", "### Corroborating Evidence", "", *extra_proofs])

        if report.get("exploit_script"):
            fence_lang, clean_code = _split_script_fence(report["exploit_script"])
            if clean_code:
                lines.extend(["", "### Reproduction Script", "", f"```{fence_lang}", clean_code, "```"])

        if report.get("proof_points"):
            lines.extend(["", "### Proof Points", ""])
            for pt in report["proof_points"]:
                lines.append(f"- **{pt['label']}**: {pt['content']}")

        lines.extend(["", "### Impact", "", report.get("impact") or ""])
        lines.extend(["", "### Root Cause", "", report.get("root_cause") or ""])

        if report.get("evidence_highlights"):
            lines.extend(["", "### Evidence Highlights", ""])
            for item in report["evidence_highlights"]:
                lines.append(f"- {item}")

        if report.get("remediation"):
            lines.extend(["", "### Remediation", ""])
            for item in report["remediation"]:
                lines.append(f"- {item}")

        if ctx["proof_packets"]:
            lines.extend(["", "### Proof Packets", ""])
            for pkt in ctx["proof_packets"]:
                lines.append(f"#### {pkt['title']}")
                if pkt.get("request"):
                    lines.extend(["", "```text", pkt["request"], "```"])
                if pkt.get("response"):
                    lines.extend(["", "```text", pkt["response"], "```"])
                lines.append("")

        if report.get("operator_notes"):
            lines.extend(["", "### Operator Notes", ""])
            for note in report["operator_notes"]:
                lines.append(f"- {note}")

    return "\n".join(lines).rstrip() + "\n"


def render_vulnerabilities_csv(bundles: list[tuple[dict[str, Any], dict[str, Any]]]) -> str:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "id",
        "project_id",
        "project_name",
        "severity",
        "status",
        "kind",
        "title",
        "location",
        "fact_id",
        "source_step_id",
        "discovered_at",
        "executive_summary",
        "impact",
        "remediation",
    ])
    for ctx, report in bundles:
        f = ctx["finding"]
        writer.writerow([
            make_vulnerability_id(ctx["project_id"], f["id"]),
            ctx["project_id"],
            ctx["project_name"],
            f.get("severity") or "info",
            f.get("review_status") or "confirmed",
            f.get("kind") or "",
            f.get("title") or "",
            f.get("location") or "",
            f.get("fact_id") or "",
            ctx["source_step_id"] or "",
            f.get("created_at") or "",
            report.get("executive_summary") or "",
            report.get("impact") or "",
            " | ".join(report.get("remediation") or []),
        ])
    return buf.getvalue()


def render_project_markdown_report(
    conn: sqlite3.Connection,
    project_results: dict[str, Any],
    facts: list[dict[str, Any]],
    *,
    curated: bool = True,
    include_all_facts: bool = False,
) -> str:
    limit = 240

    def plain_text(text: str) -> str:
        return " ".join(_INLINE_ARTIFACT_REF_RE.sub("", text).split())

    def clip(text: str) -> str:
        return text if len(text) <= limit else text[:limit - 1].rstrip()

    def render_preview(text: str) -> str:
        return clip(text) + ("…" if len(text) > limit else "")

    def passage(text: str) -> re.Pattern[str]:
        return re.compile(rf"(?<!\w){re.escape(text)}(?!\w)")

    def display_text(value: str | None, *included_in: str) -> str:
        raw = str(value or "")
        if include_all_facts:
            return raw
        refs = dict.fromkeys(_INLINE_ARTIFACT_REF_RE.findall(raw))
        text = render_preview(plain_text(raw))
        if text and any(
            text == render_preview(plain_text(other))
            and set(refs).issubset(_INLINE_ARTIFACT_REF_RE.findall(other))
            for other in included_in
        ):
            return ""
        # Neutralize block openers without double-escaping entities in links.
        text = text.replace("<", "&lt;").replace("`", "&#96;").replace("~", "&#126;")
        return " ".join([text, *(f"[Artifact {ref}]" for ref in refs)]).lstrip()

    project = project_results["project"]
    project_id = project["id"]
    lines = [f"# {project['title']}", ""]
    for goal in project_results["goals"]:
        lines.extend([
            f"## Goal: {goal['description']}",
            f"Status: {goal['status']}",
        ])
        if goal.get("completion_description"):
            lines.extend(["", "### Result", goal["completion_description"]])
        lines.append("")

    # Load all structured findings with full context + cached model drafts
    finding_rows = conn.execute(
        "SELECT id, COALESCE(review_status, 'confirmed') AS review_status "
        "FROM findings WHERE project_id=? ORDER BY created_at ASC, id ASC",
        (project_id,),
    ).fetchall()
    curations = load_project_curations(conn, project_id) if curated else {}
    active_ids = {r["id"] for r in finding_rows if r["review_status"] != "ignored"}
    confirmed_bundles: list[tuple[dict[str, Any], dict[str, Any]]] = []
    ignored_titles: list[str] = []
    for row in finding_rows:
        if curated and row["review_status"] != "ignored":
            eff_canon = get_effective_canonical_id(
                conn,
                project_id,
                row["id"],
                curations=curations,
                active_ids=active_ids,
            )
            if eff_canon is not None:
                continue
        ctx = load_finding_context(
            conn,
            project_id,
            row["id"],
            include_curated_duplicates=curated,
        )
        if ctx["finding"]["review_status"] == "ignored":
            ignored_titles.append(f"[{ctx['finding']['severity']}] {ctx['finding']['title']} (`{row['id']}`)")
            continue
        draft = get_cached_model_report(conn, project_id, row["id"]) or compose_template_report(ctx)
        confirmed_bundles.append((ctx, draft))

    confirmed_bundles.sort(
        key=lambda pair: (
            SEVERITY_RANK.get((pair[0]["finding"].get("severity") or "info").lower(), 9),
            pair[0]["finding"]["id"],
        )
    )

    capabilities = conn.execute(
        "SELECT id, type, value_ref, scope, source_fact_id, status FROM capabilities "
        "WHERE project_id=? ORDER BY acquired_at ASC, id ASC",
        (project_id,),
    ).fetchall()
    supporting_facts = facts
    if not include_all_facts:
        linked_fact_ids = {"origin"}
        for ctx, _ in confirmed_bundles:
            if ctx["finding"].get("fact_id"):
                linked_fact_ids.add(ctx["finding"]["fact_id"])
            for dup in ctx.get("consolidated_duplicates") or []:
                if dup.get("fact_id"):
                    linked_fact_ids.add(dup["fact_id"])
        linked_fact_ids.update(cap["source_fact_id"] for cap in capabilities if cap["source_fact_id"])
        linked_fact_ids.update(
            row["fact_id"] for row in conn.execute(
                "SELECT fact_id FROM goal_sources WHERE project_id=?", (project_id,)
            ) if row["fact_id"]
        )
        supporting_facts = []
        for fact in facts:
            kind = str(fact.get("kind") or "").lower()
            test_res = str(fact.get("test_result") or "").lower()
            if (
                fact["id"] in linked_fact_ids
                or test_res == "supported"
                or (
                    kind not in ("negative_result", "execution_error")
                    and test_res not in ("not_observed", "inconclusive", "execution_error")
                )
            ):
                supporting_facts.append(fact)

    lines.append("## Key Findings")
    if confirmed_bundles:
        counts = {k: 0 for k in ("critical", "high", "medium", "low", "info")}
        for ctx, _ in confirmed_bundles:
            sev = (ctx["finding"].get("severity") or "info").lower()
            counts[sev] = counts.get(sev, 0) + 1
        lines.append(
            f"Confirmed Findings: {len(confirmed_bundles)} "
            f"(Critical {counts['critical']}, High {counts['high']}, Medium {counts['medium']}, Low {counts['low']}, Info {counts['info']})"
        )
        lines.append("")
        for idx, (ctx, report) in enumerate(confirmed_bundles, start=1):
            f = ctx["finding"]
            sev = (f.get("severity") or "info").lower()
            lines.append(f"### {idx}. [{sev}] {f['title']} (`{f['id']}`)")
            if f.get("location"):
                lines.append(f"- **Target**: `{f['location']}`")
            if f.get("fact_id"):
                lines.append(f"- **Linked Fact**: `{f['fact_id']}`")
            description = f.get("description") or ""
            verification = f.get("verification") or ""
            ver_detail = (f.get("verification_detail") or "").strip()
            if not include_all_facts:
                refs = _INLINE_ARTIFACT_REF_RE.findall(description)
                description = plain_text(description)
                # End a plain summary before long evidence that crosses its cutoff.
                # Do not edit links, fences, or emphasized prose; allow identifier underscores.
                if not re.search(r"[\[<`*~\\]|(?<!\w)_|_(?!\w)", description):
                    end = cutoff = len(clip(description))
                    for value in (verification, ver_detail):
                        note = plain_text(value)
                        if len(note) > limit // 2:
                            for match in passage(note).finditer(description):
                                if match.start() < end < match.end():
                                    end = match.start()
                    if end < cutoff:
                        description = description[:end].rstrip() + "…"
                description = " ".join([description, *(f"[Full output: artifact/{ref}]" for ref in refs)]).strip()
            shown = [description]
            if verification_text := display_text(verification, *shown):
                lines.append(f"- **Verification**: {verification_text}")
                shown.append(verification)
            curation = ctx.get("curation") or {}
            if curation.get("evidence_status"):
                ev_line = f"- **Evidence Audit**: {curation['evidence_status']}"
                if curation.get("rationale"):
                    ev_line += f" — {display_text(curation['rationale'])}"
                lines.append(ev_line)
            if ctx.get("consolidated_duplicates"):
                dup_refs = ", ".join(f"`{d['id']}`" for d in ctx["consolidated_duplicates"])
                lines.append(f"- **Consolidated Duplicates**: {dup_refs}")
            lines.append("")
            if not include_all_facts:
                if summary := display_text(description):
                    lines.append(summary)
                if detail_text := display_text(ver_detail, *shown):
                    lines.append(f"[Verification Detail] {detail_text}")
                    shown.append(ver_detail)
            else:
                lines.append(report.get("vulnerability_proof") or ctx["expanded_finding_description"])
            if ctx.get("consolidated_duplicates"):
                extra_proofs = []
                for d in ctx["consolidated_duplicates"]:
                    corr = _duplicate_corroborating_text(
                        d, f, primary_expanded_desc=ctx.get("expanded_finding_description") or ""
                    )
                    if corr:
                        formatted_corr = "\n  ".join(display_text(corr).splitlines())
                        extra_proofs.append(
                            f"- `{d['id']}` ({d.get('step_id') or '-'} / {d.get('fact_id') or '-'}): {formatted_corr}"
                        )
                if extra_proofs:
                    lines.extend(["", "**Corroborating Evidence**:", *extra_proofs])
            if include_all_facts and report.get("exploit_script"):
                fence_lang, clean_code = _split_script_fence(report["exploit_script"])
                if clean_code:
                    lines.extend(["", f"```{fence_lang}", clean_code, "```"])
            if report.get("impact"):
                lines.extend(["", f"**Impact**: {display_text(report['impact'])}"])
            if root_cause := display_text(report.get("root_cause"), *shown):
                lines.extend(["", f"**Root Cause**: {root_cause}"])
            if report.get("remediation"):
                lines.append("")
                lines.append("**Remediation**:")
                for rem in report["remediation"]:
                    lines.append(f"- {display_text(rem)}")
            lines.append("")
    else:
        entries = project_results.get("key_findings") or []
        if include_all_facts:
            fallback = [f"- {entry['description']}" for entry in entries]
        else:
            # The API preview may already have clipped an inline artifact reference.
            supporting_text = {fact["id"]: fact.get("description") for fact in supporting_facts}
            fallback = [
                f"- {display_text(supporting_text[entry['id']])}"
                for entry in entries if entry["id"] in supporting_text
            ]
        lines.extend(fallback or ["- None recorded"])

    if capabilities:
        lines.extend(["", "## Acquired Capabilities"])
        for cap in capabilities:
            scope = f" — {cap['scope']}" if cap["scope"] else ""
            lines.append(
                f"- `{cap['id']}` [{cap['type']}] `{cap['value_ref']}`{scope} (from `{cap['source_fact_id'] or '-'}`)"
            )

    if ignored_titles:
        lines.extend(["", "## Ignored Findings"])
        for item in ignored_titles:
            lines.append(f"- {item}")

    if include_all_facts:
        artifact_rows = conn.execute(
            "SELECT id, media_type, content FROM artifacts WHERE project_id=?",
            (project_id,),
        ).fetchall()
        art_map = {
            r["id"]: _decode_artifact_text(r)
            for r in artifact_rows
            if (r["media_type"] or "").startswith("text/") or "json" in (r["media_type"] or "")
        }
        lines.extend(["", "## All Facts"])
        for fact in facts:
            expanded = _expand_inline_artifacts(fact.get("description") or "", art_map)
            lines.append(f"- [{fact['id']}] {expanded}")
    else:
        lines.extend(["", "## Supporting Facts"])
        for fact in supporting_facts:
            lines.append(f"- [{fact['id']}] {display_text(fact.get('description'))}".rstrip())
        omitted_count = len(facts) - len(supporting_facts)
        if omitted_count:
            lines.extend(["", f"_Omitted {omitted_count} negative/inconclusive exploration facts._"])
        lines.extend(["", "_Use `include_all_facts=true` for full Fact text and finding proof._"])

    return "\n".join(lines).rstrip() + "\n"


# ── Pure-Python Safe OOXML (.docx) Template & Report Generator ───────

_W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
_R_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_WP_NS = "http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"
_A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
_PIC_NS = "http://schemas.openxmlformats.org/drawingml/2006/picture"
_CT_NS = "http://schemas.openxmlformats.org/package/2006/content-types"
_REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
_IMAGE_REL_TYPE = "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image"


def _xml_safe(text: str) -> str:
    return _XML_ILLEGAL_CHARS_RE.sub("", text or "")


def _safe_parse_xml(raw: bytes) -> ET.Element:
    """Parse XML while forbidding DTDs / entity expansion across all XML encodings."""
    parser = expat.ParserCreate()

    def _forbid(*_args: object) -> None:
        raise ValueError("XML DTD/entity declarations are not allowed in DOCX templates")

    parser.StartDoctypeDeclHandler = _forbid
    parser.EntityDeclHandler = _forbid
    parser.UnparsedEntityDeclHandler = _forbid
    try:
        parser.Parse(raw, True)
    except expat.ExpatError as exc:
        raise ValueError("Malformed XML in DOCX template") from exc
    return ET.fromstring(raw)


def _read_zip_member_bounded(zf: zipfile.ZipFile, info: zipfile.ZipInfo, remaining: int) -> bytes:
    chunks: list[bytes] = []
    read_total = 0
    with zf.open(info, "r") as handle:
        while True:
            chunk = handle.read(65536)
            if not chunk:
                break
            read_total += len(chunk)
            if read_total > remaining:
                raise HTTPException(422, "DOCX template uncompressed size exceeds safety limit")
            chunks.append(chunk)
    return b"".join(chunks)


def validate_docx_template(raw_bytes: bytes) -> dict[str, bytes]:
    if not raw_bytes:
        raise HTTPException(422, "Template file is empty")
    if len(raw_bytes) > MAX_DOCX_UPLOAD_BYTES:
        raise HTTPException(422, "Template file exceeds 20 MiB size limit")
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            infos = zf.infolist()
            if len(infos) > MAX_DOCX_ENTRIES:
                raise HTTPException(422, "DOCX template exceeds maximum archive entry limit")
            total_uncompressed = 0
            files: dict[str, bytes] = {}
            for info in infos:
                name = info.filename
                if name.startswith("/") or "\\" in name or ".." in name.split("/"):
                    raise HTTPException(422, "Invalid DOCX archive path")
                if info.is_dir():
                    continue
                if info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
                    raise HTTPException(422, "Unsupported DOCX archive compression")
                remaining = MAX_DOCX_UNCOMPRESSED_BYTES - total_uncompressed
                if remaining < 0:
                    raise HTTPException(422, "DOCX template uncompressed size exceeds safety limit")
                data = _read_zip_member_bounded(zf, info, remaining)
                total_uncompressed += len(data)
                files[name] = data
            if "word/document.xml" not in files or "[Content_Types].xml" not in files:
                raise HTTPException(422, "File is not a valid DOCX document")
            doc_root = _safe_parse_xml(files["word/document.xml"])
            if doc_root.find(f"{{{_W_NS}}}body") is None:
                raise HTTPException(422, "DOCX template is missing document body")
            _safe_parse_xml(files["[Content_Types].xml"])
            if "word/_rels/document.xml.rels" in files:
                _safe_parse_xml(files["word/_rels/document.xml.rels"])
            return files
    except HTTPException:
        raise
    except (
        zipfile.BadZipFile,
        ET.ParseError,
        OSError,
        RuntimeError,
        zlib.error,
        EOFError,
        struct.error,
        NotImplementedError,
        ValueError,
    ) as exc:
        raise HTTPException(422, "Invalid DOCX template file") from exc


def validate_screenshot_bytes(raw_bytes: bytes, declared_mime: str = "") -> str:
    if not raw_bytes:
        raise HTTPException(422, "Screenshot file is empty")
    if len(raw_bytes) > MAX_SCREENSHOT_BYTES:
        raise HTTPException(422, "Screenshot exceeds 10 MiB size limit")
    if raw_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if raw_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    raise HTTPException(422, "Only PNG and JPEG screenshots are supported")


def _image_dimensions(raw_bytes: bytes, mime_type: str) -> tuple[int, int]:
    """Return (width_px, height_px) from PNG/JPEG headers with safe fallback."""
    if mime_type == "image/png" and len(raw_bytes) >= 24:
        w, h = struct.unpack(">II", raw_bytes[16:24])
        if w > 0 and h > 0:
            return w, h
    elif mime_type == "image/jpeg":
        idx = 2
        length = len(raw_bytes)
        while idx + 9 < length:
            if raw_bytes[idx] != 0xFF:
                break
            marker = raw_bytes[idx + 1]
            idx += 2
            if marker in {0xD8, 0xD9, 0x01} or (0xD0 <= marker <= 0xD7):
                continue
            if idx + 2 > length:
                break
            seg_len = struct.unpack(">H", raw_bytes[idx : idx + 2])[0]
            if marker in {0xC0, 0xC1, 0xC2} and idx + 7 < length:
                h, w = struct.unpack(">HH", raw_bytes[idx + 3 : idx + 7])
                if w > 0 and h > 0:
                    return w, h
            if seg_len < 2:
                break
            idx += seg_len
    return (1200, 750)


def _w_el(tag: str, attrib: dict[str, str] | None = None) -> ET.Element:
    return ET.Element(f"{{{_W_NS}}}{tag}", attrib or {})


def _docx_paragraph(
    text: str,
    *,
    bold: bool = False,
    font_size_half_pt: int | None = None,
    color: str | None = None,
    monospace: bool = False,
    space_before: int = 40,
    space_after: int = 80,
    style: str | None = None,
) -> ET.Element:
    p = _w_el("p")
    ppr = ET.SubElement(p, f"{{{_W_NS}}}pPr")
    if style:
        ET.SubElement(ppr, f"{{{_W_NS}}}pStyle", {f"{{{_W_NS}}}val": style})
    ET.SubElement(
        ppr,
        f"{{{_W_NS}}}spacing",
        {f"{{{_W_NS}}}before": str(space_before), f"{{{_W_NS}}}after": str(space_after)},
    )
    if monospace:
        ET.SubElement(
            ppr,
            f"{{{_W_NS}}}shd",
            {f"{{{_W_NS}}}val": "clear", f"{{{_W_NS}}}color": "auto", f"{{{_W_NS}}}fill": "F3F4F6"},
        )

    lines = _xml_safe(text).split("\n")
    for idx, line in enumerate(lines):
        r = ET.SubElement(p, f"{{{_W_NS}}}r")
        rpr = ET.SubElement(r, f"{{{_W_NS}}}rPr")
        if bold:
            ET.SubElement(rpr, f"{{{_W_NS}}}b")
        if font_size_half_pt:
            ET.SubElement(rpr, f"{{{_W_NS}}}sz", {f"{{{_W_NS}}}val": str(font_size_half_pt)})
            ET.SubElement(rpr, f"{{{_W_NS}}}szCs", {f"{{{_W_NS}}}val": str(font_size_half_pt)})
        if color:
            ET.SubElement(rpr, f"{{{_W_NS}}}color", {f"{{{_W_NS}}}val": color})
        if monospace:
            ET.SubElement(
                rpr,
                f"{{{_W_NS}}}rFonts",
                {
                    f"{{{_W_NS}}}ascii": "Consolas",
                    f"{{{_W_NS}}}hAnsi": "Consolas",
                    f"{{{_W_NS}}}cs": "Consolas",
                },
            )
        t = ET.SubElement(r, f"{{{_W_NS}}}t")
        t.set("{http://www.w3.org/XML/1998/namespace}space", "preserve")
        t.text = line
        if idx < len(lines) - 1:
            ET.SubElement(r, f"{{{_W_NS}}}br")
    return p


def _docx_table(headers: list[str], rows: list[list[str]]) -> ET.Element:
    tbl = _w_el("tbl")
    tblpr = ET.SubElement(tbl, f"{{{_W_NS}}}tblPr")
    ET.SubElement(
        tblpr,
        f"{{{_W_NS}}}tblW",
        {f"{{{_W_NS}}}w": "9000", f"{{{_W_NS}}}type": "dxa"},
    )
    borders = ET.SubElement(tblpr, f"{{{_W_NS}}}tblBorders")
    for side in ("top", "left", "bottom", "right", "insideH", "insideV"):
        ET.SubElement(
            borders,
            f"{{{_W_NS}}}{side}",
            {
                f"{{{_W_NS}}}val": "single",
                f"{{{_W_NS}}}sz": "4",
                f"{{{_W_NS}}}space": "0",
                f"{{{_W_NS}}}color": "D1D5DB",
            },
        )

    def _add_row(cells: list[str], header: bool = False) -> None:
        tr = ET.SubElement(tbl, f"{{{_W_NS}}}tr")
        for cell_text in cells:
            tc = ET.SubElement(tr, f"{{{_W_NS}}}tc")
            tcpr = ET.SubElement(tc, f"{{{_W_NS}}}tcPr")
            if header:
                ET.SubElement(
                    tcpr,
                    f"{{{_W_NS}}}shd",
                    {f"{{{_W_NS}}}val": "clear", f"{{{_W_NS}}}color": "auto", f"{{{_W_NS}}}fill": "E5E7EB"},
                )
            tc.append(
                _docx_paragraph(
                    cell_text,
                    bold=header,
                    font_size_half_pt=19,
                    space_before=20,
                    space_after=20,
                )
            )

    _add_row(headers, header=True)
    for row in rows:
        _add_row(row, header=False)
    return tbl


def _docx_image_paragraph(rel_id: str, docpr_id: int, filename: str, width_px: int, height_px: int) -> ET.Element:
    max_width_emu = 5_400_000  # ~5.9 inches
    emu_per_px = 9525
    cx = min(max_width_emu, max(1_000_000, width_px * emu_per_px))
    cy = max(500_000, int(cx * (height_px / max(1, width_px))))
    if cy > 6_800_000:
        scale = 6_800_000 / cy
        cy = max(1, int(cy * scale))
        cx = max(1, int(cx * scale))

    p = _w_el("p")
    r = ET.SubElement(p, f"{{{_W_NS}}}r")
    drawing = ET.SubElement(r, f"{{{_W_NS}}}drawing")
    inline = ET.SubElement(drawing, f"{{{_WP_NS}}}inline", {"distT": "0", "distB": "0", "distL": "0", "distR": "0"})
    ET.SubElement(inline, f"{{{_WP_NS}}}extent", {"cx": str(cx), "cy": str(cy)})
    ET.SubElement(inline, f"{{{_WP_NS}}}docPr", {"id": str(docpr_id), "name": _xml_safe(filename)[:64]})
    graphic = ET.SubElement(inline, f"{{{_A_NS}}}graphic")
    gdata = ET.SubElement(graphic, f"{{{_A_NS}}}graphicData", {"uri": _PIC_NS})
    pic = ET.SubElement(gdata, f"{{{_PIC_NS}}}pic")
    nv = ET.SubElement(pic, f"{{{_PIC_NS}}}nvPicPr")
    ET.SubElement(nv, f"{{{_PIC_NS}}}cNvPr", {"id": str(docpr_id), "name": _xml_safe(filename)[:64]})
    ET.SubElement(nv, f"{{{_PIC_NS}}}cNvPicPr")
    blip_fill = ET.SubElement(pic, f"{{{_PIC_NS}}}blipFill")
    ET.SubElement(blip_fill, f"{{{_A_NS}}}blip", {f"{{{_R_NS}}}embed": rel_id})
    stretch = ET.SubElement(blip_fill, f"{{{_A_NS}}}stretch")
    ET.SubElement(stretch, f"{{{_A_NS}}}fillRect")
    sppr = ET.SubElement(pic, f"{{{_PIC_NS}}}spPr")
    xfrm = ET.SubElement(sppr, f"{{{_A_NS}}}xfrm")
    ET.SubElement(xfrm, f"{{{_A_NS}}}off", {"x": "0", "y": "0"})
    ET.SubElement(xfrm, f"{{{_A_NS}}}ext", {"cx": str(cx), "cy": str(cy)})
    prst = ET.SubElement(sppr, f"{{{_A_NS}}}prstGeom", {"prst": "rect"})
    ET.SubElement(prst, f"{{{_A_NS}}}avLst")
    return p


def _ensure_content_types(ct_bytes: bytes, needed_extensions: set[str]) -> bytes:
    root = _safe_parse_xml(ct_bytes)
    existing_exts = {
        (el.attrib.get("Extension") or "").lower()
        for el in root.findall(f"{{{_CT_NS}}}Default")
    }
    mime_by_ext = {"png": "image/png", "jpg": "image/jpeg", "jpeg": "image/jpeg"}
    for ext in sorted(needed_extensions):
        if ext not in existing_exts and ext in mime_by_ext:
            ET.SubElement(
                root,
                f"{{{_CT_NS}}}Default",
                {"Extension": ext, "ContentType": mime_by_ext[ext]},
            )
    with _XML_NS_LOCK:
        ET.register_namespace("", _CT_NS)
        return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def _extract_xml_namespaces(xml_bytes: bytes) -> dict[str, str]:
    namespaces: dict[str, str] = {}
    for _, (prefix, uri) in ET.iterparse(io.BytesIO(xml_bytes), events=("start-ns",)):
        if prefix and uri and prefix not in namespaces:
            namespaces[prefix] = uri
    return namespaces


def _collect_referenced_uris(root: ET.Element) -> set[str]:
    uris: set[str] = set()
    for el in root.iter():
        if el.tag.startswith("{"):
            uris.add(el.tag[1:].split("}", 1)[0])
        for attr in el.attrib:
            if attr.startswith("{"):
                uris.add(attr[1:].split("}", 1)[0])
    return uris


def render_client_docx_report(
    template_bytes: bytes,
    project: dict[str, Any],
    goals: list[dict[str, Any]],
    bundles: list[tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]],
) -> bytes:
    """Populate an uploaded DOCX template with confirmed findings, evidence, and screenshots."""
    files = validate_docx_template(template_bytes)

    sorted_bundles = sorted(
        bundles,
        key=lambda item: (
            SEVERITY_RANK.get((item[0]["finding"].get("severity") or "info").lower(), 9),
            item[0]["finding"]["id"],
        ),
    )
    counts = {k: 0 for k in ("critical", "high", "medium", "low", "info")}
    for ctx, _, _ in sorted_bundles:
        sev = (ctx["finding"].get("severity") or "info").lower()
        counts[sev] = counts.get(sev, 0) + 1

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    placeholders = {
        "{{PROJECT_TITLE}}": str(project.get("title") or project["id"]),
        "{{PROJECT_ID}}": str(project["id"]),
        "{{REPORT_DATE}}": today,
        "{{FINDING_COUNT}}": str(len(sorted_bundles)),
    }

    orig_doc_namespaces = _extract_xml_namespaces(files["word/document.xml"])
    doc_root = _safe_parse_xml(files["word/document.xml"])
    body = doc_root.find(f"{{{_W_NS}}}body")
    if body is None:
        raise HTTPException(422, "DOCX template is missing document body")

    # Replace simple placeholders if present in template text runs.
    for t_el in doc_root.iter(f"{{{_W_NS}}}t"):
        if not t_el.text:
            continue
        updated = t_el.text
        for token, replacement in placeholders.items():
            if token in updated:
                updated = updated.replace(token, _xml_safe(replacement))
        t_el.text = updated

    # Prepare relationships for any embedded screenshots.
    rels_path = "word/_rels/document.xml.rels"
    if rels_path in files:
        rels_root = _safe_parse_xml(files[rels_path])
    else:
        rels_root = ET.Element(f"{{{_REL_NS}}}Relationships")
    used_rids = {el.attrib.get("Id", "") for el in rels_root.findall(f"{{{_REL_NS}}}Relationship")}
    next_rid_num = 1
    next_media_num = 1
    next_docpr_id = 5000
    needed_exts: set[str] = set()
    added_media: dict[str, bytes] = {}

    def _register_image(raw_img: bytes, mime_type: str) -> str:
        nonlocal next_rid_num, next_media_num
        ext = "png" if mime_type == "image/png" else "jpg"
        needed_exts.add(ext)
        while f"word/media/cairn_ev_{next_media_num}.{ext}" in files or f"word/media/cairn_ev_{next_media_num}.{ext}" in added_media:
            next_media_num += 1
        media_rel = f"media/cairn_ev_{next_media_num}.{ext}"
        added_media[f"word/{media_rel}"] = raw_img
        next_media_num += 1
        while f"rIdCairn{next_rid_num}" in used_rids:
            next_rid_num += 1
        rid = f"rIdCairn{next_rid_num}"
        used_rids.add(rid)
        next_rid_num += 1
        ET.SubElement(
            rels_root,
            f"{{{_REL_NS}}}Relationship",
            {"Id": rid, "Type": _IMAGE_REL_TYPE, "Target": media_rel},
        )
        return rid

    elements: list[ET.Element] = [
        _docx_paragraph(
            f"{project.get('title') or project['id']} — Security Assessment Report",
            bold=True,
            font_size_half_pt=32,
            color="111827",
            space_before=160,
            space_after=120,
        ),
        _docx_paragraph(
            f"Project ID: {project['id']}   |   Status: {project.get('status', 'active')}   |   Generated: {today}",
            font_size_half_pt=20,
            color="4B5563",
            space_after=140,
        ),
    ]

    if goals:
        elements.append(_docx_paragraph("Engagement Scope & Goals", bold=True, font_size_half_pt=26, color="1F2937", space_before=120))
        for goal in goals:
            elements.append(_docx_paragraph(f"• [{goal.get('status', 'active')}] {goal['description']}", font_size_half_pt=20))
            if goal.get("completion_description"):
                elements.append(_docx_paragraph(f"  Result: {goal['completion_description']}", font_size_half_pt=19, color="374151"))

    elements.append(_docx_paragraph("Findings Overview", bold=True, font_size_half_pt=26, color="1F2937", space_before=160))
    elements.append(
        _docx_table(
            ["Critical", "High", "Medium", "Low", "Info", "Total"],
            [[
                str(counts["critical"]),
                str(counts["high"]),
                str(counts["medium"]),
                str(counts["low"]),
                str(counts["info"]),
                str(len(sorted_bundles)),
            ]],
        )
    )
    elements.append(_docx_paragraph("", space_before=40, space_after=40))

    if sorted_bundles:
        summary_rows = [
            [
                ctx["finding"]["id"],
                (ctx["finding"].get("severity") or "info").upper(),
                ctx["finding"]["title"],
                ctx["finding"].get("location") or "-",
            ]
            for ctx, _, _ in sorted_bundles
        ]
        elements.append(_docx_table(["ID", "Severity", "Finding", "Target"], summary_rows))
    else:
        elements.append(_docx_paragraph("No confirmed findings recorded for this project.", font_size_half_pt=20, color="6B7280"))

    sev_colors = {
        "critical": "B91C1C",
        "high": "C2410C",
        "medium": "B45309",
        "low": "1D4ED8",
        "info": "4B5563",
    }

    for idx, (ctx, report, screenshot_rows) in enumerate(sorted_bundles, start=1):
        f = ctx["finding"]
        sev = (f.get("severity") or "info").lower()
        elements.append(
            _docx_paragraph(
                f"{idx}. [{sev.upper()}] {f['title']} ({f['id']})",
                bold=True,
                font_size_half_pt=26,
                color=sev_colors.get(sev, "111827"),
                space_before=220,
                space_after=80,
            )
        )
        meta_bits = [f"Category: {report.get('vulnerability_type') or f.get('kind')}"]
        if f.get("location"):
            meta_bits.append(f"Target: {f['location']}")
        if ctx["source_step_id"]:
            meta_bits.append(f"Step: {ctx['source_step_id']}")
        if f.get("fact_id"):
            meta_bits.append(f"Fact: {f['fact_id']}")
        curation = ctx.get("curation") or {}
        if curation.get("evidence_status"):
            meta_bits.append(f"Evidence Audit: {curation['evidence_status']}")
        if ctx.get("consolidated_duplicates"):
            dup_ids_str = ", ".join(d["id"] for d in ctx["consolidated_duplicates"])
            meta_bits.append(f"Consolidated Duplicates: {dup_ids_str}")
        elements.append(_docx_paragraph(" | ".join(meta_bits), font_size_half_pt=18, color="4B5563"))
        if curation.get("rationale"):
            elements.append(_docx_paragraph(f"Audit Note: {curation['rationale']}", font_size_half_pt=18, color="374151"))

        for heading, body_text in (
            ("Executive Summary", report.get("executive_summary")),
            ("Vulnerability Proof", report.get("vulnerability_proof")),
            ("Impact", report.get("impact")),
            ("Root Cause", report.get("root_cause")),
        ):
            if body_text:
                elements.append(_docx_paragraph(heading, bold=True, font_size_half_pt=21, color="1F2937", space_before=100, space_after=40))
                elements.append(_docx_paragraph(str(body_text), font_size_half_pt=20))

        if ctx.get("consolidated_duplicates"):
            extra_proofs = []
            for d in ctx["consolidated_duplicates"]:
                corr = _duplicate_corroborating_text(
                    d, f, primary_expanded_desc=ctx.get("expanded_finding_description") or ""
                )
                if corr:
                    extra_proofs.append(
                        f"• {d['id']} ({d.get('step_id') or '-'} / {d.get('fact_id') or '-'}): {corr}"
                    )
            if extra_proofs:
                elements.append(
                    _docx_paragraph(
                        "Corroborating Evidence",
                        bold=True,
                        font_size_half_pt=21,
                        color="1F2937",
                        space_before=100,
                        space_after=40,
                    )
                )
                for proof_line in extra_proofs:
                    elements.append(_docx_paragraph(proof_line, font_size_half_pt=19))

        if report.get("exploit_script"):
            clean_code = _strip_script_fences(report["exploit_script"])
            if clean_code:
                elements.append(_docx_paragraph("Reproduction Script", bold=True, font_size_half_pt=21, color="1F2937", space_before=100, space_after=40))
                elements.append(_docx_paragraph(clean_code, font_size_half_pt=17, monospace=True))

        if report.get("proof_points"):
            elements.append(_docx_paragraph("Proof Points", bold=True, font_size_half_pt=21, color="1F2937", space_before=100, space_after=40))
            for pt in report["proof_points"]:
                elements.append(_docx_paragraph(f"• {pt['label']}: {pt['content']}", font_size_half_pt=19))

        if report.get("remediation"):
            elements.append(_docx_paragraph("Remediation", bold=True, font_size_half_pt=21, color="1F2937", space_before=100, space_after=40))
            for rem in report["remediation"]:
                elements.append(_docx_paragraph(f"• {rem}", font_size_half_pt=19))

        if screenshot_rows:
            elements.append(_docx_paragraph("Evidence Screenshots", bold=True, font_size_half_pt=21, color="1F2937", space_before=100, space_after=40))
            for shot in screenshot_rows:
                raw_img = shot["content"]
                mime = shot["mime_type"]
                rid = _register_image(raw_img, mime)
                w_px, h_px = _image_dimensions(raw_img, mime)
                next_docpr_id += 1
                elements.append(_docx_paragraph(shot["filename"], font_size_half_pt=18, color="4B5563", space_after=20))
                elements.append(_docx_image_paragraph(rid, next_docpr_id, shot["filename"], w_px, h_px))

    # Insert generated elements before <w:sectPr> (if present) so page setup stays valid.
    sect_pr = body.find(f"{{{_W_NS}}}sectPr")
    insert_idx = list(body).index(sect_pr) if sect_pr is not None else len(body)
    for offset, el in enumerate(elements):
        body.insert(insert_idx + offset, el)

    # Prune any mc:Ignorable prefixes whose namespaces are not referenced in doc_root,
    # so Microsoft Word never rejects dropped extension prefixes as corrupted XML.
    mc_ignorable_attr = f"{{{_MC_NS}}}Ignorable"
    if mc_ignorable_attr in doc_root.attrib:
        referenced_uris = _collect_referenced_uris(doc_root)
        kept_prefixes = [
            pref
            for pref in doc_root.attrib[mc_ignorable_attr].split()
            if pref in orig_doc_namespaces
            and not re.fullmatch(r"ns\d+", pref)
            and orig_doc_namespaces[pref] in referenced_uris
        ]
        if kept_prefixes:
            doc_root.attrib[mc_ignorable_attr] = " ".join(kept_prefixes)
        else:
            del doc_root.attrib[mc_ignorable_attr]

    with _XML_NS_LOCK:
        for prefix, uri in orig_doc_namespaces.items():
            if prefix and not re.fullmatch(r"ns\d+", prefix):
                ET.register_namespace(prefix, uri)
        ET.register_namespace("w", _W_NS)
        ET.register_namespace("r", _R_NS)
        ET.register_namespace("wp", _WP_NS)
        ET.register_namespace("a", _A_NS)
        ET.register_namespace("pic", _PIC_NS)
        files["word/document.xml"] = ET.tostring(doc_root, encoding="utf-8", xml_declaration=True)

    if added_media:
        with _XML_NS_LOCK:
            ET.register_namespace("", _REL_NS)
            files[rels_path] = ET.tostring(rels_root, encoding="utf-8", xml_declaration=True)
        files["[Content_Types].xml"] = _ensure_content_types(files["[Content_Types].xml"], needed_exts)
        files.update(added_media)

    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zout:
        for name, data in files.items():
            zout.writestr(name, data)
    return out.getvalue()
