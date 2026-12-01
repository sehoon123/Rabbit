"""Vulnerability report router.

This is an additive router exposing the ``/api/vulnerabilities`` endpoints. Task
4.3 implements the *list* and *summary* endpoints; task 4.4 adds the *export*
and *refresh* endpoints on this same router.

The router is read-only with respect to the FGS core tables: it reads from the
``vulnerabilities`` product projection populated from native Cairn-Y Findings
by :mod:`cairn.server.finding_projection`, joined with ``projects`` to resolve
each finding's ``project_name``.

Response shapes follow :mod:`cairn.server.vulnerabilities_models`.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import re
import zipfile
import uuid
from urllib.parse import urlsplit
from xml.sax.saxutils import escape as xml_escape

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field

from datetime import datetime, timezone

from cairn.server.activity_service import record_audit, record_notification
from cairn.server.db import get_conn
from cairn.server.report_composer_models import VulnerabilityNarrativeReport
from cairn.server.services import check_project_mutable
from cairn.server.report_composer_service import (
    compose_vulnerability_report,
    render_narrative_markdown,
    render_narrative_plain_lines,
)
from cairn.server.vulnerabilities_models import (
    ExportRecord,
    Severity,
    Vulnerability,
    VulnerabilityBatchStatusResult,
    VulnerabilityBatchStatusUpdate,
    VulnerabilitySummary,
    VulnerabilityStatus,
    VulnerabilityStatusUpdate,
)
from cairn.server.report_agent_service import request_report_sync

router = APIRouter(prefix="/api/vulnerabilities", tags=["vulnerabilities"])


class ScreenshotEvidenceUpload(BaseModel):
    filename: str = Field(min_length=1, max_length=255)
    mime_type: str
    content_base64: str

# Display ordering for the report: most severe first, then most recently
# discovered, with the id as a final deterministic tiebreaker. Implemented as a
# SQL ``CASE`` so the ordering is applied in the database rather than in Python.
_SEVERITY_RANK_SQL = (
    "CASE v.severity "
    "WHEN 'critical' THEN 0 "
    "WHEN 'high' THEN 1 "
    "WHEN 'medium' THEN 2 "
    "WHEN 'low' THEN 3 "
    "ELSE 4 END"
)


def _decode_json_list(raw: str | None) -> list:
    if not raw:
        return []
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return value if isinstance(value, list) else []


def _vulnerability_select(where_sql: str) -> str:
    return f"""
            SELECT
                v.id          AS id,
                v.project_id  AS project_id,
                p.title       AS project_name,
                v.fact_id     AS fact_id,
                v.title       AS title,
                v.description AS description,
                v.severity    AS severity,
                COALESCE(v.status, 'confirmed') AS status,
                v.discovered_at AS discovered_at,
                v.finding_id AS finding_id,
                v.source_intent_id AS source_step_id,
                v.source_intent_description AS source_step_description,
                v.source_intent_id AS source_intent_id,
                v.source_intent_description AS source_intent_description,
                v.source_worker AS source_worker,
                v.source_fact_ids_json AS source_fact_ids_json,
                v.evidence_json AS evidence_json,
                v.proof_packets_json AS proof_packets_json,
                v.process_json AS process_json
            FROM vulnerabilities v
            JOIN projects p ON p.id = v.project_id
            {where_sql}
            ORDER BY {_SEVERITY_RANK_SQL}, v.discovered_at DESC, v.id
            """


def _row_to_vulnerability(row) -> Vulnerability:
    data = dict(row)
    data["source_fact_ids"] = _decode_json_list(data.pop("source_fact_ids_json", None))
    data["evidence"] = _decode_json_list(data.pop("evidence_json", None))
    data["proof_packets"] = _decode_json_list(data.pop("proof_packets_json", None))
    data["process"] = _decode_json_list(data.pop("process_json", None))
    return Vulnerability(**data)


_SEVERITY_RANK = {"critical": 0, "high": 1, "medium": 2, "low": 3}


def _unique(items: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        value = str(item or "").strip()
        if value and value not in seen:
            seen.add(value)
            result.append(value)
    return result


def _fact_rank(fact_id: str | None) -> int:
    match = re.search(r"\d+", fact_id or "")
    return int(match.group(0)) if match else -1


def _all_report_text(vulns: list[Vulnerability]) -> str:
    """Join only reportable text from one project/vulnerability group."""
    parts: list[str] = []
    for vuln in vulns:
        parts.extend([vuln.title, vuln.description, *vuln.evidence])
    return "\n".join(_unique(parts))


_URL_TOKEN_RE = re.compile(r"https?://[^\s`'\"<>，。；;）)]+", re.IGNORECASE)
# "port 5005" / "端口：5005" (number after the word) and "5005 调试端口" /
# "5005端口" (number before the word).  The lookbehind stops version strings
# like "1.2.83" and IP octets from being read as ports.
_PORT_MENTION_RE = re.compile(r"(?:(?:port|端口)\s*[:：]?\s*(\d{2,5}))|(?:(?<![\d.])(\d{2,5})\s*(?:调试\s*|debug\s*)?端口)", re.IGNORECASE)
_CVE_RE = re.compile(r"\bCVE-\d{4}-\d+\b", re.IGNORECASE)


def _normalized_title(title: str) -> str:
    return re.sub(r"\s+", " ", title.lower()).strip()


def _vulnerability_text(vuln: Vulnerability) -> str:
    """All reportable text used for identity extraction (title, description, evidence)."""
    parts = [vuln.title, vuln.description, *(vuln.evidence or [])]
    return "\n".join(part for part in parts if part)


def _load_finding_identity_materials(
    vulnerabilities: list[Vulnerability],
    *,
    conn=None,
) -> dict[tuple[str, str], dict[str, object]]:
    """Load identity text separately from localized display projection fields."""
    finding_ids_by_project: dict[str, set[str]] = {}
    for vulnerability in vulnerabilities:
        if vulnerability.finding_id:
            finding_ids_by_project.setdefault(vulnerability.project_id, set()).add(
                vulnerability.finding_id
            )
    if not finding_ids_by_project:
        return {}

    if conn is None:
        with get_conn() as loaded_conn:
            return _load_finding_identity_materials(
                vulnerabilities, conn=loaded_conn
            )

    materials: dict[tuple[str, str], dict[str, object]] = {}
    for project_id, finding_ids in finding_ids_by_project.items():
        ordered_ids = sorted(finding_ids)
        for offset in range(0, len(ordered_ids), 500):
            batch = ordered_ids[offset : offset + 500]
            placeholders = ",".join("?" for _ in batch)
            rows = conn.execute(
                "SELECT project_id, finding_id, title, description, evidence_json, "
                "severity, discovered_at, legacy_order, is_pre_v9, cohort_id "
                "FROM vulnerability_identity_material "
                f"WHERE project_id = ? AND finding_id IN ({placeholders})",
                (project_id, *batch),
            ).fetchall()
            for row in rows:
                evidence = _decode_json_list(row["evidence_json"])
                title = str(row["title"])
                text = "\n".join(
                    str(value)
                    for value in (title, row["description"], *evidence)
                    if value
                )
                materials[(str(row["project_id"]), str(row["finding_id"]))] = {
                    "title": title,
                    "description": str(row["description"]),
                    "evidence": evidence,
                    "text": text,
                    "severity": str(row["severity"]),
                    "discovered_at": str(row["discovered_at"]),
                    "legacy_order": int(row["legacy_order"]),
                    "is_pre_v9": bool(row["is_pre_v9"]),
                    "cohort_id": (
                        str(row["cohort_id"])
                        if row["cohort_id"] is not None
                        else None
                    ),
                }
    return materials


def _identity_title_and_text(
    vulnerability: Vulnerability,
    materials: dict[tuple[str, str], dict[str, object]],
) -> tuple[str, str]:
    if vulnerability.finding_id:
        material = materials.get((vulnerability.project_id, vulnerability.finding_id))
        if material is not None:
            return str(material["title"]), str(material["text"])
    return vulnerability.title, _vulnerability_text(vulnerability)


def _vulnerability_class(text: str) -> str | None:
    lower = text.lower()
    if "sql 注入" in text or "sql injection" in lower or "sqli" in lower:
        return "sql-injection"
    if "jboss" in lower and ("/invoker" in lower or "反序列化" in text):
        return "jboss-invoker-rce"
    if "远程命令执行" in text or "命令执行" in text or "rce" in lower:
        return "remote-command-execution"
    return None


def _vulnerability_anchors(text: str) -> frozenset[str]:
    """Concrete observables identifying a vulnerability instance.

    CVE ids, service ports (from URL netlocs or "port/端口 N" mentions; the
    host is deliberately dropped so a public IP and its 127.0.0.1 rewrite
    still match), and non-trivial endpoint paths.  Abstract vulnerability
    classes are NOT anchors: one project routinely confirms several unrelated
    vulnerabilities of the same class, and class-only grouping collapsed them
    into a single mixed report item.  Local filesystem paths are excluded via
    the same prefix list the endpoint extractor uses.
    """
    anchors: set[str] = set()
    for cve in _CVE_RE.findall(text):
        anchors.add(f"cve:{cve.upper()}")
    for match in _URL_TOKEN_RE.finditer(text):
        parsed = urlsplit(match.group(0))
        try:
            port = parsed.port
        except ValueError:
            port = None
        if port:
            anchors.add(f"port:{port}")
        path = (parsed.path or "/").rstrip() or "/"
        if path != "/":
            anchors.add(f"path:{path}")
    for match in _PORT_MENTION_RE.finditer(text):
        port = next(group for group in match.groups() if group)
        anchors.add(f"port:{int(port)}")
    for endpoint, _score, _context in _endpoint_candidates(text)[:4]:
        if endpoint != "/":
            anchors.add(f"path:{endpoint}")
    return frozenset(anchors)


def _identity_base_key(text: str, title: str) -> str:
    """Class identity, falling back to the normalized title for class-less text."""
    vuln_class = _vulnerability_class(text)
    return f"class:{vuln_class}" if vuln_class else f"title:{_normalized_title(title)}"


def _group_review_identity_keys(
    members: list[int], identities: list[dict]
) -> tuple[set[str], set[str], set[str]]:
    """Return concrete review keys and compatible legacy wildcard fallbacks.

    Anchored services must not share mutable review state merely because both
    are RCE (or another broad class). Old wildcard rows remain a fallback until
    that concrete service receives its own decision.
    """
    cohorts: set[str] = set()
    concrete: set[str] = set()
    fallback: set[str] = set()
    for index in members:
        ident = identities[index]
        if ident["cohort_id"] is not None:
            cohorts.add(f"cohort:{ident['cohort_id']}")
        base = ident["base"]
        anchors = ident["anchors"]
        if anchors:
            concrete.update(f"{base}|{anchor}" for anchor in anchors)
        else:
            fallback.add(f"{base}|*")
        if anchors:
            fallback.add(f"{base}|*")
    return cohorts, concrete, fallback


def _confirmation_score(text: str, fact_id: str | None) -> tuple[int, int]:
    score = 0
    for pattern, weight in (
        (r"已成功验证|目标已达成|成功执行|任意命令执行", 40),
        (r"root\s*权限|uid=0|whoami\s*(?:output|输出)?[:：]?\s*root", 35),
        (r"已确认|确认存在|核心发现|利用路径已确认", 20),
        (r"尚未拿到|未获得|目标尚未达成|失败|不可用", -30),
    ):
        if re.search(pattern, text, re.IGNORECASE):
            score += weight
    return (score, _fact_rank(fact_id))


def _merge_process(vulns: list[Vulnerability]) -> list[dict[str, str]]:
    merged: list[dict[str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    ordered = sorted(vulns, key=lambda item: _fact_rank(item.fact_id))
    for vuln in ordered:
        for step in vuln.process:
            key = (
                str(step.get("type", "")),
                str(step.get("id", "")),
                str(step.get("description", "")),
            )
            if key in seen:
                continue
            seen.add(key)
            merged.append(step)
    return merged


_FILESYSTEM_PATH_PREFIXES = (
    "/bin/",
    "/dev/",
    "/etc/",
    "/home/",
    "/opt/",
    "/proc/",
    "/root/",
    "/tmp/",
    "/usr/",
    "/var/",
)


def _project_origin(project_id: str) -> str:
    """Return the origin fact for exactly one project, when available."""
    with get_conn() as conn:
        row = conn.execute(
            "SELECT description FROM facts WHERE project_id = ? AND id = 'origin'",
            (project_id,),
        ).fetchone()
    return str(row["description"] or "").strip() if row else ""


def _project_fact_text(vulns: list[Vulnerability]) -> str:
    """Load raw descriptions only for the selected project's finding facts."""
    if not vulns:
        return ""
    project_id = vulns[0].project_id
    fact_ids = _unique(
        [vuln.fact_id for vuln in vulns if vuln.project_id == project_id]
    )
    if not fact_ids:
        return ""
    placeholders = ",".join("?" for _ in fact_ids)
    with get_conn() as conn:
        rows = conn.execute(
            f"SELECT description FROM facts "
            f"WHERE project_id = ? AND id IN ({placeholders}) ORDER BY id",
            (project_id, *fact_ids),
        ).fetchall()
    return "\n".join(str(row["description"] or "") for row in rows)


def _clean_endpoint(value: str) -> str:
    endpoint = value.strip("`'\"*()[]{}<>，。；;：:")
    if not endpoint.startswith("/") or endpoint.startswith("//"):
        return ""
    if endpoint.lower().startswith(_FILESYSTEM_PATH_PREFIXES):
        return ""
    return endpoint


def _local_context(text: str, start: int, end: int) -> str:
    """Return the bullet/sentence that contains a candidate endpoint."""
    line_left = text.rfind("\n", 0, start)
    line_right = text.find("\n", end)
    if line_left >= 0 or line_right >= 0:
        line_right = line_right if line_right >= 0 else len(text)
        line = text[line_left + 1 : line_right].strip()
        if line:
            if line.startswith("-") and line_left > 0:
                preceding = text[:line_left].splitlines()
                for previous in reversed(preceding[-6:]):
                    previous = previous.strip()
                    if not previous:
                        continue
                    if previous.startswith("-"):
                        continue
                    if re.search(
                        r"未授权|漏洞|泄露|发现|确认|攻击面",
                        previous,
                        re.IGNORECASE,
                    ):
                        return previous + "\n" + line
                    break
            return line

    left = max(text.rfind("。", 0, start), text.rfind("；", 0, start))
    right_candidates = [
        position
        for position in (
            text.find("\n", end),
            text.find("。", end),
            text.find("；", end),
        )
        if position >= 0
    ]
    right = min(right_candidates) if right_candidates else len(text)
    return text[left + 1 : right].strip()


def _endpoint_candidates(text: str) -> list[tuple[str, int, str]]:
    """Extract and score HTTP endpoint candidates from report facts."""
    candidates: dict[str, tuple[int, str]] = {}
    patterns = (
        r"https?://[^\s`'\"<>，。；;）)]+",
        r"(?<![\w./:])/(?!/)[A-Za-z0-9._~!$&'()*+,;=:@%/?#\[\]-]+",
    )
    for pattern in patterns:
        for match in re.finditer(pattern, text, re.IGNORECASE):
            raw = match.group(0)
            if raw.lower().startswith(("http://", "https://")):
                parsed = urlsplit(raw)
                raw = parsed.path or "/"
                if parsed.query:
                    raw += "?" + parsed.query
            endpoint = _clean_endpoint(raw)
            if not endpoint:
                continue
            context = _local_context(text, match.start(), match.end())
            if re.search(
                rf"rtsp://[^\s`'\"<>，。；;）)]*{re.escape(endpoint)}",
                context,
                re.IGNORECASE,
            ):
                continue
            score = 5
            for positive, weight in (
                (
                    r"无需认证|未授权|直接返回|回显|成功|已确认|漏洞|泄露|"
                    r"枚举|错误响应不同|密码提示",
                    30,
                ),
                (r"\b(?:GET|POST|PUT|PATCH|DELETE)\b|请求|响应|状态码|JSON", 16),
                (r"返回\s*(?:HTTP\s*)?2\d\d|\b2\d\d\s+OK\b", 12),
            ):
                if re.search(positive, context, re.IGNORECASE):
                    score += weight
            for negative, weight in (
                (
                    r"404|不存在|失败|不可利用|未发现|无法|未能|错误结论|"
                    r"修正|未被使用|不参与",
                    35,
                ),
                (
                    r"需认证|需要认证|受保护|重定向至登录|未授权访问.*未|"
                    r"为空|需特定",
                    24,
                ),
            ):
                if re.search(negative, context, re.IGNORECASE):
                    score -= weight
            if endpoint.endswith((".action", ".jsp", ".php", ".json")):
                score += 8
            previous = candidates.get(endpoint)
            if previous is None or score > previous[0]:
                candidates[endpoint] = (score, context)
    return sorted(
        ((endpoint, score, context) for endpoint, (score, context) in candidates.items()),
        key=lambda item: (-item[1], -len(item[0]), item[0]),
    )


def _target_host(project_id: str, text: str, endpoint: str, context: str) -> str:
    """Resolve a host only from the current group's text or project origin."""
    urls = re.findall(r"https?://[^\s`'\"<>，。；;）)]+", text, re.IGNORECASE)
    matching = [url for url in urls if endpoint and endpoint.split("?", 1)[0] in url]
    for raw in [*matching, *urls, _project_origin(project_id)]:
        if not raw:
            continue
        parsed = urlsplit(raw)
        if parsed.netloc:
            host = parsed.netloc
            if ":" not in host:
                port_match = re.search(
                    r"(?:^|[^\d])(\d{2,5})\s+(?:DStatus|SS|HTTP|HTTPS|Web|API)",
                    context,
                    re.IGNORECASE,
                )
                if port_match:
                    host += ":" + port_match.group(1)
            return host
    return "<프로젝트 사실에 대상 호스트가 기록되지 않음>"


def _request_method(context: str, endpoint: str) -> str:
    escaped = re.escape(endpoint.split("?", 1)[0])
    for pattern in (
        rf"\b(GET|POST|PUT|PATCH|DELETE)\b[^。\n]{{0,100}}{escaped}",
        rf"{escaped}[^。\n]{{0,100}}\b(GET|POST|PUT|PATCH|DELETE)\b",
        r"\b(GET|POST|PUT|PATCH|DELETE)\s+请求\b",
    ):
        match = re.search(pattern, context, re.IGNORECASE)
        if match:
            return match.group(1).upper()
    return "GET"


def _request_parameters(context: str) -> list[tuple[str, str]]:
    """Extract concrete name=value examples close to the selected endpoint."""
    params: list[tuple[str, str]] = []
    seen: set[str] = set()
    for match in re.finditer(
        r"(?<![\w.-])([A-Za-z_][\w.\[\]-]*)=([^&\s`，。,；;）)]+)",
        context,
    ):
        name, value = match.group(1), match.group(2).strip("'\"")
        # Exclude id-command output fields (uid/gid/euid/groups/context/sid)
        # that appear in `id` / `whoami` / `groups` shell output, not HTTP
        # params. Without this, `groups=33(www-data` from RCE proof text
        # would be misread as a query parameter and produce a bogus request.
        if name.lower() in {"http", "https", "uid", "gid", "euid", "groups", "context", "sid"} or name in seen:
            continue
        seen.add(name)
        params.append((name, value))
        if len(params) >= 6:
            break
    return params


def _response_body(context: str) -> str:
    """Extract an exact response example when the fact recorded one."""
    json_match = re.search(r"\{[^{}\n]{2,800}\}", context)
    if json_match:
        return json_match.group(0)
    for pattern in (
        r"返回\s*[`'\"“]([^`'\"”\n]{1,500})[`'\"”]",
        r"响应(?:为|内容为|回显)?\s*[`'\"“]([^`'\"”\n]{1,500})[`'\"”]",
        r"→\s*(\[[^\]\n]{1,500}\])",
    ):
        match = re.search(pattern, context, re.IGNORECASE)
        if match:
            return match.group(1)
    behavior = re.search(
        r"[^。\n]{0,120}(?:无需认证|未授权|直接返回|回显|泄露|枚举)[^。\n]{0,220}",
        context,
        re.IGNORECASE,
    )
    if behavior:
        return f"<사실에는 응답 동작만 기록됨: {behavior.group(0).strip()}>"
    return "<사실에 원본 응답 본문이 기록되지 않아 재시험 보완 필요>"


def _reconstructed_http_packets(vulns: list[Vulnerability]) -> list[dict[str, str]]:
    """Build reproducible HTTP proofs from same-project confirmed facts."""
    if not vulns:
        return []
    project_id = vulns[0].project_id
    scoped = [vuln for vuln in vulns if vuln.project_id == project_id]
    raw_fact_text = _project_fact_text(scoped)
    report_text = _all_report_text(scoped)
    text = "\n".join(part for part in (report_text, raw_fact_text) if part)
    candidate_text = raw_fact_text or report_text
    candidates = [
        candidate for candidate in _endpoint_candidates(candidate_text) if candidate[1] > 0
    ]
    if not candidates:
        return []
    top_score = candidates[0][1]
    candidates = [
        candidate
        for candidate in candidates
        if candidate[1] >= max(5, top_score - 12)
    ]
    candidates = [
        candidate
        for candidate in candidates
        if not (
            candidate[0].endswith("/")
            and any(
                other[0] != candidate[0]
                and other[0].startswith(candidate[0])
                and other[1] >= candidate[1]
                for other in candidates
            )
        )
    ]
    fact_ids = ", ".join(_unique([vuln.fact_id for vuln in scoped]))
    packets: list[dict[str, str]] = []
    for endpoint, _score, context in candidates[:3]:
        params = _request_parameters(context)
        if (
            not params
            and "login" in endpoint.lower()
            and re.search(
                r"用户名|密码|登录接口|认证错误|loginName|loginSecretKey",
                context,
                re.IGNORECASE,
            )
        ):
            params = _request_parameters(raw_fact_text)
        method = _request_method(context, endpoint)
        if method == "GET" and params and "login" in endpoint.lower():
            method = "POST"

        request_target = endpoint
        body = ""
        if params:
            encoded = "&".join(f"{name}={value}" for name, value in params)
            if method == "GET" and "?" not in request_target:
                request_target += "?" + encoded
            elif method != "GET":
                body = encoded
        elif method != "GET":
            body = "<사실을 바탕으로 요청 매개변수 또는 payload 보완>"

        host = _target_host(project_id, text, endpoint, context)
        request_lines = [
            f"{method} {request_target} HTTP/1.1",
            f"Host: {host}",
            "Accept: application/json, text/plain, */*",
            "Connection: close",
        ]
        if body:
            request_lines.extend(
                [
                    "Content-Type: application/x-www-form-urlencoded",
                    f"Content-Length: {len(body.encode('utf-8'))}",
                    "",
                    body,
                ]
            )

        status_match = re.search(
            r"(?:返回|HTTP(?:/\d(?:\.\d)?)?\s*)\s*(\d{3})(?:\s+OK)?",
            context,
            re.IGNORECASE,
        )
        status = status_match.group(1) if status_match else "<사실에 상태 코드가 기록되지 않음>"
        response_body = _response_body(context)
        content_type = (
            "application/json"
            if "json" in context.lower() or response_body.startswith(("{", "["))
            else "text/plain"
        )
        packets.append(
            {
                "title": f"{endpoint.split('?', 1)[0]} 취약점 입증(사실 기반 재구성)",
                "request": "\n".join(request_lines),
                "response": (
                    f"HTTP/1.1 {status}\n"
                    f"Content-Type: {content_type}\n\n"
                    f"{response_body}"
                ),
                "note": (
                    f"이 데이터 패킷은 현재 프로젝트 {project_id}의 확인된 사실 {fact_ids}만을 바탕으로 재구성되었으며 "
                    "원본 캡처가 아닙니다. 사실에 기록되지 않은 필드는 자리표시자를 사용했으므로 재시험 시 실제 요청과 응답으로 대체해야 합니다."
                ),
            }
        )
    return packets


def _proof_packets(vulns: list[Vulnerability]) -> list[dict[str, str]]:
    """Return only packets preserved by the report agent; never invent a packet."""
    packets: list[dict[str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for vuln in vulns:
        for packet in vuln.proof_packets or []:
            normalized = {
                "title": str(packet.get("title") or "취약점 입증"),
                "request": str(packet.get("request") or ""),
                "response": str(packet.get("response") or ""),
                "note": str(packet.get("note") or ""),
            }
            key = (normalized["title"], normalized["request"], normalized["response"])
            if key in seen or not (normalized["request"] or normalized["response"]):
                continue
            seen.add(key)
            packets.append(normalized)
    return packets


def _evidence_score(text: str) -> int:
    value = text or ""
    score = 0
    for pattern, weight in (
        (r"whoami\s+output|id\s+output|uid=0|root\s*权限", 80),
        (r"已成功验证|目标已达成|成功执行|任意命令执行", 70),
        (r"无需认证|相关端点|/invoker|Content-Type|ysoserial|CommonsCollections", 30),
        (r"CVE-\d{4}-\d+|SQL 注入|反序列化|远程命令执行", 20),
        (r"尚未|未获得|失败|不可用|No \\.ser|pre-staged|Sub-path|failed|not achieved", -60),
        (r" expects | would | requires manually |ClassNotFoundException|NullPointerException", -40),
    ):
        if re.search(pattern, value, re.IGNORECASE):
            score += weight
    return score


def _select_evidence_values(
    items: list[str],
    winner_description: str,
    *,
    legacy_normalization: bool = False,
) -> list[str]:
    # Current evidence is source-owned data and retains exact bytes. V8 used
    # `_unique`, including its trim/drop behavior, so migration-only resolver
    # ranking can request that historical projection precisely.
    values = [winner_description, *items]
    candidates = _unique(values) if legacy_normalization else list(dict.fromkeys(values))
    ranked = sorted(
        enumerate(candidates),
        key=lambda pair: (-_evidence_score(pair[1]), pair[0]),
    )
    selected: list[str] = []
    for _idx, item in ranked:
        if _evidence_score(item) < 0 and selected:
            continue
        selected.append(item)
        if len(selected) >= 6:
            break
    return selected or [winner_description]


def _select_evidence(items: list[str], winner: Vulnerability) -> list[str]:
    return _select_evidence_values(items, winner.description)


def _load_review_status(project_ids: set[str]) -> dict[tuple[str, str], tuple[str, str]]:
    """Load persisted review decisions keyed by (project, identity_key)."""
    if not project_ids:
        return {}
    placeholders = ",".join("?" for _ in project_ids)
    with get_conn() as conn:
        rows = conn.execute(
            f"SELECT project_id, identity_key, status, updated_at "
            f"FROM vulnerability_review_status WHERE project_id IN ({placeholders})",
            tuple(sorted(project_ids)),
        ).fetchall()
    return {
        (row["project_id"], row["identity_key"]): (row["status"], row["updated_at"])
        for row in rows
    }


def _record_review_status(members: list[Vulnerability], status: VulnerabilityStatus) -> None:
    """Persist a review decision against every identity key of a merged group.

    Best-effort: failing to record the decision must not break the status
    update itself; the row-level status written by
    ``_apply_merged_vulnerability_status`` still applies.
    """
    keys: set[str] = set()
    identity_materials = _load_finding_identity_materials(members)
    cohort_keys = {
        f"cohort:{material['cohort_id']}"
        for material in identity_materials.values()
        if material["cohort_id"] is not None
    }
    if cohort_keys:
        keys.update(cohort_keys)
    else:
        for member in members:
            identity_title, text = _identity_title_and_text(member, identity_materials)
            base = _identity_base_key(text, identity_title)
            anchors = _vulnerability_anchors(text)
            if anchors:
                keys.update(f"{base}|{anchor}" for anchor in anchors)
            else:
                keys.add(f"{base}|*")
    now = datetime.now(timezone.utc).isoformat()
    try:
        with get_conn() as conn:
            for key in sorted(keys):
                conn.execute(
                    "INSERT INTO vulnerability_review_status (project_id, identity_key, status, updated_at) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(project_id, identity_key) DO UPDATE SET "
                    "status = excluded.status, updated_at = excluded.updated_at",
                    (members[0].project_id, key, status, now),
                )
    except Exception:
        pass


def _identity_matches(left: dict, right: dict) -> bool:
    shared = left["anchors"] & right["anchors"]
    if any(anchor.startswith("cve:") for anchor in shared):
        return True
    if left["class"] is not None and left["class"] == right["class"] and shared:
        return True
    return (
        not left["anchors"]
        and not right["anchors"]
        and left["title"] == right["title"]
    )


def _identity_components(indexes: list[int], identities: list[dict]) -> list[list[int]]:
    parent = {index: index for index in indexes}

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    for position, left_index in enumerate(indexes):
        for right_index in indexes[position + 1:]:
            if not _identity_matches(
                identities[left_index], identities[right_index]
            ):
                continue
            left_root, right_root = find(left_index), find(right_index)
            if left_root != right_root:
                parent[right_root] = left_root

    components: dict[int, list[int]] = {}
    for index in indexes:
        components.setdefault(find(index), []).append(index)
    return list(components.values())


def _new_cohort_id(
    project_id: str,
    indexes: list[int],
    vulnerabilities: list[Vulnerability],
) -> str:
    sources = sorted(
        vulnerabilities[index].finding_id or vulnerabilities[index].id
        for index in indexes
    )
    cohort_material = "\0".join([project_id, *sources])
    digest = hashlib.sha256(cohort_material.encode("utf-8")).hexdigest()
    return f"cohort:{digest}"


def _build_identity_descriptors(
    vulnerabilities: list[Vulnerability],
    identity_materials: dict[tuple[str, str], dict[str, object]],
) -> list[dict]:
    identities: list[dict] = []
    for input_order, vulnerability in enumerate(vulnerabilities):
        identity_title, text = _identity_title_and_text(
            vulnerability, identity_materials
        )
        material = (
            identity_materials.get(
                (vulnerability.project_id, vulnerability.finding_id)
            )
            if vulnerability.finding_id
            else None
        )
        identities.append(
            {
                "class": _vulnerability_class(text),
                "anchors": _vulnerability_anchors(text),
                "title": _normalized_title(identity_title),
                "base": _identity_base_key(text, identity_title),
                "score": _confirmation_score(text, vulnerability.fact_id),
                "legacy_severity": (
                    str(material["severity"])
                    if material is not None
                    else vulnerability.severity
                ),
                "legacy_discovered_at": (
                    str(material["discovered_at"])
                    if material is not None
                    else str(vulnerability.discovered_at or "")
                ),
                "legacy_order": (
                    int(material["legacy_order"])
                    if material is not None
                    else input_order
                ),
                "is_pre_v9": (
                    bool(material["is_pre_v9"])
                    if material is not None
                    else False
                ),
                "cohort_id": (
                    material["cohort_id"] if material is not None else None
                ),
            }
        )
    return identities


def _load_scope_vulnerabilities(conn, project_scope: set[str] | None) -> list[Vulnerability]:
    if project_scope is None:
        rows = conn.execute(_vulnerability_select(""), []).fetchall()
    elif not project_scope:
        return []
    else:
        project_ids = sorted(project_scope)
        placeholders = ",".join("?" for _ in project_ids)
        rows = conn.execute(
            _vulnerability_select(f"WHERE v.project_id IN ({placeholders})"),
            project_ids,
        ).fetchall()
    return [_row_to_vulnerability(row) for row in rows]


def _freeze_identity_cohorts(
    project_scope: set[str] | None,
) -> tuple[
    list[Vulnerability],
    dict[tuple[str, str], dict[str, object]],
]:
    """Freeze cohorts from one complete locked projection and return that snapshot."""
    with get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        vulnerabilities = _load_scope_vulnerabilities(conn, project_scope)
        identity_materials = _load_finding_identity_materials(
            vulnerabilities, conn=conn
        )
        identities = _build_identity_descriptors(
            vulnerabilities, identity_materials
        )
        projects: dict[str, list[int]] = {}
        for index, vulnerability in enumerate(vulnerabilities):
            if vulnerability.finding_id is not None:
                projects.setdefault(vulnerability.project_id, []).append(index)

        assignments: dict[int, str] = {}
        for project_id, project_indexes in projects.items():
            # Reconstruct V8 groups first, so post-upgrade Findings cannot
            # bridge owners that existed before migration.
            unassigned_pre_v9 = [
                index
                for index in project_indexes
                if identities[index]["is_pre_v9"]
                and identities[index]["cohort_id"] is None
            ]
            for component in _identity_components(unassigned_pre_v9, identities):
                cohort_id = _new_cohort_id(project_id, component, vulnerabilities)
                for index in component:
                    identities[index]["cohort_id"] = cohort_id
                    assignments[index] = cohort_id

            # A fresh component can join exactly one frozen owner. If it would
            # bridge multiple owners, preserve it as a separate report.
            unassigned_fresh = [
                index
                for index in project_indexes
                if not identities[index]["is_pre_v9"]
                and identities[index]["cohort_id"] is None
            ]
            for component in _identity_components(unassigned_fresh, identities):
                matched_cohorts = {
                    str(identities[existing_index]["cohort_id"])
                    for existing_index in project_indexes
                    if identities[existing_index]["cohort_id"] is not None
                    and existing_index not in component
                    and any(
                        _identity_matches(
                            identities[member_index], identities[existing_index]
                        )
                        for member_index in component
                    )
                }
                cohort_id = (
                    next(iter(matched_cohorts))
                    if len(matched_cohorts) == 1
                    else _new_cohort_id(project_id, component, vulnerabilities)
                )
                for index in component:
                    identities[index]["cohort_id"] = cohort_id
                    assignments[index] = cohort_id

        for index, cohort_id in assignments.items():
            vulnerability = vulnerabilities[index]
            cursor = conn.execute(
                "UPDATE vulnerability_identity_material SET cohort_id = ? "
                "WHERE project_id = ? AND finding_id = ? AND cohort_id IS NULL",
                (cohort_id, vulnerability.project_id, vulnerability.finding_id),
            )
            if cursor.rowcount != 1:
                raise RuntimeError("vulnerability identity cohort changed during assignment")
            material = identity_materials.get(
                (vulnerability.project_id, vulnerability.finding_id)
            )
            if material is None:
                raise RuntimeError("vulnerability identity material is missing")
            material["cohort_id"] = cohort_id
        return vulnerabilities, identity_materials


def _merge_vulnerabilities(
    vulnerabilities: list[Vulnerability],
    *,
    project_scope: set[str] | None = None,
    _cohorts_frozen: bool = False,
    _identity_materials: dict[tuple[str, str], dict[str, object]] | None = None,
) -> list[Vulnerability]:
    """Group projections into report items by shared concrete identity.

    Two projections merge only when they share a CONCRETE observable — a CVE
    id, a service port, or an endpoint path — and the same vulnerability class
    (CVEs alone link regardless of class).  Anchor-less projections keep the
    legacy identical-normalized-title merge.  Abstract class equality alone
    ("both are RCE") never merges: that collapsed unrelated vulnerabilities
    on different services into one mixed report item.
    """
    identity_materials = (
        _identity_materials
        if _identity_materials is not None
        else _load_finding_identity_materials(vulnerabilities)
    )
    identities = _build_identity_descriptors(vulnerabilities, identity_materials)
    has_unassigned_finding = any(
        vulnerability.finding_id is not None
        and identities[index]["cohort_id"] is None
        for index, vulnerability in enumerate(vulnerabilities)
    )
    if has_unassigned_finding:
        if _cohorts_frozen:
            raise RuntimeError("vulnerability identity cohort assignment is incomplete")
        locked_snapshot, locked_identity_materials = _freeze_identity_cohorts(
            project_scope
        )
        return _merge_vulnerabilities(
            locked_snapshot,
            project_scope=project_scope,
            _cohorts_frozen=True,
            _identity_materials=locked_identity_materials,
        )

    parent = list(range(len(vulnerabilities)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def union(i: int, j: int) -> None:
        root_i, root_j = find(i), find(j)
        if root_i != root_j:
            parent[root_j] = root_i

    by_project: dict[str, list[int]] = {}
    for index, vuln in enumerate(vulnerabilities):
        by_project.setdefault(vuln.project_id, []).append(index)

    for indexes in by_project.values():
        for pos, i in enumerate(indexes):
            for j in indexes[pos + 1:]:
                a, b = identities[i], identities[j]
                if a["cohort_id"] is not None and b["cohort_id"] is not None:
                    if a["cohort_id"] == b["cohort_id"]:
                        union(i, j)
                    continue
                if _identity_matches(a, b):
                    union(i, j)

    clusters: dict[int, list[int]] = {}
    for index in range(len(vulnerabilities)):
        clusters.setdefault(find(index), []).append(index)

    review_status = _load_review_status({vuln.project_id for vuln in vulnerabilities})

    merged_candidates: list[
        tuple[
            Vulnerability,
            str,
            str,
            str,
            tuple[int, int],
            tuple[int, int, str, int, str],
        ]
    ] = []
    for members in clusters.values():
        ordered_member_indexes = sorted(
            members, key=lambda index: int(identities[index]["legacy_order"])
        )
        pre_v9_member_indexes = [
            index for index in ordered_member_indexes if identities[index]["is_pre_v9"]
        ]
        resolver_member_indexes = pre_v9_member_indexes or ordered_member_indexes
        items = [vulnerabilities[index] for index in members]
        winner_index = max(
            ordered_member_indexes,
            key=lambda index: identities[index]["score"],
        )
        resolver_winner_index = max(
            resolver_member_indexes,
            key=lambda index: identities[index]["score"],
        )
        winner = vulnerabilities[winner_index]
        related_fact_ids = _unique([item.fact_id for item in items])
        related_source_ids = _unique(
            [source_id for item in items for source_id in item.source_fact_ids]
        )
        evidence = _select_evidence(
            [evidence for item in items for evidence in item.evidence],
            winner,
        )
        process = _merge_process(items)
        proof_packets = _proof_packets(items)

        # V8 groups retain their pre-upgrade signature. A fresh group's first
        # immutable member owns its signature so later enrichment cannot move
        # the already-issued public URL.
        signature_member_indexes = (
            pre_v9_member_indexes or [ordered_member_indexes[0]]
        )
        group_anchors: set[str] = set()
        group_class: str | None = None
        for index in signature_member_indexes:
            ident = identities[index]
            group_anchors.update(ident["anchors"])
            if group_class is None and ident["class"] is not None:
                group_class = ident["class"]
        cve_anchors = sorted(a for a in group_anchors if a.startswith("cve:"))
        if cve_anchors:
            signature = cve_anchors[0]
        elif group_class is not None and group_anchors:
            non_cve = sorted(a for a in group_anchors if not a.startswith("cve:"))
            signature = f"{group_class}:{'+'.join(non_cve[:2])}"
        else:
            signature = "title:" + identities[resolver_winner_index]["title"]

        status = "confirmed" if any(item.status == "confirmed" for item in items) else "ignored"
        (
            cohort_review_keys,
            concrete_review_keys,
            fallback_review_keys,
        ) = _group_review_identity_keys(members, identities)
        review_hits = [
            review_status[(winner.project_id, key)]
            for key in cohort_review_keys
            if (winner.project_id, key) in review_status
        ]
        if not review_hits:
            review_hits = [
                review_status[(winner.project_id, key)]
                for key in concrete_review_keys
                if (winner.project_id, key) in review_status
            ]
        if not review_hits:
            review_hits = [
                review_status[(winner.project_id, key)]
                for key in fallback_review_keys
                if (winner.project_id, key) in review_status
            ]
        if review_hits:
            review_hits.sort(key=lambda pair: pair[1])
            status = review_hits[-1][0]

        description = winner.description
        if len(items) > 1:
            description = (
                f"{description} 같은 프로젝트의 관련 탐색 사실 {len(items)}개"
                f"({', '.join(related_fact_ids)})를 병합했으며 최종 확인된 사실은 {winner.fact_id}입니다."
            )

        public_id = (
            f"vuln_{winner.project_id}_"
            f"{re.sub(r'[^a-zA-Z0-9]+', '_', signature).strip('_').lower()}"
        )
        stable_index = min(
            ordered_member_indexes,
            key=lambda index: (
                int(identities[index]["legacy_order"]),
                vulnerabilities[index].finding_id or vulnerabilities[index].id,
            ),
        )
        stable_item = vulnerabilities[stable_index]
        stable_source = stable_item.finding_id or stable_item.id
        stable_discovered_at = str(stable_item.discovered_at or "")
        resolver_winner = vulnerabilities[resolver_winner_index]
        resolver_winner_identity = identities[resolver_winner_index]
        winner_material = (
            identity_materials.get(
                (resolver_winner.project_id, resolver_winner.finding_id)
            )
            if resolver_winner.finding_id
            else None
        )
        legacy_winner_title = (
            str(winner_material["title"])
            if winner_material is not None
            else resolver_winner.title
        )
        legacy_winner_description = (
            str(winner_material["description"])
            if winner_material is not None
            else resolver_winner.description
        )
        legacy_evidence_items: list[str] = []
        for member_index in resolver_member_indexes:
            member = vulnerabilities[member_index]
            material = (
                identity_materials.get((member.project_id, member.finding_id))
                if member.finding_id
                else None
            )
            if material is not None:
                legacy_evidence_items.extend(
                    str(value) for value in material["evidence"]
                )
            else:
                legacy_evidence_items.extend(member.evidence)
        legacy_selected_evidence = _select_evidence_values(
            legacy_evidence_items,
            legacy_winner_description,
            legacy_normalization=True,
        )
        legacy_merged_description = legacy_winner_description
        if len(resolver_member_indexes) > 1:
            legacy_fact_ids = _unique(
                [vulnerabilities[index].fact_id for index in resolver_member_indexes]
            )
            legacy_merged_description = (
                f"{legacy_winner_description} 已合并同一项目内 "
                f"{len(resolver_member_indexes)} 个相关探索事实"
                f"（{', '.join(legacy_fact_ids)}），最终确认事实为 "
                f"{resolver_winner.fact_id}。"
            )
        legacy_report_text = "\n".join(
            [
                legacy_winner_title,
                legacy_merged_description,
                *legacy_selected_evidence,
            ]
        )
        legacy_report_score = _confirmation_score(
            legacy_report_text, resolver_winner.fact_id
        )[0]
        if pre_v9_member_indexes:
            legacy_resolution_key = (
                _SEVERITY_RANK.get(
                    str(resolver_winner_identity["legacy_severity"]), 99
                ),
                -legacy_report_score,
                str(resolver_winner_identity["legacy_discovered_at"]),
                int(identities[stable_index]["legacy_order"]),
                stable_source,
            )
        else:
            legacy_resolution_key = (
                100,
                0,
                "",
                int(identities[stable_index]["legacy_order"]),
                stable_source,
            )
        merged_candidates.append((
            winner.model_copy(
                update={
                    "id": public_id,
                    "status": status,
                    "description": description,
                    "source_fact_ids": related_source_ids,
                    "related_fact_ids": related_fact_ids,
                    "member_projection_ids": [item.id for item in items],
                    "evidence": evidence,
                    "process": process,
                    "proof_packets": proof_packets,
                }
            ),
            signature,
            stable_source,
            stable_discovered_at,
            identities[winner_index]["score"],
            legacy_resolution_key,
        ))

    public_id_counts: dict[str, int] = {}
    public_id_keepers: dict[str, tuple[int, int, str, int, str]] = {}
    for item, _signature, _stable_source, _stable_discovered_at, _score, resolution_key in merged_candidates:
        public_id_counts[item.id] = public_id_counts.get(item.id, 0) + 1
        if item.id not in public_id_keepers or resolution_key < public_id_keepers[item.id]:
            public_id_keepers[item.id] = resolution_key

    reserved_ids = {item.id for item, *_rest in merged_candidates}
    assigned_ids: set[str] = set()
    merged: list[tuple[Vulnerability, tuple[int, int]]] = []
    ordered_candidates = sorted(
        merged_candidates,
        key=lambda candidate: (
            candidate[0].id,
            candidate[5],
            candidate[1],
        ),
    )
    for (
        item,
        signature,
        stable_source,
        _stable_discovered_at,
        score,
        resolution_key,
    ) in ordered_candidates:
        needs_suffix = (
            public_id_counts[item.id] > 1
            and resolution_key != public_id_keepers[item.id]
        )
        if needs_suffix:
            digest = hashlib.sha256(
                f"{signature}\0{stable_source}".encode("utf-8")
            ).hexdigest()
            # Natural IDs contain only ASCII letters, digits, and underscores.
            # A full-digest '~' namespace therefore cannot be claimed later by
            # a newly discovered natural base, so an issued collision URL never
            # moves merely because another Finding appears.
            candidate_id = f"{item.id}~{digest}"
            if candidate_id in reserved_ids or candidate_id in assigned_ids:
                raise RuntimeError("duplicate public vulnerability identity")
            item = item.model_copy(update={"id": candidate_id})
        if item.id in assigned_ids:
            raise RuntimeError("duplicate public vulnerability identity")
        assigned_ids.add(item.id)
        merged.append((item, score))

    return [
        item
        for item, _score in sorted(
            merged,
            key=lambda pair: (
                _SEVERITY_RANK.get(pair[0].severity, 99),
                -pair[1][0],
                str(pair[0].discovered_at or ""),
                pair[0].id,
            ),
        )
    ]


@router.get("", response_model=list[Vulnerability])
def list_vulnerabilities(
    severity: Severity | None = Query(
        default=None,
        description="Optional severity filter (critical, high, medium, low).",
    ),
    project_id: str | None = Query(
        default=None,
        description="Optional project filter; restricts results to one project.",
    ),
    status: VulnerabilityStatus | None = Query(
        default=None,
        description="Optional review status filter (confirmed or ignored).",
    ),
) -> list[Vulnerability]:
    """List vulnerabilities, optionally filtered by severity and/or project.

    The ``severity`` and ``project_id`` query parameters are independent filters
    combined with AND logic (requirements 7.1, 7.2, 7.3): a vulnerability is
    included only when it satisfies *every* active filter. When neither filter
    is supplied the complete list is returned (requirement 7.5).

    ``severity`` is validated against the allowed levels by FastAPI, so an
    unsupported value yields a 422 validation error. When ``project_id`` refers
    to a project that does not exist, the request is rejected with a 404 rather
    than silently returning an empty list (design error handling: "Project not
    found (filter)"). A valid filter that simply matches nothing returns an
    empty list (requirement 7.4).

    Each result includes the finding's ``title``, ``severity`` and source
    ``project_name`` (requirement 6.3), resolved by joining ``vulnerabilities``
    with ``projects``. Identity assignment always sees the whole selected
    project before view filters are applied, so links do not depend on the
    current severity or review-status view.
    """
    params: list[str] = []
    where_sql = ""
    if project_id is not None:
        where_sql = "WHERE v.project_id = ?"
        params.append(project_id)

    with get_conn() as conn:
        if project_id is not None:
            exists = conn.execute(
                "SELECT 1 FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if exists is None:
                raise HTTPException(status_code=404, detail="Project not found")

        rows = conn.execute(_vulnerability_select(where_sql), params).fetchall()

    vulnerabilities = _merge_vulnerabilities(
        [_row_to_vulnerability(row) for row in rows],
        project_scope={project_id} if project_id is not None else None,
    )
    if severity is not None:
        vulnerabilities = [
            vulnerability
            for vulnerability in vulnerabilities
            if vulnerability.severity == severity
        ]
    if status is not None:
        vulnerabilities = [
            vulnerability
            for vulnerability in vulnerabilities
            if vulnerability.status == status
        ]
    return vulnerabilities


@router.get("/summary", response_model=VulnerabilitySummary)
def vulnerabilities_summary() -> VulnerabilitySummary:
    """Return the total vulnerability counts grouped by severity level.

    Provides the per-severity totals shown on the report page (requirement
    6.3). When no vulnerabilities exist, every severity count is zero — the
    :class:`VulnerabilitySummary` field defaults guarantee a complete object
    with all four levels present (requirement 6.7).
    """
    counts = {"critical": 0, "high": 0, "medium": 0, "low": 0}

    with get_conn() as conn:
        rows = conn.execute(_vulnerability_select(""), []).fetchall()

    for vuln in _merge_vulnerabilities([_row_to_vulnerability(row) for row in rows]):
        if vuln.severity in counts:
            counts[vuln.severity] += 1

    return VulnerabilitySummary(**counts)


@router.post("/{vulnerability_id}/evidence/screenshot")
def upload_vulnerability_screenshot(vulnerability_id: str, payload: ScreenshotEvidenceUpload) -> dict[str, str]:
    target = next(
        (item for item in _query_filtered_vulnerabilities(None, None) if item.id == vulnerability_id),
        None,
    )
    if target is None:
        raise HTTPException(404, "Vulnerability not found")
    mime = payload.mime_type.lower().strip()
    if mime not in {"image/png", "image/jpeg"}:
        raise HTTPException(422, "PNG 또는 JPEG 스크린샷만 지원합니다")
    try:
        content = base64.b64decode(payload.content_base64, validate=True)
    except Exception as exc:
        raise HTTPException(422, "스크린샷 내용이 유효하지 않습니다") from exc
    valid_magic = content.startswith(b"\x89PNG\r\n\x1a\n") or content.startswith(b"\xff\xd8\xff")
    if not valid_magic or len(content) > 8 * 1024 * 1024:
        raise HTTPException(422, "스크린샷이 유효하지 않거나 8MB를 초과합니다")
    artifact_id = f"evi_{uuid.uuid4().hex[:16]}"
    with get_conn() as conn:
        check_project_mutable(conn, target.project_id)
        conn.execute(
            """
            INSERT INTO report_evidence_artifacts
                (id, project_id, fact_id, kind, filename, mime_type, content, sha256, created_at)
            VALUES (?, ?, ?, 'screenshot', ?, ?, ?, ?, ?)
            """,
            (
                artifact_id, target.project_id, target.fact_id, payload.filename,
                mime, content, hashlib.sha256(content).hexdigest(),
                datetime.now(timezone.utc).isoformat(),
            ),
        )
    return {"id": artifact_id, "status": "saved"}


@router.get("/{vulnerability_id}/evidence")
def list_vulnerability_evidence(vulnerability_id: str) -> list[dict]:
    target = next(
        (item for item in _query_filtered_vulnerabilities(None, None) if item.id == vulnerability_id),
        None,
    )
    if target is None:
        raise HTTPException(404, "Vulnerability not found")
    fact_ids = target.related_fact_ids or [target.fact_id]
    placeholders = ",".join("?" for _ in fact_ids)
    with get_conn() as conn:
        rows = conn.execute(
            f"SELECT id, kind, filename, mime_type, created_at FROM report_evidence_artifacts "
            f"WHERE project_id = ? AND fact_id IN ({placeholders}) ORDER BY created_at",
            (target.project_id, *fact_ids),
        ).fetchall()
    return [dict(row) for row in rows]


@router.get("/{vulnerability_id}/report", response_model=VulnerabilityNarrativeReport)
def vulnerability_report(
    vulnerability_id: str,
    use_model: bool = Query(False),
) -> VulnerabilityNarrativeReport:
    """Generate a read-only delivery-grade report draft for one vulnerability.

    This endpoint does not mutate vulnerability state. It composes a structured
    report from the already-merged vulnerability plus its related facts and
    proof data, and it may optionally ask the dedicated report model to polish
    the narrative. If the model is unavailable, the deterministic template
    version is returned.
    """
    vulnerabilities = _query_filtered_vulnerabilities(
        None,
        None,
        vulnerability_id=vulnerability_id,
    )
    return compose_vulnerability_report(vulnerabilities[0], use_model=use_model)


# Columns emitted, in order, for each vulnerability in a CSV export. Mirrors the
# fields required by requirement 8.2 (severity, title, description, project name,
# discovery date).
_CSV_COLUMNS = (
    "severity",
    "title",
    "description",
    "project_name",
    "discovered_at",
    "fact_id",
    "related_fact_ids",
    "evidence",
    "proof_packets",
)

# Severity levels in display order, used to render the summary section so the
# per-level counts always appear in a stable, most-severe-first order.
_SUMMARY_ORDER = ("critical", "high", "medium", "low")


def _query_filtered_vulnerabilities(
    severity: str | None,
    project_id: str | None,
    vulnerability_id: str | None = None,
    vulnerability_ids: list[str] | None = None,
    status: str | None = None,
) -> list[Vulnerability]:
    """Load vulnerabilities matching the active filters for export.

    This mirrors the filtering and ordering of :func:`list_vulnerabilities`
    (AND-combined ``severity`` / ``project_id`` filters, most-severe-first
    ordering) so an export reflects exactly what the user is viewing
    (requirement 8.1). It is a self-contained helper rather than a shared call
    into the list endpoint to keep that endpoint untouched.

    A ``project_id`` that does not exist yields a 404, consistent with the list
    endpoint; a valid filter that matches nothing yields an empty list, which
    the export layer renders as a summary-only file (requirement 8.5).
    """
    params: list[str] = []
    where_sql = ""
    if project_id is not None:
        where_sql = "WHERE v.project_id = ?"
        params.append(project_id)

    with get_conn() as conn:
        if project_id is not None:
            exists = conn.execute(
                "SELECT 1 FROM projects WHERE id = ?", (project_id,)
            ).fetchone()
            if exists is None:
                raise HTTPException(status_code=404, detail="Project not found")

        rows = conn.execute(_vulnerability_select(where_sql), params).fetchall()

    vulnerabilities = _merge_vulnerabilities(
        [_row_to_vulnerability(row) for row in rows],
        project_scope={project_id} if project_id is not None else None,
    )
    if severity is not None:
        vulnerabilities = [
            vulnerability
            for vulnerability in vulnerabilities
            if vulnerability.severity == severity
        ]
    if status is not None:
        vulnerabilities = [
            vulnerability
            for vulnerability in vulnerabilities
            if vulnerability.status == status
        ]
    if vulnerability_id is not None:
        vulnerabilities = [v for v in vulnerabilities if v.id == vulnerability_id]
        if not vulnerabilities:
            raise HTTPException(status_code=404, detail="Vulnerability not found")
    if vulnerability_ids is not None:
        wanted = set(vulnerability_ids)
        vulnerabilities = [v for v in vulnerabilities if v.id in wanted]
        if not vulnerabilities:
            raise HTTPException(status_code=404, detail="Vulnerabilities not found")
    return vulnerabilities


def _summarize(vulnerabilities: list[Vulnerability]) -> dict[str, int]:
    """Compute per-severity counts over an already-filtered result set.

    Counting the filtered rows (rather than re-querying the whole table)
    guarantees the summary totals sum to the number of exported vulnerabilities
    (requirement 8.3). When the list is empty every count is zero, producing the
    summary-only export of requirement 8.5.
    """
    counts = {level: 0 for level in _SUMMARY_ORDER}
    for vuln in vulnerabilities:
        if vuln.severity in counts:
            counts[vuln.severity] += 1
    return counts


def _render_json_export(vulnerabilities: list[Vulnerability]) -> str:
    """Render the JSON export body.

    The summary counts are placed in a top-level ``summary`` object and the
    findings (each carrying severity, description and project name, among the
    full set of fields) in a ``vulnerabilities`` array (requirements 8.1, 8.3).
    """
    payload = {
        "summary": _summarize(vulnerabilities),
        "vulnerabilities": [vuln.model_dump() for vuln in vulnerabilities],
    }
    return json.dumps(payload, indent=2, ensure_ascii=False)


def _csv_cell(value) -> str:
    if isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    return str(value or "")


def _render_csv_export(vulnerabilities: list[Vulnerability]) -> str:
    """Render the CSV export body.

    A summary section (per-severity counts) is written as header rows that
    precede the data rows (requirement 8.3), followed by a blank separator row,
    the column header, and one row per vulnerability with the severity, title,
    description, project name and discovery date columns (requirement 8.2).
    With zero vulnerabilities only the summary section and column header are
    emitted (requirement 8.5).
    """
    counts = _summarize(vulnerabilities)

    buffer = io.StringIO()
    writer = csv.writer(buffer)

    # Summary section as leading header rows.
    writer.writerow(["summary"])
    writer.writerow(["severity", "count"])
    for level in _SUMMARY_ORDER:
        writer.writerow([level, counts[level]])

    # Blank separator row between the summary section and the data table.
    writer.writerow([])

    # Data table: column header followed by one row per vulnerability.
    writer.writerow(list(_CSV_COLUMNS))
    for vuln in vulnerabilities:
        writer.writerow([_csv_cell(getattr(vuln, column)) for column in _CSV_COLUMNS])

    return buffer.getvalue()


def _md_escape(text: str) -> str:
    return str(text or "").replace("|", "\\|")


def _render_markdown_export(vulnerabilities: list[Vulnerability]) -> str:
    """Render a penetration-test style Markdown report.

    Markdown is the most faithful lightweight format for this product report:
    tables stay readable, request/response proof packets fit naturally in
    fenced code blocks, and users can convert the file to PDF/Word later with a
    dedicated renderer.
    """
    counts = _summarize(vulnerabilities)
    lines: list[str] = [
        f"# {_report_title(vulnerabilities)}",
        "",
        "> Rabbit 자동 보안 탐색이 생성한 취약점 보고서입니다. 프로젝트와 취약점별로 확인된 사실, 핵심 증거, 입증 데이터 패킷 및 발견 과정을 정리했습니다.",
        "",
        "## 목차",
        "",
        "- [보고서 개요](#보고서-개요)",
        "- [취약점 목록](#취약점-목록)",
    ]
    for project_id, project_name, _items in _project_groups(vulnerabilities):
        anchor = f"프로젝트-{project_name}-{project_id}".lower()
        lines.append(f"- [프로젝트: {project_name} ({project_id})](#{anchor})")
    lines.extend(
        [
            "",
            "---",
            "",
        "## 보고서 개요",
        "",
        "| 지표 | 수량 |",
        "| --- | ---: |",
        f"| 전체 취약점 | {len(vulnerabilities)} |",
        f"| 치명적 | {counts['critical']} |",
        f"| 높음 | {counts['high']} |",
        f"| 중간 | {counts['medium']} |",
        f"| 낮음 | {counts['low']} |",
        "",
        ]
    )
    if not vulnerabilities:
        lines.extend(["현재 범위에 취약점이 없습니다.", ""])
        return "\n".join(lines)

    lines.extend(
        [
            "---",
            "",
            "## 취약점 목록",
            "",
            "| ID | 취약점 이름 | 프로젝트 | 심각도 | 확인된 사실 | 발견 시각 |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for index, vuln in enumerate(vulnerabilities, start=1):
        lines.append(
            f"| H-{index:02d} | {_md_escape(vuln.title)} | "
            f"{_md_escape(vuln.project_name)} (`{_md_escape(vuln.project_id)}`) | "
            f"{_SEVERITY_LABELS.get(vuln.severity, vuln.severity)} | "
            f"`{_md_escape(vuln.fact_id)}` | {_md_escape(vuln.discovered_at)} |"
        )
    lines.append("")

    for project_id, project_name, items in _project_groups(vulnerabilities):
        lines.extend(["---", "", f"## 프로젝트: {project_name} (`{project_id}`)", ""])
        for index, vuln in enumerate(items, start=1):
            composed = compose_vulnerability_report(vuln, use_model=False)
            lines.extend(
                [
                    f"### {index}. {vuln.title}",
                    "",
                    f"> 위험 등급: **{_SEVERITY_LABELS.get(vuln.severity, vuln.severity)}**; 확인된 사실: `{_md_escape(vuln.fact_id)}`.",
                    "",
                    "| 필드 | 내용 |",
                    "| --- | --- |",
                    f"| 심각도 | {_SEVERITY_LABELS.get(vuln.severity, vuln.severity)} |",
                    f"| 확인된 사실 | `{_md_escape(vuln.fact_id)}` |",
                    f"| 관련 사실 | {_md_escape(', '.join(vuln.related_fact_ids or [vuln.fact_id]))} |",
                    f"| 출처 의도 | {_md_escape(vuln.source_intent_id or '기록 없음')} |",
                    f"| 작업 노드 | {_md_escape(vuln.source_worker or '기록 없음')} |",
                    f"| 발견 시각 | {_md_escape(vuln.discovered_at)} |",
                    "",
                ]
            )
            lines.extend(render_narrative_markdown(composed))

            lines.extend(["#### 취약점 입증 데이터 패킷", ""])
            packets = vuln.proof_packets or []
            if not packets:
                lines.extend(["실제 요청/응답 데이터 패킷이 기록되지 않았습니다.", ""])
            for packet_index, packet in enumerate(packets, start=1):
                lines.extend(
                    [
                        f"**입증 {packet_index}: {packet.get('title') or '취약점 입증'}**",
                        "",
                        "요청 데이터 패킷:",
                        "",
                        "```http",
                        str(packet.get("request") or "기록 없음"),
                        "```",
                        "",
                        "응답/출력:",
                        "",
                        "```text",
                        str(packet.get("response") or "기록 없음"),
                        "```",
                    ]
                )
                if packet.get("note"):
                    lines.extend(["", f"설명: {packet['note']}"])
                lines.append("")

            lines.extend(["#### 취약점 발견 과정", ""])
            for step_index, step in enumerate(vuln.process or [], start=1):
                label = step.get("label") or step.get("type") or "과정"
                step_id = step.get("id") or ""
                worker = f"; 노드: {step.get('worker')}" if step.get("worker") else ""
                time = f"; 시각: {step.get('time')}" if step.get("time") else ""
                lines.append(
                    f"{step_index}. **{label} `{step_id}`**{worker}{time}: "
                    f"{step.get('description') or '설명 없음'}"
                )
            lines.append("")
    return "\n".join(lines).rstrip() + "\n"


_SEVERITY_LABELS = {
    "critical": "치명적",
    "high": "높음",
    "medium": "중간",
    "low": "낮음",
}


def _report_title(vulnerabilities: list[Vulnerability]) -> str:
    if len(vulnerabilities) == 1:
        return f"{vulnerabilities[0].project_name} - 단일 취약점 검증 보고서"
    projects = _unique([v.project_name for v in vulnerabilities])
    if len(projects) == 1:
        return f"{projects[0]} - 침투 테스트 취약점 보고서"
    return "Rabbit 침투 테스트 취약점 보고서"


def _project_groups(vulnerabilities: list[Vulnerability]) -> list[tuple[str, str, list[Vulnerability]]]:
    groups: dict[str, tuple[str, list[Vulnerability]]] = {}
    for vuln in vulnerabilities:
        title, items = groups.setdefault(vuln.project_id, (vuln.project_name, []))
        items.append(vuln)
    return [(project_id, title, items) for project_id, (title, items) in groups.items()]


def _export_filename(vulnerabilities: list[Vulnerability], extension: str) -> str:
    if len(vulnerabilities) == 1:
        base = f"{vulnerabilities[0].project_id}-{vulnerabilities[0].fact_id}"
    else:
        projects = _unique([v.project_id for v in vulnerabilities])
        base = projects[0] if len(projects) == 1 else "vulnerabilities"
    safe = re.sub(r"[^A-Za-z0-9_.-]+", "-", base).strip("-") or "vulnerabilities"
    return f"{safe}.{extension}"


def _raw_projection_members(target: Vulnerability) -> list[Vulnerability]:
    projection_ids = list(dict.fromkeys(target.member_projection_ids))
    if not projection_ids:
        raise HTTPException(409, "Vulnerability projection identity is unavailable; retry")
    placeholders = ",".join("?" for _ in projection_ids)
    with get_conn() as conn:
        rows = conn.execute(
            _vulnerability_select(
                f"WHERE v.project_id = ? AND v.id IN ({placeholders})"
            ),
            (target.project_id, *projection_ids),
        ).fetchall()
    if len(rows) != len(projection_ids):
        raise HTTPException(409, "Vulnerability projection changed; retry")
    return [_row_to_vulnerability(row) for row in rows]


def _apply_merged_vulnerability_status(
    target: Vulnerability,
    members: list[Vulnerability],
    status: VulnerabilityStatus,
) -> None:
    projection_ids = [member.id for member in members]
    placeholders = ",".join("?" for _ in projection_ids)
    with get_conn() as conn:
        check_project_mutable(conn, target.project_id)
        cursor = conn.execute(
            f"""
            UPDATE vulnerabilities
            SET status = ?
            WHERE project_id = ? AND id IN ({placeholders})
            """,
            [status, target.project_id, *projection_ids],
        )
        if cursor.rowcount != len(projection_ids):
            raise HTTPException(409, "Vulnerability projection changed; retry")


@router.patch("/{vulnerability_id}/status", response_model=Vulnerability)
def update_vulnerability_status(
    vulnerability_id: str, payload: VulnerabilityStatusUpdate
) -> Vulnerability:
    """Mark a merged vulnerability as confirmed or ignored.

    The UI shows merged report findings. Updating one therefore applies the
    requested state only to the exact raw projection members of that report;
    another Finding may share a source Fact without sharing review authority.
    """
    all_vulnerabilities = _query_filtered_vulnerabilities(None, None)
    target = next((vuln for vuln in all_vulnerabilities if vuln.id == vulnerability_id), None)
    if target is None:
        raise HTTPException(status_code=404, detail="Vulnerability not found")

    members = _raw_projection_members(target)

    _apply_merged_vulnerability_status(target, members, payload.status)
    _record_review_status(members, payload.status)
    status_label = "무시됨" if payload.status == "ignored" else "확인됨"
    record_audit(
        "vulnerability.status",
        f"취약점 '{target.title}' 상태를 {status_label}으로 변경",
        target_type="vulnerability",
        target_id=vulnerability_id,
    )
    record_notification(
        "취약점 상태가 업데이트되었습니다",
        level="warning" if payload.status == "ignored" else "success",
        body=f"{target.project_name} · {target.fact_id} · {status_label}",
        link="#/vulnerabilities",
    )
    return target.model_copy(update={"status": payload.status})


@router.post("/batch/status", response_model=VulnerabilityBatchStatusResult)
def batch_update_vulnerability_status(payload: VulnerabilityBatchStatusUpdate) -> VulnerabilityBatchStatusResult:
    """Update the review status for multiple merged vulnerabilities at once."""
    all_vulnerabilities = _query_filtered_vulnerabilities(None, None)
    by_id = {vuln.id: vuln for vuln in all_vulnerabilities}
    targets = [by_id[item] for item in payload.ids if item in by_id]
    if not targets:
        raise HTTPException(status_code=404, detail="Vulnerabilities not found")

    missing_ids = [item for item in payload.ids if item not in by_id]
    with get_conn() as conn:
        for project_id in {target.project_id for target in targets}:
            check_project_mutable(conn, project_id)
    for target in targets:
        members = _raw_projection_members(target)
        _apply_merged_vulnerability_status(target, members, payload.status)
        _record_review_status(members, payload.status)

    status_label = "무시됨" if payload.status == "ignored" else "확인됨"
    record_audit(
        "vulnerability.batch_status",
        f"취약점 {len(targets)}개의 상태를 {status_label}으로 일괄 변경",
        target_type="vulnerability",
        detail=", ".join(target.id for target in targets[:10]),
    )
    record_notification(
        "취약점 상태 일괄 업데이트",
        level="warning" if payload.status == "ignored" else "success",
        body=f"취약점 {len(targets)}개를 {status_label}으로 표시했습니다",
        link="#/vulnerabilities",
    )
    return VulnerabilityBatchStatusResult(
        count=len(targets),
        status=payload.status,
        ids=[target.id for target in targets],
        missing_ids=missing_ids,
    )


def _report_lines(vulnerabilities: list[Vulnerability]) -> list[str]:
    counts = _summarize(vulnerabilities)
    lines = [
        "Rabbit 취약점 보고서",
        "",
        "보고서 개요",
        f"치명적: {counts['critical']}  높음: {counts['high']}  중간: {counts['medium']}  낮음: {counts['low']}",
        f"전체 취약점: {len(vulnerabilities)}",
        "",
    ]
    if not vulnerabilities:
        lines.append("현재 필터 조건에 해당하는 취약점이 없습니다.")
        return lines

    for index, vuln in enumerate(vulnerabilities, start=1):
        lines.extend(
            [
                f"{index}. {vuln.title}",
                f"심각도: {_SEVERITY_LABELS.get(vuln.severity, vuln.severity)}",
                f"프로젝트: {vuln.project_name} ({vuln.project_id})",
                f"확인된 사실: {vuln.fact_id}",
                f"관련 사실: {', '.join(vuln.related_fact_ids or [vuln.fact_id])}",
                f"발견 시각: {vuln.discovered_at}",
                "취약점 설명:",
                vuln.description,
                "핵심 증거:",
            ]
        )
        for evidence in vuln.evidence or ["기록 없음"]:
            lines.append(f"- {evidence}")
        if vuln.proof_packets:
            lines.append("취약점 입증 데이터 패킷:")
            for packet_index, packet in enumerate(vuln.proof_packets, start=1):
                lines.append(f"입증 {packet_index}: {packet.get('title') or '취약점 입증'}")
                lines.append("요청:")
                lines.extend(str(packet.get("request") or "기록 없음").splitlines())
                lines.append("응답/출력:")
                lines.extend(str(packet.get("response") or "기록 없음").splitlines())
                note = packet.get("note")
                if note:
                    lines.append(f"설명: {note}")
        else:
            lines.extend(["취약점 입증 데이터 패킷:", "실제 요청/응답 데이터 패킷이 기록되지 않았습니다."])
        if vuln.process:
            lines.append("취약점 발견 과정:")
            for step_index, step in enumerate(vuln.process, start=1):
                step_type = step.get("type", "과정")
                step_id = step.get("id", "")
                desc = step.get("description", "")
                lines.append(f"{step_index}. {step_type} {step_id}: {desc}")
        lines.append("")
    return lines


def _report_plain_lines(vulnerabilities: list[Vulnerability]) -> list[str]:
    counts = _summarize(vulnerabilities)
    lines = [
        _report_title(vulnerabilities),
        "보고서 개요",
        f"전체 취약점: {len(vulnerabilities)}",
        f"치명적: {counts['critical']}    높음: {counts['high']}    중간: {counts['medium']}    낮음: {counts['low']}",
        "",
    ]
    if not vulnerabilities:
        return lines + ["현재 범위에 취약점이 없습니다."]

    lines.extend(["취약점 목록", "ID | 취약점 이름 | 프로젝트 | 심각도 | 확인된 사실", "-" * 72])
    for index, vuln in enumerate(vulnerabilities, start=1):
        lines.append(
            f"{index:02d} | {vuln.title} | {vuln.project_name}({vuln.project_id}) | "
            f"{_SEVERITY_LABELS.get(vuln.severity, vuln.severity)} | {vuln.fact_id}"
        )
    lines.append("")

    for project_id, project_name, items in _project_groups(vulnerabilities):
        lines.extend([f"프로젝트: {project_name} ({project_id})", "-" * 72])
        for index, vuln in enumerate(items, start=1):
            composed = compose_vulnerability_report(vuln, use_model=False)
            lines.extend(
                [
                    f"{index}. {vuln.title}",
                    f"심각도: {_SEVERITY_LABELS.get(vuln.severity, vuln.severity)}",
                    f"확인된 사실: {vuln.fact_id}",
                    f"관련 사실: {', '.join(vuln.related_fact_ids or [vuln.fact_id])}",
                    f"발견 시각: {vuln.discovered_at}",
                ]
            )
            lines.extend(render_narrative_plain_lines(composed))
            lines.append("취약점 입증 데이터 패킷:")
            packets = vuln.proof_packets or []
            if not packets:
                lines.append("실제 요청/응답 데이터 패킷이 기록되지 않았습니다.")
            for packet_index, packet in enumerate(packets, start=1):
                lines.extend(
                    [
                        f"입증 {packet_index}: {packet.get('title') or '취약점 입증'}",
                        "요청:",
                        str(packet.get("request") or "기록 없음"),
                        "응답/출력:",
                        str(packet.get("response") or "기록 없음"),
                    ]
                )
                if packet.get("note"):
                    lines.append(f"설명: {packet['note']}")
            lines.append("취약점 발견 과정:")
            for step_index, step in enumerate(vuln.process or [], start=1):
                lines.append(
                    f"{step_index}. {step.get('label') or step.get('type') or '과정'} "
                    f"{step.get('id') or ''}: {step.get('description') or '설명 없음'}"
                )
            lines.append("")
    return lines


def _wrap_report_line(line: str, width: int = 42) -> list[str]:
    if not line:
        return [""]
    chunks: list[str] = []
    current = ""
    units = re.split(r"(\s+)", line)
    for unit in units:
        if not unit:
            continue
        if unit.isspace():
            if current and not current.endswith(" "):
                current += " "
            continue
        while len(unit) > width:
            if current:
                chunks.append(current.rstrip())
                current = ""
            chunks.append(unit[:width])
            unit = unit[width:]
        if len(current) + len(unit) > width:
            if current:
                chunks.append(current.rstrip())
            current = unit
        else:
            current += unit
    if current:
        chunks.append(current.rstrip())
    return chunks or [""]


def _pdf_hex_text(text: str) -> str:
    return text.encode("utf-16-be", errors="replace").hex().upper()


def _render_pdf_export(vulnerabilities: list[Vulnerability]) -> bytes:
    wrapped: list[str] = []
    for line in _report_plain_lines(vulnerabilities):
        wrapped.extend(_wrap_report_line(line, 54))

    lines_per_page = 42
    pages = [wrapped[i : i + lines_per_page] for i in range(0, len(wrapped), lines_per_page)]
    pages = pages or [[_report_title(vulnerabilities), "", "현재 범위에 취약점이 없습니다."]]

    objects: list[bytes] = [b"" for _ in range(5)]
    page_object_numbers: list[int] = []
    for page_lines in pages:
        stream_lines = [
            "0.96 0.98 1 rg 0 0 595 842 re f",
            "0.02 0.32 0.62 rg 0 806 595 36 re f",
            "0.86 0.92 1 rg 42 705 511 58 re f",
        ]
        y = 818
        for idx, line in enumerate(page_lines):
            font_size = 16 if idx == 0 else 10
            if line in ("보고서 개요", "취약점 목록") or line.startswith("프로젝트:"):
                font_size = 13
                y -= 6
            stream_lines.append(f"BT /F1 {font_size} Tf {48} {y} Td <{_pdf_hex_text(line)}> Tj ET")
            y -= 16 if font_size >= 13 else 13
        stream = "\n".join(stream_lines).encode("ascii")
        content_obj = len(objects) + 1
        objects.append(
            b"<< /Length " + str(len(stream)).encode("ascii") + b" >>\nstream\n" + stream + b"\nendstream"
        )
        page_obj = len(objects) + 1
        page_object_numbers.append(page_obj)
        objects.append(
            (
                f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] "
                f"/Resources << /Font << /F1 3 0 R >> >> /Contents {content_obj} 0 R >>"
            ).encode("ascii")
        )

    objects[0] = b"<< /Type /Catalog /Pages 2 0 R >>"
    kids = " ".join(f"{num} 0 R" for num in page_object_numbers)
    objects[1] = f"<< /Type /Pages /Kids [{kids}] /Count {len(page_object_numbers)} >>".encode("ascii")
    objects[2] = b"<< /Type /Font /Subtype /Type0 /BaseFont /HYSMyeongJo-Medium /Encoding /UniKS-UCS2-H /DescendantFonts [4 0 R] >>"
    objects[3] = b"<< /Type /Font /Subtype /CIDFontType0 /BaseFont /HYSMyeongJo-Medium /CIDSystemInfo << /Registry (Adobe) /Ordering (Korea1) /Supplement 1 >> /FontDescriptor 5 0 R >>"
    objects[4] = b"<< /Type /FontDescriptor /FontName /HYSMyeongJo-Medium /Flags 6 /FontBBox [0 -200 1000 900] /ItalicAngle 0 /Ascent 880 /Descent -120 /CapHeight 880 /StemV 80 >>"

    buffer = io.BytesIO()
    buffer.write(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = [0]
    for index, obj in enumerate(objects, start=1):
        offsets.append(buffer.tell())
        buffer.write(f"{index} 0 obj\n".encode("ascii"))
        buffer.write(obj)
        buffer.write(b"\nendobj\n")
    xref = buffer.tell()
    buffer.write(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    buffer.write(b"0000000000 65535 f \n")
    for offset in offsets[1:]:
        buffer.write(f"{offset:010d} 00000 n \n".encode("ascii"))
    buffer.write(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref}\n%%EOF\n"
        ).encode("ascii")
    )
    return buffer.getvalue()


def _docx_paragraph(text: str, style: str | None = None, color: str | None = None) -> str:
    style_xml = f'<w:pStyle w:val="{style}"/>' if style else ""
    color_xml = f'<w:color w:val="{color}"/>' if color else ""
    return (
        "<w:p>"
        f"<w:pPr>{style_xml}</w:pPr>"
        f"<w:r><w:rPr>{color_xml}</w:rPr><w:t xml:space=\"preserve\">{xml_escape(text)}</w:t></w:r>"
        "</w:p>"
    )


def _docx_table(rows: list[list[str]], header: bool = False) -> str:
    xml = ['<w:tbl><w:tblPr><w:tblStyle w:val="TableGrid"/><w:tblW w:w="0" w:type="auto"/></w:tblPr>']
    for row_index, row in enumerate(rows):
        xml.append("<w:tr>")
        for cell in row:
            shade = '<w:shd w:fill="F3F7FB"/>' if header and row_index == 0 else ""
            xml.append(
                "<w:tc><w:tcPr>"
                + shade
                + "</w:tcPr><w:p><w:r><w:t xml:space=\"preserve\">"
                + xml_escape(str(cell or ""))
                + "</w:t></w:r></w:p></w:tc>"
            )
        xml.append("</w:tr>")
    xml.append("</w:tbl>")
    return "".join(xml)


def _docx_pre_block(text: str) -> str:
    rows = [[line] for line in str(text or "기록 없음").splitlines() or ["기록 없음"]]
    return _docx_table(rows)


def _render_docx_export(vulnerabilities: list[Vulnerability]) -> bytes:
    counts = _summarize(vulnerabilities)
    body: list[str] = [
        _docx_paragraph(_report_title(vulnerabilities), style="Title", color="0F172A"),
        _docx_paragraph("보고서 개요", style="Heading1"),
        _docx_table(
            [
                ["전체 취약점", "치명적", "높음", "중간", "낮음"],
                [str(len(vulnerabilities)), str(counts["critical"]), str(counts["high"]), str(counts["medium"]), str(counts["low"])],
            ],
            header=True,
        ),
    ]
    if vulnerabilities:
        body.extend(
            [
                _docx_paragraph("취약점 목록", style="Heading1"),
                _docx_table(
                    [["ID", "취약점 이름", "프로젝트", "심각도", "확인된 사실"]]
                    + [
                        [
                            f"H-{idx:02d}",
                            v.title,
                            f"{v.project_name} ({v.project_id})",
                            _SEVERITY_LABELS.get(v.severity, v.severity),
                            v.fact_id,
                        ]
                        for idx, v in enumerate(vulnerabilities, start=1)
                    ],
                    header=True,
                ),
            ]
        )
    for project_id, project_name, items in _project_groups(vulnerabilities):
        body.append(_docx_paragraph(f"프로젝트: {project_name} ({project_id})", style="Heading1"))
        for idx, vuln in enumerate(items, start=1):
            body.extend(
                [
                    _docx_paragraph(f"{idx}. {vuln.title}", style="Heading2"),
                    _docx_table(
                        [
                            ["필드", "내용"],
                            ["심각도", _SEVERITY_LABELS.get(vuln.severity, vuln.severity)],
                            ["확인된 사실", vuln.fact_id],
                            ["관련 사실", ", ".join(vuln.related_fact_ids or [vuln.fact_id])],
                            ["발견 시각", vuln.discovered_at],
                            ["작업 노드", vuln.source_worker or "기록 없음"],
                        ],
                        header=True,
                    ),
                    _docx_paragraph("취약점 설명", style="Heading3"),
                    _docx_paragraph(vuln.description),
                    _docx_paragraph("핵심 증거", style="Heading3"),
                ]
            )
            body.append(_docx_table([["증거"]] + [[item] for item in (vuln.evidence or ["기록 없음"])], header=True))
            body.append(_docx_paragraph("취약점 입증 데이터 패킷", style="Heading3"))
            packets = vuln.proof_packets or []
            if not packets:
                body.append(_docx_paragraph("실제 요청/응답 데이터 패킷이 기록되지 않았습니다."))
            for packet_index, packet in enumerate(packets, start=1):
                body.append(_docx_paragraph(f"입증 {packet_index}: {packet.get('title') or '취약점 입증'}", style="Heading4"))
                body.append(_docx_table([["요청 데이터 패킷", "응답/출력"], [packet.get("request") or "기록 없음", packet.get("response") or "기록 없음"]], header=True))
                if packet.get("note"):
                    body.append(_docx_paragraph(f"설명: {packet['note']}"))
            body.append(_docx_paragraph("취약점 발견 과정", style="Heading3"))
            body.append(
                _docx_table(
                    [["단계", "유형/ID", "설명"]]
                    + [
                        [
                            str(step_index),
                            f"{step.get('label') or step.get('type') or '과정'} {step.get('id') or ''}",
                            step.get("description") or "설명 없음",
                        ]
                        for step_index, step in enumerate(vuln.process or [], start=1)
                    ],
                    header=True,
                )
            )
    if not vulnerabilities:
        body.append(_docx_paragraph("현재 범위에 취약점이 없습니다."))
    document_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        "<w:body>"
        + "".join(body)
        + '<w:sectPr><w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1440" w:right="1440" w:bottom="1440" w:left="1440"/></w:sectPr>'
        "</w:body></w:document>"
    )
    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        '<w:style w:type="paragraph" w:styleId="Title"><w:name w:val="Title"/>'
        '<w:rPr><w:b/><w:sz w:val="40"/></w:rPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading1"><w:name w:val="Heading 1"/><w:pPr><w:spacing w:before="360" w:after="120"/></w:pPr><w:rPr><w:b/><w:sz w:val="30"/><w:color w:val="0F4C81"/></w:rPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading2"><w:name w:val="Heading 2"/><w:pPr><w:spacing w:before="280" w:after="80"/></w:pPr><w:rPr><w:b/><w:sz w:val="24"/></w:rPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading3"><w:name w:val="Heading 3"/><w:pPr><w:spacing w:before="220" w:after="80"/></w:pPr><w:rPr><w:b/><w:sz w:val="21"/><w:color w:val="334155"/></w:rPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading4"><w:name w:val="Heading 4"/><w:pPr><w:spacing w:before="160" w:after="80"/></w:pPr><w:rPr><w:b/><w:sz w:val="20"/></w:rPr></w:style>'
        '<w:style w:type="table" w:styleId="TableGrid"><w:name w:val="Table Grid"/><w:tblPr><w:tblBorders><w:top w:val="single" w:sz="4" w:color="D7DEE8"/><w:left w:val="single" w:sz="4" w:color="D7DEE8"/><w:bottom w:val="single" w:sz="4" w:color="D7DEE8"/><w:right w:val="single" w:sz="4" w:color="D7DEE8"/><w:insideH w:val="single" w:sz="4" w:color="D7DEE8"/><w:insideV w:val="single" w:sz="4" w:color="D7DEE8"/></w:tblBorders><w:tblCellMar><w:top w:w="120" w:type="dxa"/><w:left w:w="120" w:type="dxa"/><w:bottom w:w="120" w:type="dxa"/><w:right w:w="120" w:type="dxa"/></w:tblCellMar></w:tblPr></w:style>'
        "</w:styles>"
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as docx:
        docx.writestr(
            "[Content_Types].xml",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
            '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>'
            "</Types>",
        )
        docx.writestr(
            "_rels/.rels",
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>'
            "</Relationships>",
        )
        docx.writestr("word/document.xml", document_xml)
        docx.writestr("word/styles.xml", styles_xml)
    return buffer.getvalue()


def _describe_export_scope(vulnerabilities: list[Vulnerability], project_id: str | None) -> tuple[str, str | None, str | None]:
    """Return a human-readable scope label plus the resolved project id/name."""
    if len(vulnerabilities) == 1:
        only = vulnerabilities[0]
        return f"{only.project_name} · {only.fact_id}", only.project_id, only.project_name
    project_ids = {item.project_id for item in vulnerabilities}
    if project_id and len(project_ids) == 1:
        name = vulnerabilities[0].project_name if vulnerabilities else project_id
        return f"{name} ({len(vulnerabilities)}개)", project_id, name
    if len(project_ids) == 1 and vulnerabilities:
        only_name = vulnerabilities[0].project_name
        return f"{only_name} ({len(vulnerabilities)}개)", vulnerabilities[0].project_id, only_name
    return f"전체 취약점 ({len(vulnerabilities)}개)", None, None


def _record_export(
    vulnerabilities: list[Vulnerability],
    *,
    fmt: str,
    filename: str,
    project_id: str | None,
    severity: str | None,
    status: str | None,
) -> None:
    """Persist a single export action to the ``export_records`` table.

    Best-effort: a logging failure must never break the actual download, so any
    database error is swallowed.
    """
    scope, resolved_project_id, project_name = _describe_export_scope(vulnerabilities, project_id)
    try:
        with get_conn() as conn:
            conn.execute(
                """
                INSERT INTO export_records
                    (created_at, format, filename, scope, vulnerability_count,
                     project_id, project_name, severity, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    datetime.now(timezone.utc).isoformat(),
                    fmt,
                    filename,
                    scope,
                    len(vulnerabilities),
                    resolved_project_id,
                    project_name,
                    severity,
                    status,
                ),
            )
    except Exception:  # pragma: no cover - logging must not break the download
        pass
    record_audit(
        "vulnerability.export",
        f"취약점 보고서 내보내기 ({fmt.upper()}) · {scope}",
        target_type="export",
        target_id=filename,
    )


@router.get("/export-records", response_model=list[ExportRecord])
def list_export_records(limit: int = Query(default=50, ge=1, le=200)) -> list[ExportRecord]:
    """Return the most recent export actions, newest first (导出记录 page)."""
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, created_at, format, filename, scope, vulnerability_count,
                   project_id, project_name, severity, status
            FROM export_records
            ORDER BY datetime(created_at) DESC, id DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
    return [ExportRecord(**dict(row)) for row in rows]


@router.delete("/export-records/{record_id}")
def delete_export_record(record_id: int) -> dict[str, str]:
    """Delete a single export record from history."""
    with get_conn() as conn:
        conn.execute("DELETE FROM export_records WHERE id = ?", (record_id,))
    return {"status": "deleted"}


@router.delete("/export-records")
def clear_export_records() -> dict[str, str]:
    """Clear all export records."""
    with get_conn() as conn:
        conn.execute("DELETE FROM export_records")
    return {"status": "cleared"}


@router.get("/export")
def export_vulnerabilities(
    format: str = Query(
        default="json",
        description="Export format; one of 'json', 'csv', 'md', 'pdf', 'docx', or 'word'.",
    ),
    severity: str | None = Query(
        default=None,
        description="Optional severity filter (critical, high, medium, low).",
    ),
    project_id: str | None = Query(
        default=None,
        description="Optional project filter; restricts the export to one project.",
    ),
    vulnerability_id: str | None = Query(
        default=None,
        description="Optional vulnerability id; restricts the export to one finding.",
    ),
    vulnerability_ids: str | None = Query(
        default=None,
        description="Comma-separated merged vulnerability ids to export.",
    ),
    status: str | None = Query(
        default=None,
        description="Optional review status filter (confirmed or ignored).",
    ),
) -> Response:
    """Export vulnerabilities as a downloadable JSON or CSV file.

    The export respects the active ``severity`` and ``project_id`` filters so it
    contains exactly the vulnerabilities the user is currently viewing
    (requirement 8.1) and embeds a summary of per-severity totals (requirement
    8.3). JSON places the summary in a top-level ``summary`` object; CSV writes
    it as header rows ahead of the data rows.

    An unsupported ``format`` is rejected with a 422 naming the supported
    formats (requirement 8.4). When the filters match nothing, a valid file
    containing only the summary (all counts zero) is returned (requirement 8.5).

    ``severity`` is validated here (rather than via a ``Literal`` query type) so
    an unsupported severity yields the same shaped result as the list endpoint;
    an unknown severity simply matches nothing and produces a summary-only file.
    """
    normalized = format.lower()
    if normalized not in ("json", "csv", "md", "markdown", "pdf", "docx", "word"):
        raise HTTPException(status_code=422, detail="Supported formats: json, csv, md, pdf, docx")

    selected_ids = [item.strip() for item in (vulnerability_ids or "").split(",") if item.strip()] or None
    vulnerabilities = _query_filtered_vulnerabilities(
        severity,
        project_id,
        vulnerability_id,
        vulnerability_ids=selected_ids,
        status=status,
    )

    if normalized == "json":
        body = _render_json_export(vulnerabilities)
        filename = _export_filename(vulnerabilities, "json")
        _record_export(vulnerabilities, fmt="json", filename=filename, project_id=project_id, severity=severity, status=status)
        return Response(
            content=body,
            media_type="application/json",
            headers={
                "Content-Disposition": f'attachment; filename="{filename}"'
            },
        )

    if normalized in ("md", "markdown"):
        body = _render_markdown_export(vulnerabilities)
        filename = _export_filename(vulnerabilities, "md")
        _record_export(vulnerabilities, fmt="md", filename=filename, project_id=project_id, severity=severity, status=status)
        return Response(
            content=body,
            media_type="text/markdown; charset=utf-8",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    if normalized == "pdf":
        body = _render_pdf_export(vulnerabilities)
        filename = _export_filename(vulnerabilities, "pdf")
        _record_export(vulnerabilities, fmt="pdf", filename=filename, project_id=project_id, severity=severity, status=status)
        return Response(
            content=body,
            media_type="application/pdf",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    if normalized in ("docx", "word"):
        body = _render_docx_export(vulnerabilities)
        filename = _export_filename(vulnerabilities, "docx")
        _record_export(vulnerabilities, fmt="docx", filename=filename, project_id=project_id, severity=severity, status=status)
        return Response(
            content=body,
            media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            headers={"Content-Disposition": f'attachment; filename="{filename}"'},
        )

    body = _render_csv_export(vulnerabilities)
    filename = _export_filename(vulnerabilities, "csv")
    _record_export(vulnerabilities, fmt="csv", filename=filename, project_id=project_id, severity=severity, status=status)
    return Response(
        content=body,
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.post("/refresh")
def refresh_vulnerabilities() -> VulnerabilitySummary:
    """Queue Finding report enrichment and return the current summary.

    Refresh never derives a report item from Fact prose.  Execute-created
    Findings remain the source of truth; the report agent may only enrich those
    existing records and refresh their product projection.
    """
    request_report_sync()
    summary = vulnerabilities_summary()
    total = summary.critical + summary.high + summary.medium + summary.low
    record_audit("vulnerability.refresh", "취약점 보고서 요약 새로고침", target_type="vulnerability")
    record_notification(
        "취약점 보고서를 새로고침했습니다",
        level="info",
        body=f"현재 취약점 {total}개, 치명적 {summary.critical} / 높음 {summary.high}",
        link="#/vulnerabilities",
    )
    return summary
