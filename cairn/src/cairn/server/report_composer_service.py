"""Read-only vulnerability report composition service.

This service turns an already-confirmed merged vulnerability into a clearer,
delivery-oriented report draft. It uses a deterministic template by default and
can optionally ask a dedicated language model to polish the narrative while
remaining grounded in the same source evidence.

Important constraints:

* No new persistence is introduced.
* The core dispatcher / project execution flow is untouched.
* The model is never asked to invent facts or generate executable exploit
  scripts, payloads, or weaponized step-by-step instructions.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
from typing import Any
from urllib.parse import parse_qsl, urlsplit

import requests
import yaml

from cairn.server.db import get_conn
from cairn.server.report_composer_models import (
    VulnerabilityNarrativeReport,
    VulnerabilityProofPoint,
)
from cairn.server.vulnerabilities_models import Vulnerability

LOG = logging.getLogger(__name__)

_REPORT_TIMEOUT_SECONDS = 300
_TRAILING_PUNCTUATION = "`'\"*()[]{}<>，。；;：:,."
_CONFIG_PATH_ENV = "CAIRN_REPORT_COMPOSER_CONFIG_PATH"

# Local filesystem locations are workspace artifacts (exploit scripts, tool
# caches), never attack-surface endpoints.  Mirrors the prefix list used by the
# endpoint extractor in the vulnerabilities router.
_FILESYSTEM_PREFIXES = (
    "/bin/", "/dev/", "/etc/", "/home/", "/opt/",
    "/proc/", "/root/", "/tmp/", "/usr/", "/var/",
)

# Loopback addresses appear constantly in worker-side verification text; a
# client-facing report should prefer the externally reachable target.
_LOCAL_HOSTNAMES = {"localhost", "127.0.0.1", "0.0.0.0", "::1"}


def _json_object(raw: str | None) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (TypeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


@dataclass(frozen=True)
class _ComposerProfile:
    model: str
    base_url: str
    api_key: str
    provider_api: str = "openai-completions"


@dataclass(frozen=True)
class _ReportContext:
    origin: str
    goal: str
    related_facts: list[tuple[str, str]]
    source_intent_description: str | None


def compose_vulnerability_report(
    vulnerability: Vulnerability,
    *,
    use_model: bool = False,
) -> VulnerabilityNarrativeReport:
    """Compose a delivery-grade report draft for one merged vulnerability."""
    context = _load_report_context(vulnerability)
    fallback = _build_template_report(vulnerability, context)
    if not use_model:
        return fallback

    profile = _resolve_report_composer_profile()
    if profile is None:
        return fallback

    enhanced = _compose_with_model(vulnerability, context, fallback, profile)
    return enhanced or fallback


def render_narrative_markdown(report: VulnerabilityNarrativeReport) -> list[str]:
    """Render one composed vulnerability report as Markdown lines."""
    lines = [
        "#### 취약점 개요",
        "",
        report.executive_summary,
        "",
    ]

    if report.attack_surface:
        lines.extend(["#### 공격 표면", ""])
        for item in report.attack_surface:
            lines.append(f"- {item}")
        lines.append("")

    lines.extend(["#### 취약점 입증", "", report.vulnerability_proof, ""])

    if report.proof_points:
        lines.extend(["##### 입증 요점", ""])
        for point in report.proof_points:
            lines.append(f"- **{point.label}**：{point.content}")
        lines.append("")

    lines.extend(
        [
            "#### 영향 결론",
            "",
            report.impact,
            "",
            "#### 원인 분석",
            "",
            report.root_cause,
            "",
        ]
    )

    if report.evidence_highlights:
        lines.extend(["#### 핵심 증거", ""])
        for item in report.evidence_highlights:
            lines.append(f"- {item}")
        lines.append("")

    if report.remediation:
        lines.extend(["#### 수정 권고", ""])
        for item in report.remediation:
            lines.append(f"- {item}")
        lines.append("")

    if report.operator_notes:
        lines.extend(["#### 참고 사항", ""])
        for item in report.operator_notes:
            lines.append(f"- {item}")
        lines.append("")

    return lines


def render_narrative_plain_lines(report: VulnerabilityNarrativeReport) -> list[str]:
    """Render one composed vulnerability report as wrapped plain-text lines."""
    lines = [
        "취약점 개요:",
        report.executive_summary,
        "",
    ]
    if report.attack_surface:
        lines.append("공격 표면:")
        for item in report.attack_surface:
            lines.append(f"- {item}")
        lines.append("")

    lines.extend(["취약점 입증:", report.vulnerability_proof, ""])
    if report.proof_points:
        lines.append("입증 요점:")
        for point in report.proof_points:
            lines.append(f"- {point.label}：{point.content}")
        lines.append("")

    lines.extend(["영향 결론:", report.impact, "", "원인 분석:", report.root_cause, ""])
    if report.evidence_highlights:
        lines.append("핵심 증거:")
        for item in report.evidence_highlights:
            lines.append(f"- {item}")
        lines.append("")
    if report.remediation:
        lines.append("수정 권고:")
        for item in report.remediation:
            lines.append(f"- {item}")
        lines.append("")
    if report.operator_notes:
        lines.append("참고 사항:")
        for item in report.operator_notes:
            lines.append(f"- {item}")
    return lines


def _load_finding_enrichment(vulnerability: Vulnerability) -> dict[str, Any]:
    """Stored report-agent enrichment for the finding behind this projection.

    The background agent already produced a grounded location/impact/
    remediation from the confirmed evidence.  The deterministic template
    prefers that material over re-extracting from raw text; regex extraction
    stays as the fallback for findings the agent has not enriched yet.
    """
    if not vulnerability.finding_id:
        return {}
    with get_conn() as conn:
        row = conn.execute(
            "SELECT data_json FROM findings WHERE project_id = ? AND id = ?",
            (vulnerability.project_id, vulnerability.finding_id),
        ).fetchone()
    if row is None:
        return {}
    enrichment = _json_object(row["data_json"]).get("report_enrichment")
    return enrichment if isinstance(enrichment, dict) else {}


def _build_template_report(
    vulnerability: Vulnerability,
    context: _ReportContext,
) -> VulnerabilityNarrativeReport:
    enrichment = _load_finding_enrichment(vulnerability)
    location_hint = str(enrichment.get("location") or "").strip() or None
    enrichment_description = str(enrichment.get("description") or "").strip()
    full_text = "\n".join(
        value for value in (_full_text(vulnerability, context), enrichment_description) if value
    )
    vuln_type = _classify_vulnerability(full_text)
    front_entry, backend_entry = _entry_points(
        full_text, vulnerability.proof_packets or [], location_hint=location_hint
    )
    param_names = _parameter_names(full_text, vulnerability.proof_packets or [])
    observed = _observed_result(
        vulnerability,
        context,
        preferred=[enrichment.get("proof"), enrichment.get("impact")],
    )
    root_cause = _root_cause(vuln_type, full_text)
    impact = (
        str(enrichment.get("impact") or "").strip()
        or _impact_statement(vuln_type, vulnerability, observed)
    )
    proof_points = _proof_points(
        front_entry=front_entry,
        backend_entry=backend_entry,
        param_names=param_names,
        root_cause=root_cause,
        observed=observed,
        impact=impact,
    )
    enrichment_proof = str(enrichment.get("proof") or "").strip()
    if enrichment_proof:
        proof_points.insert(
            0, VulnerabilityProofPoint(label="입증 근거", content=_first_line(enrichment_proof, 220))
        )
    for point in _verification_evidence(vulnerability, context, observed):
        if not any(existing.label == point.label and existing.content == point.content for existing in proof_points):
            proof_points.append(point)
    attack_surface = _attack_surface(front_entry, backend_entry, param_names, context.origin)
    if location_hint:
        attack_surface.insert(0, f"위치: {_first_line(location_hint, 160)}")
    evidence_highlights = _evidence_highlights(vulnerability, context)
    remediation = _string_list(enrichment.get("remediation") or []) or _remediation(vuln_type)
    severity_label = _severity_label(vulnerability.severity)
    source_label = "무시됨" if vulnerability.status == "ignored" else "확인됨"
    executive_summary = _result_summary(
        vulnerability=vulnerability,
        context=context,
        vuln_type=vuln_type,
        front_entry=front_entry,
        backend_entry=backend_entry,
        observed=observed,
        severity_label=severity_label,
        source_label=source_label,
        verify_hint=location_hint,
    )
    vulnerability_proof = _attack_chain_steps(
        vulnerability=vulnerability,
        context=context,
        vuln_type=vuln_type,
        front_entry=front_entry,
        backend_entry=backend_entry,
        param_names=param_names,
        root_cause=root_cause,
    )
    notes = [
        "이 보고서는 현재 프로젝트에서 확인된 취약점, 관련 사실, 입증 데이터 패킷 및 과정 기록만을 바탕으로 작성되었습니다.",
    ]
    if any(packet.get("note") for packet in vulnerability.proof_packets or []):
        notes.append("일부 요청/응답 데이터 패킷은 사실을 바탕으로 재구성되었으며 원본 캡처가 아니므로 재시험 시 실제 트래픽으로 대체해야 합니다.")
    if context.goal:
        notes.append(f"프로젝트 목표: {_first_line(context.goal, 140)}")

    return VulnerabilityNarrativeReport(
        vulnerability_id=vulnerability.id,
        project_id=vulnerability.project_id,
        project_name=vulnerability.project_name,
        title=str(enrichment.get("title") or vulnerability.title).strip(),
        severity=vulnerability.severity,
        status=vulnerability.status,
        vulnerability_type=vuln_type,
        generated_at=_now_iso(),
        composer_source="template",
        composer_model=None,
        executive_summary=executive_summary,
        attack_surface=attack_surface,
        proof_points=proof_points,
        vulnerability_proof=vulnerability_proof,
        impact=impact,
        root_cause=root_cause,
        evidence_highlights=evidence_highlights,
        remediation=remediation,
        operator_notes=notes,
    )


def _compose_with_model(
    vulnerability: Vulnerability,
    context: _ReportContext,
    fallback: VulnerabilityNarrativeReport,
    profile: _ComposerProfile,
) -> VulnerabilityNarrativeReport | None:
    prompt_payload = _model_prompt_payload(vulnerability, context, fallback)
    system = (
        "당신은 인가된 보안 테스트 및 CTF 환경을 위한 침투 테스트 보고서 작성 도우미입니다. "
        "사용자가 그대로 재현할 수 있는 간결한 한국어 보고서를 작성하고 상투적인 표현이나 과정의 반복은 피하십시오. "
        "입력에 이미 포함된 증거만 엄격히 사용하고 인터페이스, 매개변수, URL, 응답 내용 또는 인과관계를 만들어 내지 마십시오. "
        "Markdown 코드 블록이나 추가 설명 없이 JSON 객체 하나만 반환하십시오."
    )
    user = (
        "아래의 확인된 취약점 자료를 바탕으로 재현 가능한 한국어 취약점 보고서를 작성하십시오. "
        "원본 증거, 요청, 응답, 메모, URL, 경로, 명령, ID 및 코드는 번역하거나 변경하지 마십시오. "
        "다음 필드만 반환하십시오: "
        "executive_summary(공격 지점, 권한, 검증 URL을 담은 한 줄 결과 요약), "
        "vulnerability_proof(1. 2. 3. 형식의 구체적인 재현 단계), "
        "proof_points(label과 content를 가진 검증 증거 배열, content는 '동작 → 반환 내용'), "
        "attack_surface(실제로 등장한 진입점, 적중 인터페이스, 핵심 매개변수 배열), "
        "impact(한 문장의 영향 결론), root_cause(한 문장의 원인), "
        "remediation(1~3개의 수정 권고), operator_notes(재시험 참고 사항 배열), "
        "exploit_script(명령 주입, RCE, 파일 업로드, SQL 주입, 역직렬화처럼 명확한 공격 동작이 있는 경우에만 작성). "
        "정보 노출, 무단 접근, 경로 순회, XSS, SSRF처럼 검증 단계만으로 재현되는 경우 exploit_script는 빈 문자열로 반환하십시오. "
        "스크립트를 생성할 때는 사용법 주석, 실제 payload/URL 공격 구성, 제출 및 출력 검증, 예상 출력 인쇄를 포함한 ```python 코드 블록을 사용하십시오. "
        "실제 자료가 없는 필드는 빈 배열 또는 빈 문자열로 반환하고 내용을 만들어 내지 마십시오. "
        "executive_summary에는 초안을 작성했다는 식의 문구 대신 결과를 직접 쓰고, vulnerability_proof에는 진입점, payload, 제출 위치 및 검증 URL을 구체적으로 쓰십시오."
        "\n\n컨텍스트:\n"
        + json.dumps(prompt_payload, ensure_ascii=False, separators=(",", ":"))
    )
    # Single attempt: glm-5.x reasoning is slow (~200s for full reports),
    # and a second attempt would double the wait. On failure, fall back to
    # the template (which is itself a usable reproducible report).
    for _attempt in range(1):
        content = _request_model_json(system=system, user=user, profile=profile)
        if content is None:
            continue
        payload = _extract_json_payload(content)
        if not isinstance(payload, dict):
            continue

        merged = fallback.model_dump(mode="json")
        merged["composer_source"] = "model"
        merged["composer_model"] = profile.model
        merged["generated_at"] = _now_iso()
        for field in (
            "executive_summary",
            "vulnerability_proof",
            "impact",
            "root_cause",
            "exploit_script",
        ):
            value = payload.get(field)
            if isinstance(value, str) and value.strip():
                merged[field] = value.strip()
        for field in ("attack_surface", "evidence_highlights", "remediation", "operator_notes"):
            value = payload.get(field)
            if isinstance(value, list):
                merged[field] = _string_list(value)
        proof_points = payload.get("proof_points")
        if isinstance(proof_points, list):
            normalized_points: list[dict[str, str]] = []
            for item in proof_points:
                if not isinstance(item, dict):
                    continue
                label = str(item.get("label") or "").strip()
                content_value = str(item.get("content") or "").strip()
                if not label or not content_value:
                    continue
                normalized_points.append({"label": label, "content": content_value})
            if normalized_points:
                merged["proof_points"] = normalized_points
        try:
            return VulnerabilityNarrativeReport.model_validate(merged)
        except Exception:
            continue
    LOG.warning(
        "보고서 모델 보강 실패, 템플릿으로 대체: 취약점=%s 프로젝트=%s", vulnerability.id, vulnerability.project_id
    )
    return None


def _request_model_json(
    *,
    system: str,
    user: str,
    profile: _ComposerProfile,
    raise_errors: bool = False,
) -> str | None:
    if profile.provider_api != "openai-completions":
        if raise_errors:
            raise RuntimeError(f"보고서 Agent가 현재 인터페이스 유형을 지원하지 않습니다: {profile.provider_api}")
        return None
    endpoint = profile.base_url.rstrip("/")
    if not endpoint.endswith("/chat/completions"):
        endpoint = endpoint + "/chat/completions"
    payload = {
        "model": profile.model,
        "temperature": 0.15,
        # glm-5.x spends most of its budget on reasoning_content (chain of
        # thought) before emitting the final JSON in content. With a small
        # max_tokens the reasoning eats everything and content comes back
        # empty, which previously made use_model=True silently fall back to
        # the template. 6000 leaves enough room for reasoning + a full JSON
        # report. Slow but necessary for this model family.
        "max_tokens": 6000,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    try:
        response = requests.post(
            endpoint,
            headers={
                "Authorization": f"Bearer {profile.api_key}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=_REPORT_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
    except requests.HTTPError as exc:
        if raise_errors:
            status = exc.response.status_code if exc.response is not None else "알 수 없음"
            raise RuntimeError(f"보고서 Agent 인터페이스가 HTTP {status}를 반환했습니다") from exc
        return None
    except requests.RequestException as exc:
        if raise_errors:
            raise RuntimeError(f"보고서 Agent 인터페이스 연결 실패: {exc.__class__.__name__}") from exc
        return None
    except Exception as exc:
        if raise_errors:
            raise RuntimeError(f"보고서 Agent 호출 실패: {exc.__class__.__name__}") from exc
        return None

    try:
        body = response.json()
    except ValueError as exc:
        if raise_errors:
            raise RuntimeError("보고서 Agent 인터페이스가 유효한 JSON을 반환하지 않았습니다") from exc
        return None

    # Parse the OpenAI-style chat completion response. This previously lived
    # as dead code after _model_prompt_payload's return statement (a paste
    # error), which made _request_model_json always return None and silently
    # broke the use_model=True LLM report path.
    try:
        choices = body.get("choices") or []
        message = choices[0].get("message") or {}
        content = message.get("content")
    except Exception as exc:
        if raise_errors:
            raise RuntimeError("보고서 Agent 응답에 유효한 choices/message 구조가 없습니다") from exc
        return None

    if isinstance(content, str):
        result = content.strip() or None
        if result is None and raise_errors:
            raise RuntimeError("보고서 Agent가 빈 내용을 반환했습니다")
        return result
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, dict) and isinstance(item.get("text"), str):
                parts.append(item["text"])
        text = "\n".join(parts).strip()
        if not text and raise_errors:
            raise RuntimeError("보고서 Agent가 빈 내용을 반환했습니다")
        return text or None
    if raise_errors:
        raise RuntimeError("보고서 Agent가 지원하지 않는 콘텐츠 형식을 반환했습니다")
    return None


def _model_prompt_payload(
    vulnerability: Vulnerability,
    context: _ReportContext,
    fallback: VulnerabilityNarrativeReport,
) -> dict[str, Any]:
    return {
        "report_target": {
            "id": vulnerability.id,
            "project_id": vulnerability.project_id,
            "project_name": vulnerability.project_name,
            "title": vulnerability.title,
            "severity": vulnerability.severity,
            "status": vulnerability.status,
            "fact_id": vulnerability.fact_id,
            "vulnerability_type": fallback.vulnerability_type,
        },
        "grounding": {
            "description": _trim(vulnerability.description, 400),
            "source_intent_id": vulnerability.source_intent_id,
            "source_intent_description": _trim(
                vulnerability.source_intent_description or "",
                140,
            ),
            "source_worker": vulnerability.source_worker,
            "evidence_highlights": _evidence_highlights(vulnerability, context)[:3],
            "process_highlights": [
                {
                    "label": str(step.get("label") or step.get("type") or step.get("id") or "과정"),
                    "worker": str(step.get("worker") or "").strip() or None,
                    "description": _trim(str(step.get("description") or ""), 120),
                }
                for step in (vulnerability.process or [])[:3]
                if str(step.get("description") or "").strip()
            ],
            "proof_packets": [
                {
                    "title": _trim(str(packet.get("title") or f"입증 {index + 1}"), 80),
                    "request_target": _trim(_request_target(packet), 140),
                    "response": _trim(_first_line(str(packet.get("response") or ""), 160), 160),
                    "note": _trim(str(packet.get("note") or ""), 100),
                }
                for index, packet in enumerate((vulnerability.proof_packets or [])[:2])
            ],
        },
        "project_context": {
            "origin": _trim(context.origin, 120),
            "goal": _trim(context.goal, 120),
            "related_facts": [
                {"id": fact_id, "description": _trim(description, 140)}
                for fact_id, description in context.related_facts[:3]
            ],
            "source_intent_description": _trim(context.source_intent_description or "", 140),
        },
    }


def _resolve_report_composer_profile() -> _ComposerProfile | None:
    explicit_model = os.environ.get("CAIRN_REPORT_COMPOSER_MODEL", "").strip()
    explicit_base = os.environ.get("CAIRN_REPORT_COMPOSER_BASE_URL", "").strip()
    explicit_key = os.environ.get("CAIRN_REPORT_COMPOSER_API_KEY", "").strip()
    explicit_provider = os.environ.get("CAIRN_REPORT_COMPOSER_PROVIDER_API", "").strip() or "openai-completions"
    if explicit_model and explicit_base and explicit_key:
        return _ComposerProfile(
            model=explicit_model,
            base_url=explicit_base,
            api_key=explicit_key,
            provider_api=explicit_provider,
        )

    for path in _candidate_config_paths():
        if not path.exists():
            continue
        try:
            payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except Exception:
            continue
        workers = payload.get("workers")
        if not isinstance(workers, list):
            continue
        candidates: list[tuple[int, _ComposerProfile]] = []
        for item in workers:
            if not isinstance(item, dict):
                continue
            if item.get("type") != "pi" or item.get("enabled") is False:
                continue
            env = item.get("env") or {}
            if not isinstance(env, dict):
                continue
            model = str(env.get("PI_MODEL") or "").strip()
            base_url = str(env.get("PI_BASE_URL") or "").strip()
            # dispatch.yaml stores the key as ${PI_API_KEY_GLM}; expand it
            # against the server process env (populated via docker env_file:
            # .env). Without this the LLM call goes out with a literal
            # "${PI_API_KEY_GLM}" key and 401s back to template.
            api_key = os.path.expandvars(str(env.get("PI_API_KEY") or "")).strip()
            provider_api = str(env.get("PI_PROVIDER_API") or "openai-completions").strip()
            if not model or not base_url or not api_key:
                continue
            score = 0
            lowered = model.lower()
            if lowered == "gpt-5.4":
                score += 100
            if "5.4" in lowered:
                score += 40
            if "chat5.5" in str(item.get("name") or "").lower():
                score += 15
            score -= int(item.get("priority") or 0)
            candidates.append(
                (
                    score,
                    _ComposerProfile(
                        model=model,
                        base_url=base_url,
                        api_key=api_key,
                        provider_api=provider_api or "openai-completions",
                    ),
                )
            )
        if candidates:
            candidates.sort(key=lambda pair: pair[0], reverse=True)
            return candidates[0][1]
    return None


def _candidate_config_paths() -> list[Path]:
    paths: list[Path] = []
    raw = os.environ.get(_CONFIG_PATH_ENV, "").strip()
    if raw:
        paths.append(Path(raw))
    paths.append(Path("/cairn/dispatch.yaml"))
    current = Path(__file__).resolve()
    for parent in current.parents:
        candidate = parent / "dispatch.yaml"
        if candidate not in paths:
            paths.append(candidate)
    return paths


def _load_report_context(vulnerability: Vulnerability) -> _ReportContext:
    with get_conn() as conn:
        fact_rows = conn.execute(
            "SELECT id, description FROM facts WHERE project_id = ? ORDER BY rowid",
            (vulnerability.project_id,),
        ).fetchall()
        step_description = vulnerability.source_intent_description
        if not step_description and vulnerability.source_intent_id:
            step_row = conn.execute(
                "SELECT description FROM steps WHERE project_id = ? AND id = ?",
                (vulnerability.project_id, vulnerability.source_intent_id),
            ).fetchone()
            if step_row:
                step_description = str(step_row["description"] or "").strip()

    fact_by_id = {str(row["id"]): str(row["description"] or "").strip() for row in fact_rows}
    related_ids = _unique(
        [
            vulnerability.fact_id,
            *(vulnerability.related_fact_ids or []),
            *(vulnerability.source_fact_ids or []),
        ]
    )
    related_facts = [(fact_id, fact_by_id[fact_id]) for fact_id in related_ids if fact_id in fact_by_id]
    return _ReportContext(
        origin=fact_by_id.get("origin", ""),
        goal=fact_by_id.get("goal", ""),
        related_facts=related_facts,
        source_intent_description=step_description,
    )


def _full_text(vulnerability: Vulnerability, context: _ReportContext) -> str:
    parts = [
        vulnerability.title,
        vulnerability.description,
        context.origin,
        context.goal,
        context.source_intent_description or "",
        *(description for _fact_id, description in context.related_facts),
        *(vulnerability.evidence or []),
        *[
            " ".join(str(step.get(key) or "") for key in ("label", "type", "id", "description", "worker"))
            for step in (vulnerability.process or [])
        ],
        *[
            " ".join(
                str(packet.get(key) or "")
                for key in ("title", "request", "response", "note")
            )
            for packet in (vulnerability.proof_packets or [])
        ],
    ]
    return "\n".join(part for part in parts if part).strip()


def _classify_vulnerability(text: str) -> str:
    rules = (
        ("명령 주입", (r"命令注入", r"command injection", r"shell=true", r"subprocess", r"randomstring")),
        ("SQL 주입", (r"sql 注入", r"sql injection", r"\bsqli\b")),
        ("역직렬화", (r"反序列化", r"deseriali[sz]ation", r"\bphar\b", r"\bserialize\b")),
        ("파일 업로드", (r"文件上传", r"upload", r"\.phar\b", r"multipart/form-data")),
        ("경로 순회/임의 파일 읽기", (r"路径穿越", r"path traversal", r"directory traversal", r"任意文件读取", r"\.\./")),
        ("무단 접근/권한 초과", (r"未授权", r"越权", r"idor", r"authentication bypass", r"鉴权缺失")),
        ("SSRF", (r"\bssrf\b", r"server-side request forgery")),
        ("XXE", (r"\bxxe\b", r"xml external entity")),
        ("크로스 사이트 스크립팅", (r"\bxss\b", r"跨站脚本", r"script 注入")),
        ("정보 노출", (r"信息泄露", r"information disclosure", r"泄露", r"直接返回")),
        ("원격 코드 실행", (r"\brce\b", r"远程代码执行", r"远程命令执行")),
    )
    lowered = text.lower()
    for label, patterns in rules:
        if any(re.search(pattern, lowered, re.IGNORECASE) for pattern in patterns):
            return label
    return "일반 보안 결함"


def _entry_points(
    text: str,
    proof_packets: list[dict[str, str]],
    location_hint: str | None = None,
) -> tuple[str | None, str | None]:
    paths = _extract_paths(text)
    # Enrichment location (when present) is grounded evidence; its endpoints
    # come ahead of anything re-extracted from raw text.
    hint_paths = _extract_paths(location_hint) if location_hint else []
    packet_targets = [_request_target(packet) for packet in proof_packets]
    combined = _unique([*packet_targets, *hint_paths, *paths])
    if not combined:
        return None, None

    front_entry = next(
        (
            item
            for item in combined
            if item.endswith("/")
            and not any(token in item.lower() for token in ("cgi-bin", "/api/", ".php", ".jsp", ".py"))
        ),
        None,
    )
    backend_entry = next(
        (
            item
            for item in combined
            if any(token in item.lower() for token in ("cgi-bin", "/api/", ".php", ".jsp", ".py", ".action"))
        ),
        None,
    )
    if front_entry is None and combined:
        front_entry = combined[0]
    if backend_entry is None:
        backend_entry = combined[0] if combined else None
    return front_entry, backend_entry


def _attack_surface(
    front_entry: str | None,
    backend_entry: str | None,
    param_names: list[str],
    origin: str,
) -> list[str]:
    items: list[str] = []
    if front_entry:
        items.append(f"프런트엔드 진입점: {front_entry}")
    if backend_entry:
        items.append(f"적중 인터페이스: {backend_entry}")
    if param_names:
        items.append(f"핵심 매개변수: {', '.join(param_names[:6])}")
    if origin:
        items.append(f"대상 시작점: {_first_line(origin, 160)}")
    return _unique(items)


def _result_summary(
    *,
    vulnerability: Vulnerability,
    context: _ReportContext,
    vuln_type: str,
    front_entry: str | None,
    backend_entry: str | None,
    observed: str,
    severity_label: str,
    source_label: str,
    verify_hint: str | None = None,
) -> str:
    """结果段: RCE 点 + 权限 + 验证 URL. 复现入口, 不写套话."""
    # 1. 攻击点: 优先用 backend_entry (命中接口), 否则 front_entry
    attack_point = backend_entry or front_entry or vulnerability.title
    # 2. 权限: 从 observed / fact 文本里抓 uid=/www-data/root
    text = f"{vulnerability.description}\n{observed}\n" + "\n".join(
        d for _id, d in context.related_facts
    ) + "\n" + "\n".join(vulnerability.evidence or [])
    perm = "명확하지 않음"
    m = re.search(r"uid=\d+\((?:root|www-data|daemon|nobody)\)", text)
    if m:
        perm = m.group(0)
    elif re.search(r"\bwhoami\b", text, re.IGNORECASE) and re.search(r"\b(?:root|www-data)\b", text, re.IGNORECASE):
        perm = "www-data / root"
    # 3. 验证 URL: 优先增强 location 中的入口，其次从 fact 里找带成功信号的 URL
    verify_url = ""
    verify_candidates: list[str] = []
    if verify_hint:
        for url_m in re.finditer(r"https?://[^\s,；,)）<>{}]+", verify_hint):
            verify_candidates.append(url_m.group(0).rstrip(".;"))
    for url_m in re.finditer(r"https?://[^\s,；,)）<>{}]+", text):
        url = url_m.group(0).rstrip(".;")
        # 找这个 URL 附近有没有"200 / 返回 / uid= / www-data"
        after = text[url_m.end():url_m.end() + 120]
        if re.search(r"200|返回|uid=|www-data|ifconfig|成功", after, re.IGNORECASE):
            verify_candidates.append(url)
    if verify_candidates:
        # Loopback URLs come from worker-side local verification; prefer the
        # externally reachable target when one is available.
        verify_url = next(
            (u for u in verify_candidates if urlsplit(u).hostname not in _LOCAL_HOSTNAMES),
            verify_candidates[0],
        )
    bits = [
        f"공격 지점: {attack_point}",
        f"심각도: {severity_label} ({vuln_type})",
        f"권한: {perm}",
    ]
    if verify_url:
        bits.append(f"검증 URL: {verify_url}")
    bits.append(f"상태: {source_label}")
    return " | ".join(bits)


def _attack_chain_steps(
    *,
    vulnerability: Vulnerability,
    context: _ReportContext,
    vuln_type: str,
    front_entry: str | None,
    backend_entry: str | None,
    param_names: list[str],
    root_cause: str,
) -> str:
    """漏洞链段: 从 fact 文本提取动作序列, 输出 1234 步骤.
    优先抓 payload (含 ; > | $ 等元字符的文件名/参数值) 和上传/访问动作."""
    text = _full_text(vulnerability, context)
    steps: list[str] = []
    # 步骤1: 入口
    entry = backend_entry or front_entry
    if entry:
        steps.append(f"진입점 {entry}에 접근")
    if param_names:
        steps.append(f"핵심 매개변수 확인: {', '.join(param_names[:6])}")
    # 步骤2: 从 fact 里抓 payload (文件名/参数值含 shell 元字符)
    payloads = re.findall(
        r"[`'\"]?([A-Za-z0-9_./-]*[;|>`$][^'\"\s,；,)）]{0,80})[`'\"]?",
        text,
    )
    # 过滤掉太短或明显是路径的
    payloads = [
        p
        for p in payloads
        if len(p) > 6
        and any(marker in p for marker in (";", ">", "$(", "|"))
        # "8088->容器8090" style port-mapping notes are not payloads.
        and not re.match(r"^\d[\d.]*->", p)
    ][:3]
    seen_p = set()
    for p in payloads:
        p_clean = p.strip("'\"`")
        if p_clean and p_clean not in seen_p:
            seen_p.add(p_clean)
            steps.append(f"payload 구성: {p_clean}")
    # 步骤3: 上传/提交动作
    if re.search(r"POST|上传|提交|multipart", text, re.IGNORECASE):
        steps.append(f"{entry or '대상 인터페이스'}에 POST 제출")
    # 步骤4: 验证
    verify_urls = []
    for url_m in re.finditer(r"https?://[^\s,；,)）]+(?:\.txt|\.php|/output/[^\s,；,)）]+)", text):
        url = url_m.group(0).rstrip(".;")
        after = text[url_m.end():url_m.end() + 100]
        if re.search(r"200|返回|uid=|www-data|ifconfig|成功|PWNED", after, re.IGNORECASE):
            if url not in verify_urls:
                verify_urls.append(url)
    for url in verify_urls[:2]:
        steps.append(f"GET {url}로 출력 검증")
    if not steps:
        # fallback: 至少给出 root_cause
        steps.append(root_cause)
    # 编号
    return "\n".join(f"{i+1}. {s}" for i, s in enumerate(steps))


def _verification_evidence(
    vulnerability: Vulnerability,
    context: _ReportContext,
    observed: str,
) -> list[VulnerabilityProofPoint]:
    """验证证据段: 每条 = 一个验证动作 + 实际返回内容.
    从 proof_packets 的 response + fact 里的成功信号提取."""
    points: list[VulnerabilityProofPoint] = []
    # 1. 从 proof_packets 的 response 里找成功证据
    for packet in (vulnerability.proof_packets or [])[:3]:
        response = str(packet.get("response") or "").strip()
        if not response:
            continue
        # 找带成功信号的 response
        if re.search(r"uid=|www-data|root|PWNED|ifconfig|200|成功|返回", response, re.IGNORECASE):
            title = packet.get("title") or "검증"
            # 响应内容取首行 + 关键片段
            head = response.split("\n")[0][:160]
            points.append(VulnerabilityProofPoint(label=title, content=head))
    # 2. 从 fact 里找"URL 返回 xxx"的成功验证
    text = _full_text(vulnerability, context)
    for m in re.finditer(
        r"(https?://[^\s,；,)）]+).{0,80}?(返回\s*200|uid=\d+\([^)]+\)|www-data|ifconfig|PWNED|成功)",
        text,
        re.IGNORECASE,
    ):
        url = m.group(1).rstrip(".;")
        signal = m.group(2)
        if not any(url in p.content for p in points):
            points.append(VulnerabilityProofPoint(label="HTTP 검증", content=f"{url} → {signal}"))
        if len(points) >= 4:
            break
    # 3. 兜底: 用 observed
    if not points and observed:
        points.append(VulnerabilityProofPoint(label="관찰 결과", content=observed))
    return points


def _proof_points(
    *,
    front_entry: str | None,
    backend_entry: str | None,
    param_names: list[str],
    root_cause: str,
    observed: str,
    impact: str,
) -> list[VulnerabilityProofPoint]:
    points: list[VulnerabilityProofPoint] = []
    if front_entry:
        points.append(VulnerabilityProofPoint(label="프런트엔드 진입점", content=front_entry))
    if backend_entry:
        points.append(VulnerabilityProofPoint(label="적중 인터페이스", content=backend_entry))
    if param_names:
        points.append(VulnerabilityProofPoint(label="핵심 매개변수", content=", ".join(param_names[:6])))
    points.append(VulnerabilityProofPoint(label="위험 로직", content=root_cause))
    points.append(VulnerabilityProofPoint(label="관찰 결과", content=observed))
    points.append(VulnerabilityProofPoint(label="영향 결론", content=impact))
    return points


def _proof_paragraph(
    *,
    vuln_type: str,
    front_entry: str | None,
    backend_entry: str | None,
    param_names: list[str],
    root_cause: str,
    observed: str,
    impact: str,
) -> str:
    route_bits = []
    if front_entry:
        route_bits.append(f"프런트엔드 진입점은 {front_entry}입니다")
    if backend_entry and backend_entry != front_entry:
        route_bits.append(f"최종 처리 지점은 {backend_entry}입니다")
    param_text = f"핵심 입력은 {', '.join(param_names[:6])}입니다" if param_names else "현재 자료에 매개변수 이름이 완전히 기록되지 않았습니다"
    return (
        f"이 {vuln_type} 보고서의 주요 입증 경로는 기존 사실만을 바탕으로 작성되었습니다: "
        f"{', '.join(route_bits) if route_bits else '접근 가능한 진입점이 확인되었습니다'}, {param_text}. "
        f"기록된 증거에 따르면 {root_cause}. 관찰 결과는 '{observed}'이며 "
        f"이를 통해 '{impact}'라는 위험 결론을 뒷받침할 수 있습니다."
    )


def _root_cause(vuln_type: str, text: str) -> str:
    if vuln_type == "명령 주입":
        if re.search(r"shell\s*=\s*true|subprocess", text, re.IGNORECASE):
            return "서버가 외부 제어 값을 shell 명령 실행 체인에 결합하며 명령 경계를 격리하지 않았습니다"
        return "서버의 명령 실행 경로가 외부 입력을 직접 사용하며 엄격한 인자 분리와 허용 목록 검증이 없습니다"
    if vuln_type == "SQL 주입":
        return "서버의 데이터베이스 조회 경로가 외부 입력에 매개변수화 또는 동등한 안전 바인딩을 적용하지 않았습니다"
    if vuln_type == "역직렬화":
        return "서버가 신뢰할 수 없는 직렬화 데이터를 처리하면서 객체 유형과 출처를 제한하지 않았습니다"
    if vuln_type == "파일 업로드":
        return "업로드 경로의 파일 유형, 해석 범위 또는 저장 위치 제한이 부족해 안전하지 않은 파일이 후속 처리로 전달됩니다"
    if vuln_type == "경로 순회/임의 파일 읽기":
        return "경로 정규화 또는 디렉터리 경계 검증이 부족해 외부 입력이 허용된 접근 범위를 벗어날 수 있습니다"
    if vuln_type == "무단 접근/권한 초과":
        return "인터페이스에 유효한 인증 또는 객체 단위 권한 검사가 없어 권한 없는 주체가 대상 자원에 접근할 수 있습니다"
    if vuln_type == "SSRF":
        return "서버의 외부 요청에서 접근 가능한 대상, 프로토콜 또는 주소 대역을 제한하지 않았습니다"
    if vuln_type == "XXE":
        return "XML 파서가 외부 엔터티 해석을 허용하며 입력 출처를 안전하게 제한하지 않았습니다"
    if vuln_type == "크로스 사이트 스크립팅":
        return "출력 경로에서 제어 가능한 값에 컨텍스트별 인코딩과 필터링을 적용하지 않았습니다"
    if vuln_type == "정보 노출":
        return "민감 자원 또는 내부 상태가 접근 가능한 인터페이스에 직접 노출되어 최소 공개 통제가 없습니다"
    if vuln_type == "원격 코드 실행":
        return "서버의 핵심 실행 경로가 제어 가능한 입력을 충분히 제한하지 않아 코드 또는 명령 실행으로 이어졌습니다"
    return "핵심 처리 경로가 외부 입력을 충분히 제한하지 않아 보안 경계가 무너졌습니다"


def _impact_statement(
    vuln_type: str,
    vulnerability: Vulnerability,
    observed: str,
) -> str:
    evidence_blob = "\n".join(vulnerability.evidence or [])
    text = f"{vulnerability.title}\n{vulnerability.description}\n{observed}\n{evidence_blob}"
    if re.search(r"\buid=0\b|whoami.*root|root\s*权限", text, re.IGNORECASE):
        return "공격자가 시스템 수준의 명령 실행 능력을 확보하고 추가로 높은 권한을 얻을 수 있습니다"
    if re.search(r"www-data|whoami.*www-data|interactive shell", text, re.IGNORECASE):
        return "공격자가 Web 프로세스 컨텍스트에서 명령을 실행하고 시스템 권한으로 확장할 수 있습니다"
    if vuln_type in {"경로 순회/임의 파일 읽기", "무단 접근/권한 초과", "정보 노출"}:
        return "공격자가 권한 없이 다른 사용자의 결과, 내부 파일 또는 민감한 업무 데이터를 읽을 수 있습니다"
    if vuln_type == "SQL 주입":
        return "공격자가 정상 데이터 접근 경계를 넘어 백엔드 데이터베이스를 읽거나 변조하고 추가 영향을 줄 수 있습니다"
    if vuln_type == "파일 업로드":
        return "공격자가 안전하지 않은 파일을 서버 처리 경로에 전달하여 코드 실행 또는 파일 저장 위험을 일으킬 수 있습니다"
    if vuln_type in {"명령 주입", "원격 코드 실행", "역직렬화"}:
        return "공격자가 외부 입력을 서버 실행 경로까지 전달하여 호스트 또는 애플리케이션을 고위험 상태로 제어할 수 있습니다"
    return f"이 문제로 대상 시스템에 검증 가능한 보안 노출이 발생했으며 현재 관찰 결과는 다음과 같습니다: {observed}"


def _observed_result(
    vulnerability: Vulnerability,
    context: _ReportContext,
    preferred: list[Any] | None = None,
) -> str:
    candidates = [str(value).strip() for value in (preferred or []) if str(value or "").strip()]
    candidates.extend(vulnerability.evidence or [])
    candidates.append(vulnerability.description)
    candidates.extend(description for _fact_id, description in context.related_facts)
    for packet in vulnerability.proof_packets or []:
        response = str(packet.get("response") or "").strip()
        if response:
            candidates.append(response)
    positive = [
        item
        for item in candidates
        if re.search(
            r"返回\s*200|\b200\b|whoami|uid=|www-data|root|直接返回|成功|回显|正文为|读取|泄露|application/",
            item,
            re.IGNORECASE,
        )
    ]
    source = positive[0] if positive else (candidates[0] if candidates else "현재 자료에 안정적인 출력 내용이 기록되지 않았습니다")
    return _first_line(source, 220)


def _parameter_names(text: str, proof_packets: list[dict[str, str]]) -> list[str]:
    params: list[str] = []
    seen: set[str] = set()
    for packet in proof_packets:
        request = str(packet.get("request") or "")
        target = _request_target(packet)
        if target and "?" in target:
            for key, _value in parse_qsl(target.split("?", 1)[1], keep_blank_values=True):
                key = key.strip()
                if key and key not in seen:
                    seen.add(key)
                    params.append(key)
        if "\n\n" in request:
            body = request.split("\n\n", 1)[1]
            for key, _value in parse_qsl(body, keep_blank_values=True):
                key = key.strip()
                if key and key not in seen:
                    seen.add(key)
                    params.append(key)
    for match in re.finditer(r"(?<![\w.-])([A-Za-z_][\w.\[\]-]{0,80})=([^\s&]+)", text):
        key = match.group(1).strip()
        # Exclude id-command output fields (uid/gid/euid/groups/context/sid)
        # and common non-parameter keys, so RCE proof text isn't misread as
        # HTTP parameters.
        if key.lower() in {"http", "https", "host", "uid", "gid", "euid", "groups", "context", "sid"} or key in seen:
            continue
        seen.add(key)
        params.append(key)
    for match in re.finditer(r"(?:上传字段|字段|参数)[:：]\s*([A-Za-z_][\w.\[\]-]{0,80})", text):
        key = match.group(1).strip()
        if key and key not in seen:
            seen.add(key)
            params.append(key)
    return params[:8]


def _attack_surface_lines(vulnerability: Vulnerability) -> list[str]:
    return [packet.get("title") or "" for packet in (vulnerability.proof_packets or [])]


def _extract_paths(text: str) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()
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
            cleaned = raw.strip(_TRAILING_PUNCTUATION)
            if not cleaned.startswith("/") or cleaned.startswith("//") or cleaned in seen:
                continue
            if cleaned.startswith(_FILESYSTEM_PREFIXES):
                # Local workspace paths (scripts, tool caches) are not
                # attack-surface endpoints.
                continue
            seen.add(cleaned)
            values.append(cleaned)
    return values[:8]


def _request_target(packet: dict[str, str]) -> str:
    request = str(packet.get("request") or "").strip()
    if not request:
        return ""
    first_line = request.splitlines()[0].strip()
    parts = first_line.split()
    if len(parts) >= 2 and parts[1].startswith("/"):
        return parts[1].strip()
    return ""


def _evidence_highlights(
    vulnerability: Vulnerability,
    context: _ReportContext,
) -> list[str]:
    candidates = _unique(
        [
            *_attack_surface_lines(vulnerability),
            *(vulnerability.evidence or []),
            *[description for _fact_id, description in context.related_facts],
            vulnerability.description,
        ]
    )
    scored = sorted(candidates, key=_evidence_score, reverse=True)
    return [_first_line(item, 220) for item in scored[:6] if item]


def _remediation(vuln_type: str) -> list[str]:
    mapping = {
        "명령 주입": [
            "외부 입력을 shell 명령에 직접 결합하지 말고 매개변수화된 실행 API를 사용하며 shell=True 방식은 비활성화하십시오.",
            "명령, 스크립트, 작업명 및 경로 입력에 엄격한 허용 목록과 서버 측 경계 검증을 적용하십시오.",
            "고위험 실행 경로에 감사 로그와 최소 권한 격리를 적용하십시오.",
        ],
        "SQL 주입": [
            "동적 SQL을 매개변수화된 쿼리 또는 준비된 문으로 변경하십시오.",
            "조회 조건과 정렬 필드에 허용 목록을 적용하십시오.",
            "데이터베이스 최소 권한과 예외 감사를 적용하십시오.",
        ],
        "역직렬화": [
            "신뢰할 수 없는 입력을 역직렬화하지 말고 안전한 데이터 교환 형식을 사용하십시오.",
            "복합 객체 처리가 필요하면 허용 유형과 데이터 출처를 제한하십시오.",
            "위험한 gadget 의존성을 제거하거나 자동 로딩 기능을 비활성화하십시오.",
        ],
        "파일 업로드": [
            "업로드 파일을 서버에서 다시 명명하고 격리 저장하여 사용자 제어 파일명이 실행 경로에 저장되지 않게 하십시오.",
            "MIME, 확장자 및 콘텐츠 서명을 함께 검증하십시오.",
            "업로드 디렉터리와 후속 처리 프로그램에 최소 권한 격리를 적용하십시오.",
        ],
        "경로 순회/임의 파일 읽기": [
            "접근 경로를 정규화하고 예상 디렉터리 내부로 강제 제한하십시오.",
            "사용자가 제출한 상대 경로, 압축 파일 항목명 또는 파일 참조 경로를 신뢰하지 마십시오.",
            "읽기 가능한 자원에 객체 단위 권한 검사를 추가하십시오.",
        ],
        "무단 접근/권한 초과": [
            "인터페이스 진입점에 인증과 객체 단위 권한 검사를 적용하십시오.",
            "프로젝트, 작업 및 파일의 읽기와 다운로드에 소유자 검증을 추가하십시오.",
            "중요 인터페이스의 무단 접근과 접근 빈도를 감시하십시오.",
        ],
        "SSRF": [
            "서버가 접근할 수 있는 프로토콜, 도메인 및 주소 대역을 제한하십시오.",
            "사용자 제공 주소는 해석 후 다시 검증하여 DNS 리바인딩과 프로토콜 우회를 차단하십시오.",
            "외부 연결에 최소 권한 네트워크 송신 정책과 예외 감사를 적용하십시오.",
        ],
        "XXE": [
            "XML 파서의 외부 엔터티, DTD 및 네트워크 로딩을 비활성화하십시오.",
            "XML 처리가 필요하면 안전 모드와 문서 크기 제한을 적용하십시오.",
            "업로드 또는 가져오기 XML에 형식 검증과 격리 처리를 적용하십시오.",
        ],
        "크로스 사이트 스크립팅": [
            "출력 위치에 맞는 HTML, 속성 또는 스크립트 컨텍스트 인코딩을 적용하십시오.",
            "리치 텍스트와 템플릿 변수에 통합 필터링 정책 및 CSP를 적용하십시오.",
            "저장된 악성 콘텐츠를 정리하십시오.",
        ],
        "정보 노출": [
            "민감 인터페이스, 디버그 정보 및 내부 상태 페이지의 접근 통제를 강화하십시오.",
            "응답에서 불필요한 내부 경로, 버전, 자격 증명 단서 및 업무 세부 정보를 제거하십시오.",
            "최소 공개 원칙과 역할 기반 접근 통제를 적용하십시오.",
        ],
        "원격 코드 실행": [
            "실행 경로에서 외부 입력의 직접 제어를 제거하고 고위험 실행 지점에 허용 목록을 적용하십시오.",
            "실행 기능을 제공하는 구성 요소를 최소 권한으로 격리하십시오.",
            "프로세스 감사와 이상 행위 탐지를 추가하십시오.",
        ],
    }
    return mapping.get(
        vuln_type,
        [
            "취약점이 적중한 핵심 처리 경로와 외부 입력 지점을 확인하고 경계 검증을 추가하십시오.",
            "관련 인터페이스에 최소 권한, 입력 제한 및 예외 감사를 적용하십시오.",
            "수정 후 회귀 테스트를 추가하여 같은 공격 표면의 동등한 우회를 방지하십시오.",
        ],
    )


def _extract_json_payload(text: str) -> Any:
    candidate = text.strip()
    if candidate.startswith("```"):
        candidate = re.sub(r"^```(?:json)?\s*", "", candidate)
        candidate = re.sub(r"\s*```$", "", candidate)
    try:
        return json.loads(candidate)
    except json.JSONDecodeError:
        pass
    match = re.search(r"\{.*\}", candidate, re.S)
    if not match:
        return None
    try:
        return json.loads(match.group(0))
    except json.JSONDecodeError:
        return None


def _evidence_score(value: str) -> tuple[int, int]:
    score = 0
    for pattern, weight in (
        (r"whoami|uid=|root|www-data|interactive shell", 80),
        (r"返回\s*200|\b200\b|直接返回|正文为|回显|Content-Type", 40),
        (r"已确认|真实存在|证明", 30),
        (r"失败|不可利用|未观察到|未发现|尚未", -60),
    ):
        if re.search(pattern, value, re.IGNORECASE):
            score += weight
    return (score, len(value))


def _first_line(value: str, limit: int) -> str:
    text = next((line.strip() for line in str(value or "").splitlines() if line.strip()), "").strip()
    if len(text) <= limit:
        return text
    return text[: limit - 3].rstrip() + "..."


def _string_list(values: list[Any]) -> list[str]:
    result: list[str] = []
    for item in values:
        text = str(item or "").strip()
        if text:
            result.append(text)
    return result[:8]


def _trim(value: str, limit: int) -> str:
    text = str(value or "").strip()
    if len(text) <= limit:
        return text
    return text[: limit - 3].rstrip() + "..."


def _unique(items: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        text = str(item or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result


def _severity_label(severity: str) -> str:
    return {
        "critical": "치명적",
        "high": "높음",
        "medium": "중간",
        "low": "낮음",
    }.get(severity, severity)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
