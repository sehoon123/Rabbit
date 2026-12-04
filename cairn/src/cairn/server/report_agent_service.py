"""Background report enrichment for native Cairn-Y Findings.

The agent may improve report wording and organize already recorded evidence. It
cannot create, remove, confirm, reject, or reclassify a vulnerability. Native
``findings`` remain the only discovery source of truth.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import threading
from typing import Any

from cairn.server.db import get_conn
from cairn.server.finding_data import REPORT_ENRICHMENT_FINGERPRINT, decode_finding_data
from cairn.server.finding_projection import sync_changed_project_findings
from cairn.server.services import check_project_mutable
from cairn.server.report_composer_service import (
    _extract_json_payload,
    _request_model_json,
    _resolve_report_composer_profile,
)

LOG = logging.getLogger(__name__)

_POLL_SECONDS = 5.0
_stop = threading.Event()
_wake = threading.Event()
_thread: threading.Thread | None = None
_projection_fingerprints: dict[str, dict[str, bytes]] = {}
_successful_fingerprints: dict[tuple[str, str], str] = {}


def start_report_agent() -> None:
    global _thread
    if _thread and _thread.is_alive():
        return
    _stop.clear()
    _thread = threading.Thread(target=_run, name="cairn-report-agent", daemon=True)
    _thread.start()


def stop_report_agent() -> None:
    _stop.set()
    _wake.set()


def request_report_sync() -> None:
    _wake.set()


def _run() -> None:
    while not _stop.is_set():
        try:
            _sync_changed_projects()
        except Exception:
            # Reporting is a projection; it must never block exploration.
            LOG.warning("보고서 Agent 주기 실행 실패", exc_info=True)
        _wake.wait(_POLL_SECONDS)
        _wake.clear()


def _sync_changed_projects() -> None:
    global _projection_fingerprints
    with get_conn() as conn:
        # Use one snapshot for comparisons, repairs and orphan removal.
        conn.execute("BEGIN")
        projects = conn.execute(
            "SELECT id, protocol_mode FROM projects ORDER BY created_at"
        ).fetchall()
        current = {
            project["id"]: sync_changed_project_findings(
                conn, project["id"], _projection_fingerprints.get(project["id"], {}),
            )
            for project in projects
        }
    _projection_fingerprints = current

    profile = _resolve_report_composer_profile()
    if profile is None:
        return

    active_findings: set[tuple[str, str]] = set()
    for project in projects:
        if _stop.is_set():
            return
        if project["protocol_mode"] == "legacy":
            continue
        project_id = project["id"]
        pending = []
        with get_conn() as conn:
            conn.execute("BEGIN")
            for row in conn.execute(
                "SELECT f.id, f.title, f.description, f.severity, f.kind, f.data_json, "
                "f.fact_id, f.created_at, v.source_intent_id FROM findings f "
                "LEFT JOIN vulnerabilities v ON v.project_id = f.project_id AND v.finding_id = f.id "
                "WHERE f.project_id = ? AND f.kind IN ('security_vulnerability', 'vulnerability') "
                "AND f.severity IN ('critical', 'high', 'medium', 'low') ORDER BY f.created_at, f.id",
                (project_id,),
            ):
                key = (project_id, row["id"])
                active_findings.add(key)
                material, stored_fingerprint = _load_finding_material(conn, project_id, row)
                fingerprint = hashlib.sha256(
                    json.dumps(material, ensure_ascii=False, sort_keys=True).encode("utf-8")
                ).hexdigest()
                if fingerprint != stored_fingerprint and fingerprint != _successful_fingerprints.get(key):
                    pending.append((key, fingerprint, material))
        for key, fingerprint, material in pending:
            if _stop.is_set():
                return
            enrichments = _analyze_with_model(material, profile)
            if enrichments is None:
                continue
            scoped = [item for item in enrichments if str(item.get("finding_id") or "").strip() == key[1]]
            if scoped:
                _apply_enrichments(project_id, scoped, evidence_fingerprints={key[1]: fingerprint})
            _successful_fingerprints[key] = fingerprint
            LOG.info("보고서 보강 완료: 프로젝트=%s 보강 기록=%s", project_id, len(scoped))
    for key in _successful_fingerprints.keys() - active_findings:
        del _successful_fingerprints[key]


def _load_finding_material(
    conn: sqlite3.Connection, project_id: str, row: sqlite3.Row,
) -> tuple[dict[str, Any], str | None]:
    finding = dict(row)
    data = decode_finding_data(finding.pop("data_json"))
    enrichment = data.pop("report_enrichment", None)  # Presentation output is not model input.
    fingerprint = enrichment.get(REPORT_ENRICHMENT_FINGERPRINT) if isinstance(enrichment, dict) else None
    finding["data"] = data
    step_id = finding.pop("source_intent_id")
    steps = conn.execute(
        "SELECT id, to_fact_id, description, created_at, concluded_at "
        "FROM steps WHERE project_id = ? AND id = ?",
        (project_id, step_id),
    ).fetchall() if step_id is not None else []
    fact_ids = {finding["fact_id"].strip()} if finding["fact_id"] else set()
    if steps:
        fact_ids.update(source["fact_id"] for source in conn.execute(
            "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ?",
            (project_id, step_id),
        ))
    facts = []
    artifacts = []
    if fact_ids:
        scope = (project_id, json.dumps(sorted(fact_ids)))
        facts = conn.execute(
            "SELECT id, description FROM facts WHERE project_id = ? "
            "AND id IN (SELECT value FROM json_each(?)) ORDER BY id", scope,
        ).fetchall()
        artifacts = conn.execute(
            "SELECT id, fact_id, kind, filename, sha256 FROM report_evidence_artifacts "
            "WHERE project_id = ? AND fact_id IN (SELECT value FROM json_each(?)) ORDER BY id", scope,
        ).fetchall()
    material = {
        "project": {"id": project_id},
        "facts": [dict(fact) for fact in facts],
        "steps": [dict(step) for step in steps],
        "findings": [finding],
        "evidence_artifacts": [dict(artifact) for artifact in artifacts],
    }
    return material, fingerprint if isinstance(fingerprint, str) else None


def _analyze_with_model(material: dict[str, Any], profile) -> list[dict[str, Any]] | None:
    system = (
        "당신은 독립적인 침투 테스트 보고서 정리 Agent입니다. 입력 findings는 실행 단계에서 확인된 유일한 취약점 집합입니다. "
        "Facts에서 취약점을 추측하거나 추가하지 말고, 취약점을 삭제하거나 severity를 변경하지 마십시오. "
        "기존 증거만 한국어 보고서 문장으로 정리하며 요청, 응답 또는 스크린샷을 만들어 내지 마십시오. "
        "원본 증거, 요청, 응답, 메모, URL, 경로, 명령, ID 및 코드 내용은 번역하거나 변경하지 마십시오. JSON만 반환하십시오."
    )
    user = (
        "각 입력 Finding에 대해 동일한 finding_id를 가진 보고서 보강 기록 하나를 반환하십시오. 형식: "
        '{"enrichments":[{"finding_id":"v001","title":"...","description":"...",'
        '"location":"...","proof":"...","impact":"...","remediation":["..."],'
        '"proof_packets":[{"title":"...","request":"...","response":"...","note":"..."}],'
        '"evidence_status":"complete|needs_proof"}]}. '
        "원본 데이터가 없으면 빈 값으로 유지하고 내용을 만들어 내지 마십시오.\n\n"
        + json.dumps(material, ensure_ascii=False, separators=(",", ":"))
    )
    content = _request_model_json(system=system, user=user, profile=profile)
    payload = _extract_json_payload(content or "")
    if not isinstance(payload, dict) or not isinstance(payload.get("enrichments"), list):
        return None
    return [item for item in payload["enrichments"] if isinstance(item, dict)]


def _apply_enrichments(
    project_id: str, enrichments: list[dict[str, Any]], *,
    evidence_fingerprints: dict[str, str] | None = None,
) -> None:
    with get_conn() as conn:
        check_project_mutable(conn, project_id)
        for item in enrichments:
            finding_id = str(item.get("finding_id") or "").strip()
            row = conn.execute(
                "SELECT data_json FROM findings WHERE project_id = ? AND id = ? "
                "AND kind IN ('security_vulnerability', 'vulnerability') "
                "AND severity IN ('critical', 'high', 'medium', 'low')",
                (project_id, finding_id),
            ).fetchone()
            if row is None:
                continue
            enrichment: dict[str, Any] = {}
            for key in ("title", "description", "location", "proof", "impact"):
                value = str(item.get(key) or "").strip()
                if value:
                    enrichment[key] = value
            remediation = item.get("remediation")
            if isinstance(remediation, list):
                enrichment["remediation"] = [
                    str(value).strip() for value in remediation if str(value).strip()
                ]
            proof_packets = item.get("proof_packets")
            if isinstance(proof_packets, list):
                enrichment["proof_packets"] = [
                    packet for packet in proof_packets if isinstance(packet, dict)
                ]
            evidence_status = str(item.get("evidence_status") or "").strip()
            if evidence_status in {"complete", "needs_proof"}:
                enrichment["evidence_status"] = evidence_status
            if evidence_fingerprints is not None and finding_id in evidence_fingerprints:
                enrichment[REPORT_ENRICHMENT_FINGERPRINT] = evidence_fingerprints[finding_id]

            data = decode_finding_data(row["data_json"])
            if data.get("report_enrichment") == enrichment:
                continue
            data["report_enrichment"] = enrichment
            conn.execute(
                "UPDATE findings SET data_json = ? WHERE project_id = ? AND id = ?",
                (
                    json.dumps(data, ensure_ascii=False),
                    project_id,
                    finding_id,
                ),
            )
