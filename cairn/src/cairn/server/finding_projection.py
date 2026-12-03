"""Project native Cairn-Y Findings into Rabbit's vulnerability product view.

``findings`` is the source of truth.  The ``vulnerabilities`` table is only a
denormalized UI/report projection and is never allowed to invent a finding.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from typing import Any
from urllib.parse import urlsplit


VULNERABILITY_KINDS = {"security_vulnerability", "vulnerability"}
REPORTABLE_SEVERITIES = {"critical", "high", "medium", "low"}
FINDING_COHORT_PREFIX = "finding-v1:"


def _finding_problem_identity(data: dict[str, Any]) -> tuple[str | int | None, ...] | None:
    """Only an explicit Finding-owned endpoint, class and discriminator can link evidence."""
    endpoint = data.get("endpoint")
    if not isinstance(endpoint, str) or any(
        c.isspace() or ord(c) < 32 or ord(c) == 127 or c == "\\" for c in endpoint
    ):
        return None
    try:
        url = urlsplit(endpoint)
        port = url.port
    except ValueError:
        return None
    if (
        url.scheme not in {"http", "https"} or not url.hostname or not url.path.startswith("/")
        or not re.fullmatch(r"(?:\[[^\]]+\]|[^\[\]:@]+)(?::[0-9]+)?", url.netloc)
        or port == 0
    ):
        return None
    vulnerability_class = data.get("vulnerability_class")
    input_point = data.get("input_point")
    condition = data.get("permission_condition")
    location = data.get("affected_location")
    if vulnerability_class is None or (input_point is None and condition is None):
        return None
    for value in (vulnerability_class, input_point, condition, location):
        if value is not None and (not isinstance(value, str) or not value.strip()):
            return None
    return (
        url.scheme, url.hostname, port or (443 if url.scheme == "https" else 80),
        url.path, url.query, url.fragment, vulnerability_class, location, input_point, condition,
    )


def _finding_cohort_id(project_id: str, finding_id: str, data_json: str) -> str:
    problem = _finding_problem_identity(_json_object(data_json))
    identity = (
        (project_id, "problem", problem) if problem is not None else (project_id, "singleton", finding_id)
    )
    encoded = json.dumps(identity, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    return FINDING_COHORT_PREFIX + hashlib.sha256(encoded).hexdigest()


def assign_finding_cohorts(conn: sqlite3.Connection, project_id: str) -> None:
    """Freeze strict membership in the caller's write transaction, including older projections."""
    rows = conn.execute(
        "SELECT m.finding_id, m.cohort_id, f.data_json FROM vulnerability_identity_material m "
        "JOIN findings f ON f.project_id = m.project_id AND f.id = m.finding_id "
        "WHERE m.project_id = ? AND (m.cohort_id IS NULL OR m.cohort_id NOT GLOB ?)",
        (project_id, FINDING_COHORT_PREFIX + "*"),
    )
    assignments: list[tuple[str, str, str]] = []
    old_to_new: dict[str, set[str]] = {}
    new_to_old: dict[str, set[str]] = {}
    for row in rows:
        finding_id = row["finding_id"]
        cohort = _finding_cohort_id(project_id, finding_id, row["data_json"])
        assignments.append((cohort, project_id, finding_id))
        old = row["cohort_id"]
        if old is not None:
            old_to_new.setdefault(old, set()).add(cohort)
            new_to_old.setdefault(cohort, set()).add(old)
    conn.executemany(
        "UPDATE vulnerability_identity_material SET cohort_id = ? WHERE project_id = ? AND finding_id = ?",
        assignments,
    )
    # Carry a scoped review across a one-to-one rekey, never across a split or
    # ambiguous merge. Keep old decisions and individual evidence rows intact.
    for old, destinations in old_to_new.items():
        if len(destinations) != 1:
            continue
        new, = destinations
        if len(new_to_old[new]) == 1:
            conn.execute(
                "INSERT OR IGNORE INTO vulnerability_review_status (project_id, identity_key, status, updated_at) "
                "SELECT project_id, ?, status, updated_at FROM vulnerability_review_status "
                "WHERE project_id = ? AND identity_key = ?",
                (f"cohort:{new}", project_id, f"cohort:{old}"),
            )


def _json_object(raw: str | None) -> dict[str, Any]:
    try:
        value = json.loads(raw or "{}")
    except (TypeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _json_list(raw: str | None) -> list[Any]:
    try:
        value = json.loads(raw or "[]")
    except (TypeError, json.JSONDecodeError):
        return []
    return value if isinstance(value, list) else []


def _producer(conn: sqlite3.Connection, project_id: str, fact_id: str | None):
    if not fact_id:
        return None
    return conn.execute(
        "SELECT id, description, creator, worker, created_at, concluded_at "
        "FROM steps WHERE project_id = ? AND to_fact_id = ? "
        "ORDER BY concluded_at DESC, created_at DESC LIMIT 1",
        (project_id, fact_id),
    ).fetchone()


def _source_fact_ids(
    conn: sqlite3.Connection, project_id: str, step_id: str | None
) -> list[str]:
    if not step_id:
        return []
    return [
        str(row["fact_id"])
        for row in conn.execute(
            "SELECT fact_id FROM step_sources WHERE project_id = ? AND step_id = ? ORDER BY rowid",
            (project_id, step_id),
        ).fetchall()
    ]


def _process(
    conn: sqlite3.Connection, project_id: str, fact_id: str | None
) -> list[dict[str, str]]:
    if not fact_id:
        return []
    fact = conn.execute(
        "SELECT description FROM facts WHERE project_id = ? AND id = ?",
        (project_id, fact_id),
    ).fetchone()
    producer = _producer(conn, project_id, fact_id)
    result: list[dict[str, str]] = []
    if producer is not None:
        result.append(
            {
                "type": "step",
                "id": str(producer["id"]),
                "label": "검증 단계",
                "description": str(producer["description"]),
                "worker": str(producer["worker"] or producer["creator"]),
                "time": str(producer["concluded_at"] or producer["created_at"]),
            }
        )
    if fact is not None:
        item = {
            "type": "fact",
            "id": fact_id,
            "label": "확인된 사실",
            "description": str(fact["description"]),
        }
        if producer is not None:
            item["worker"] = str(producer["worker"] or producer["creator"])
            item["time"] = str(producer["concluded_at"] or producer["created_at"])
        result.append(item)
    return result


def _evidence(description: str, data: dict[str, Any]) -> list[str]:
    items: list[str] = []
    for value in data.get("evidence") or []:
        text = str(value or "")
        if text.strip() and text not in items:
            items.append(text)
    for value in (
        data.get("location"),
        data.get("proof"),
        data.get("impact"),
    ):
        text = str(value or "")
        if text.strip() and text not in items:
            items.append(text)
    for value in data.get("remediation") or []:
        text = str(value or "")
        if text.strip() and text not in items:
            items.append(text)
    if not items:
        items.append(description)
    return items


def _finding_owned_identity_material(
    row: sqlite3.Row,
) -> tuple[str, str, list[str]]:
    """Return immutable identity inputs for a newly projected Finding."""
    title = str(row["title"])
    description = str(row["description"])
    return title, description, _evidence(description, _json_object(row["data_json"]))


def _sync_finding_projection(
    conn: sqlite3.Connection, project_id: str, finding_id: str
) -> bool:
    row = conn.execute(
        "SELECT * FROM findings WHERE project_id = ? AND id = ?",
        (project_id, finding_id),
    ).fetchone()
    if row is None:
        return False
    if str(row["kind"]).lower() not in VULNERABILITY_KINDS:
        conn.execute(
            "DELETE FROM vulnerabilities WHERE project_id = ? AND finding_id = ?",
            (project_id, finding_id),
        )
        return False
    severity = str(row["severity"]).lower()
    if severity not in REPORTABLE_SEVERITIES:
        conn.execute(
            "DELETE FROM vulnerabilities WHERE project_id = ? AND finding_id = ?",
            (project_id, finding_id),
        )
        return False
    fact_id = str(row["fact_id"] or "").strip()
    if not fact_id:
        conn.execute(
            "DELETE FROM vulnerabilities WHERE project_id = ? AND finding_id = ?",
            (project_id, finding_id),
        )
        return False

    data = _json_object(row["data_json"])
    # Report enrichment is presentation state. Keep the product projection's
    # Finding-owned title, description, evidence, and packets byte-for-byte;
    # report composition loads enrichment separately when it needs it.
    title = str(row["title"])
    description = str(row["description"])
    identity_title, identity_description, identity_evidence = (
        _finding_owned_identity_material(row)
    )
    conn.execute(
        "INSERT OR IGNORE INTO vulnerability_identity_material "
        "(project_id, finding_id, title, description, evidence_json, severity, "
        "discovered_at, legacy_order, is_pre_v9) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, "
        "COALESCE((SELECT MAX(legacy_order) + 1 "
        "FROM vulnerability_identity_material WHERE project_id = ?), 0), 0)",
        (
            project_id,
            finding_id,
            identity_title,
            identity_description,
            json.dumps(identity_evidence, ensure_ascii=False),
            str(row["severity"]),
            str(row["created_at"]),
            project_id,
        ),
    )
    producer = _producer(conn, project_id, fact_id)
    step_id = str(producer["id"]) if producer is not None else None
    source_ids = _source_fact_ids(conn, project_id, step_id)
    proof_packets = data.get("proof_packets")
    if not isinstance(proof_packets, list):
        proof_packets = []
    vulnerability_id = f"vuln_{project_id}_{hashlib.sha1(finding_id.encode()).hexdigest()[:12]}"

    conn.execute(
        """
        INSERT INTO vulnerabilities
            (id, project_id, fact_id, finding_id, title, description, severity,
             discovered_at, source_intent_id, source_intent_description,
             source_worker, source_fact_ids_json, evidence_json,
             proof_packets_json, process_json, status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'confirmed')
        ON CONFLICT(project_id, finding_id) DO UPDATE SET
            fact_id=excluded.fact_id,
            title=excluded.title,
            description=excluded.description,
            severity=excluded.severity,
            discovered_at=excluded.discovered_at,
            source_intent_id=excluded.source_intent_id,
            source_intent_description=excluded.source_intent_description,
            source_worker=excluded.source_worker,
            source_fact_ids_json=excluded.source_fact_ids_json,
            evidence_json=excluded.evidence_json,
            proof_packets_json=excluded.proof_packets_json,
            process_json=excluded.process_json
        """,
        (
            vulnerability_id,
            project_id,
            fact_id,
            finding_id,
            title,
            description,
            severity,
            str(row["created_at"]),
            step_id,
            str(producer["description"]) if producer is not None else None,
            str(producer["worker"] or producer["creator"]) if producer is not None else None,
            json.dumps(source_ids, ensure_ascii=False),
            json.dumps(_evidence(description, data), ensure_ascii=False),
            json.dumps(proof_packets, ensure_ascii=False),
            json.dumps(_process(conn, project_id, fact_id), ensure_ascii=False),
        ),
    )
    return True


def sync_finding(conn: sqlite3.Connection, project_id: str, finding_id: str) -> bool:
    projected = _sync_finding_projection(conn, project_id, finding_id)
    if projected:
        assign_finding_cohorts(conn, project_id)
    return projected


def _sync_project_projections(conn: sqlite3.Connection, project_id: str) -> int:
    rows = conn.execute(
        "SELECT id FROM findings WHERE project_id = ? ORDER BY created_at",
        (project_id,),
    ).fetchall()
    keep: list[str] = []
    for row in rows:
        finding_id = str(row["id"])
        if _sync_finding_projection(conn, project_id, finding_id):
            keep.append(finding_id)
    if keep:
        placeholders = ",".join("?" for _ in keep)
        conn.execute(
            f"DELETE FROM vulnerabilities WHERE project_id = ? AND finding_id IS NOT NULL "
            f"AND finding_id NOT IN ({placeholders})",
            (project_id, *keep),
        )
    else:
        conn.execute(
            "DELETE FROM vulnerabilities WHERE project_id = ? AND finding_id IS NOT NULL",
            (project_id,),
        )
    conn.execute(
        "DELETE FROM vulnerability_identity_material WHERE project_id = ? "
        "AND finding_id NOT IN (SELECT id FROM findings WHERE project_id = ?)",
        (project_id, project_id),
    )
    return len(keep)


def migrate_legacy_vulnerabilities(conn: sqlite3.Connection) -> int:
    """Materialize historical report rows as native Findings once."""
    rows = conn.execute(
        "SELECT * FROM vulnerabilities WHERE finding_id IS NULL ORDER BY project_id, discovered_at"
    ).fetchall()
    migrated = 0
    for row in rows:
        fact_id = str(row["fact_id"] or "").strip()
        if not fact_id:
            continue
        existing = conn.execute(
            "SELECT id FROM findings WHERE project_id = ? AND fact_id = ? "
            "AND kind IN ('security_vulnerability', 'vulnerability') LIMIT 1",
            (row["project_id"], fact_id),
        ).fetchone()
        if existing is not None:
            finding_id = str(existing["id"])
        else:
            finding_id = "legacy_" + hashlib.sha1(str(row["id"]).encode()).hexdigest()[:12]
            data = {
                "legacy_vulnerability_id": row["id"],
                "evidence": _json_list(row["evidence_json"]),
                "proof_packets": _json_list(row["proof_packets_json"]),
                "migrated_from_fact_projection": True,
            }
            conn.execute(
                "INSERT OR IGNORE INTO findings "
                "(id, project_id, title, description, severity, kind, data_json, fact_id, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'security_vulnerability', ?, ?, ?)",
                (
                    finding_id,
                    row["project_id"],
                    row["title"],
                    row["description"],
                    row["severity"],
                    json.dumps(data, ensure_ascii=False),
                    fact_id,
                    row["discovered_at"],
                ),
            )
            migrated += 1
        conn.execute(
            "UPDATE vulnerabilities SET finding_id = ? WHERE id = ?",
            (finding_id, row["id"]),
        )
    return migrated


def sync_project_findings(conn: sqlite3.Connection, project_id: str) -> int:
    total = _sync_project_projections(conn, project_id)
    assign_finding_cohorts(conn, project_id)
    return total


def reproject_v9_findings(conn: sqlite3.Connection) -> None:
    """V9 froze display inputs but deliberately left cohort assignment pending."""
    for row in conn.execute("SELECT id FROM projects ORDER BY created_at").fetchall():
        _sync_project_projections(conn, str(row["id"]))
