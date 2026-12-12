from __future__ import annotations

import json
import os
import re
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from fastapi import HTTPException

from cairn.server.models import Fact, Finding, Goal, Hint, ProjectDecide, ProjectDetail, ProjectMeta, Step


SECRET_PATTERNS = [
    (re.compile(r"(password\s*[=:]\s*)([^\s,;\)]{4,})", re.IGNORECASE), "credential"),
    (re.compile(r"(token\s*[=:]\s*)([^\s,;\)]{8,})", re.IGNORECASE), "token"),
    (re.compile(r"(Bearer\s+)([A-Za-z0-9\-._~+/]+=*)", re.IGNORECASE), "token"),
    (
        re.compile(
            r"((?:api[_-]?key|secret[_-]?key|access[_-]?key)\s*[=:]\s*)"
            r"([A-Za-z0-9\-_]{16,})",
            re.IGNORECASE,
        ),
        "key",
    ),
    (re.compile(r"(eyJ[A-Za-z0-9\-_]+\.eyJ[A-Za-z0-9\-_]+\.[A-Za-z0-9\-_]*)"), "token"),
    (
        re.compile(r"(session(?:id|_id)?\s*[=:]\s*)([a-f0-9]{16,})", re.IGNORECASE),
        "session",
    ),
]


def secret_scrubbing_enabled() -> bool:
    """Secret masking is disabled by default so pentest workers can reuse credentials."""
    return os.environ.get("CAIRN_SCRUB_SECRETS", "").lower() in {"1", "true", "yes"}


def scrub_secrets(text: str, goal_mode: str = "general") -> tuple[str, list[dict]]:
    if not text or not isinstance(text, str):
        return "", []
    """Replace clear secret values with masks and return the removed values."""
    if goal_mode == "ctf":
        return text, []

    secrets = []
    scrubbed = text
    for pattern, secret_type in SECRET_PATTERNS:
        for match in reversed(list(pattern.finditer(scrubbed))):
            value_group = 2 if match.lastindex and match.lastindex >= 2 else 1
            value = match.group(value_group)
            if not value or len(value) < 4 or value.startswith("[secret:"):
                continue
            start = match.start(value_group)
            end = match.end(value_group)
            secrets.append({
                "type": secret_type,
                "value": value,
                "start": start,
                "end": end,
            })
            scrubbed = scrubbed[:start] + f"[secret:{secret_type}]" + scrubbed[end:]

    return scrubbed, secrets


def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def lease_time(seconds: int = 300) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def lease_expired(lease_expires_at: str | None, now: str) -> bool:
    if not lease_expires_at:
        return False
    expires_at = datetime.fromisoformat(lease_expires_at.replace("Z", "+00:00"))
    current_time = datetime.fromisoformat(now.replace("Z", "+00:00"))
    return expires_at <= current_time


def get_project(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = conn.execute("SELECT * FROM projects WHERE id=?", (project_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Project not found")
    return row


def active_project(conn: sqlite3.Connection, project_id: str) -> sqlite3.Row:
    row = get_project(conn, project_id)
    if row["status"] != "active":
        raise HTTPException(403, f"Project is {row['status']}")
    return row


def next_id(conn: sqlite3.Connection, project_id: str, kind: str, prefix: str) -> str:
    conn.execute(
        "INSERT OR IGNORE INTO scoped_counters(project_id,kind,value) VALUES(?,?,0)",
        (project_id, kind),
    )
    conn.execute(
        "UPDATE scoped_counters SET value=value+1 WHERE project_id=? AND kind=?",
        (project_id, kind),
    )
    value = conn.execute(
        "SELECT value FROM scoped_counters WHERE project_id=? AND kind=?", (project_id, kind)
    ).fetchone()[0]
    return f"{prefix}{value:03d}"


def project_meta(row: sqlite3.Row) -> ProjectMeta:
    decide = None
    if row["decide_worker"]:
        decide = ProjectDecide(
            worker=row["decide_worker"], trigger=row["decide_trigger"],
            started_at=row["decide_started_at"], last_heartbeat_at=row["decide_last_heartbeat_at"],
        )
    mode = row["mode"] if "mode" in row.keys() else None
    return ProjectMeta(
        id=row["id"], title=row["title"], status=row["status"], mode=mode,
        project_epoch=row["project_epoch"], bootstrap_enabled=bool(row["bootstrap_enabled"]),
        created_at=row["created_at"], decide=decide,
    )


def fact_model(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    sources: list[str] | None = None,
    artifacts: list[str] | None = None,
) -> Fact:
    if sources is None:
        sources = [
            item[0]
            for item in conn.execute(
                "SELECT source_fact_id FROM fact_sources WHERE project_id=? AND fact_id=? ORDER BY source_fact_id",
                (row["project_id"], row["id"]),
            ).fetchall()
        ]
    if artifacts is None:
        artifacts = [
            item[0]
            for item in conn.execute(
                "SELECT artifact_id FROM fact_artifacts WHERE project_id=? AND fact_id=? ORDER BY artifact_id",
                (row["project_id"], row["id"]),
            ).fetchall()
        ]
    return Fact(
        id=row["id"], description=row["description"], producer_step_id=row["producer_step_id"],
        producer_execution_id=row["producer_execution_id"], kind=row["kind"], created_at=row["created_at"],
        source_fact_ids=sources, artifact_ids=artifacts,
        test_result=row["test_result"], test_key=row["test_key"], test_question=row["test_question"],
        test_method=row["test_method"],
        test_condition_fact_ids=json.loads(row["test_condition_fact_ids"]) if row["test_condition_fact_ids"] else None,
    )


def finding_model(row: sqlite3.Row) -> Finding:
    return Finding(**dict(row))


def step_model(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    sources: list[str] | None = None,
) -> Step:
    if sources is None:
        sources = [
            item[0]
            for item in conn.execute(
                "SELECT fact_id FROM step_sources WHERE project_id=? AND step_id=? ORDER BY rowid",
                (row["project_id"], row["id"]),
            ).fetchall()
        ]
    return Step(
        id=row["id"], **{"from": sources}, to=row["to_fact_id"],
        description=row["description"], goal_id=row["goal_id"], priority=row["priority"],
        creator=row["creator"], worker=row["worker"], last_heartbeat_at=row["last_heartbeat_at"],
        created_at=row["created_at"], concluded_at=row["concluded_at"], abandoned=bool(row["abandoned"]),
        outcome=row["outcome"], failure_reason=row["failure_reason"], failure_count=row["failure_count"],
    )


def goal_model(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    sources: list[str] | None = None,
) -> Goal:
    if sources is None:
        sources = [
            item[0]
            for item in conn.execute(
                "SELECT fact_id FROM goal_sources WHERE project_id=? AND goal_id=? ORDER BY rowid",
                (row["project_id"], row["id"]),
            ).fetchall()
        ]
    return Goal(
        id=row["id"], description=row["description"], parent_goal_id=row["parent_goal_id"],
        status=row["status"], priority=row["priority"], created_at=row["created_at"],
        completed_at=row["completed_at"], completion_description=row["completion_description"],
        completed_by=row["completed_by"], **{"from": sources},
    )


def build_project(conn: sqlite3.Connection, project_id: str) -> ProjectDetail:
    if not conn.in_transaction:
        conn.execute("BEGIN DEFERRED")
    project = get_project(conn, project_id)
    facts = conn.execute(
        "SELECT * FROM facts WHERE project_id=? ORDER BY CASE id WHEN 'origin' THEN 0 ELSE 1 END,id",
        (project_id,),
    ).fetchall()
    steps = conn.execute(
        "SELECT * FROM steps WHERE project_id=? ORDER BY priority DESC,created_at,id", (project_id,)
    ).fetchall()
    goals = conn.execute(
        "SELECT * FROM goals WHERE project_id=? ORDER BY priority DESC,created_at,id", (project_id,)
    ).fetchall()
    findings = conn.execute(
        "SELECT * FROM findings WHERE project_id=? ORDER BY created_at,id", (project_id,)
    ).fetchall()
    hints = conn.execute(
        "SELECT id,content,creator,created_at FROM hints WHERE project_id=? ORDER BY created_at,id",
        (project_id,),
    ).fetchall()

    fact_sources_map: dict[str, list[str]] = defaultdict(list)
    for row in conn.execute(
        "SELECT fact_id, source_fact_id FROM fact_sources WHERE project_id=? ORDER BY fact_id, source_fact_id",
        (project_id,),
    ).fetchall():
        fact_sources_map[row["fact_id"]].append(row["source_fact_id"])

    fact_artifacts_map: dict[str, list[str]] = defaultdict(list)
    for row in conn.execute(
        "SELECT fact_id, artifact_id FROM fact_artifacts WHERE project_id=? ORDER BY fact_id, artifact_id",
        (project_id,),
    ).fetchall():
        fact_artifacts_map[row["fact_id"]].append(row["artifact_id"])

    step_sources_map: dict[str, list[str]] = defaultdict(list)
    for row in conn.execute(
        "SELECT step_id, fact_id FROM step_sources WHERE project_id=? ORDER BY rowid",
        (project_id,),
    ).fetchall():
        step_sources_map[row["step_id"]].append(row["fact_id"])

    goal_sources_map: dict[str, list[str]] = defaultdict(list)
    for row in conn.execute(
        "SELECT goal_id, fact_id FROM goal_sources WHERE project_id=? ORDER BY rowid",
        (project_id,),
    ).fetchall():
        goal_sources_map[row["goal_id"]].append(row["fact_id"])

    return ProjectDetail(
        project=project_meta(project),
        facts=[
            fact_model(
                conn,
                row,
                sources=fact_sources_map.get(row["id"], []),
                artifacts=fact_artifacts_map.get(row["id"], []),
            )
            for row in facts
        ],
        steps=[step_model(conn, row, sources=step_sources_map.get(row["id"], [])) for row in steps],
        goals=[goal_model(conn, row, sources=goal_sources_map.get(row["id"], [])) for row in goals],
        hints=[Hint(**dict(row)) for row in hints],
        findings=[finding_model(row) for row in findings],
    )


def require_fact_ids(conn: sqlite3.Connection, project_id: str, fact_ids: list[str]) -> None:
    if len(fact_ids) != len(set(fact_ids)):
        raise HTTPException(422, "Fact IDs must be unique")
    for fact_id in fact_ids:
        if conn.execute("SELECT 1 FROM facts WHERE project_id=? AND id=?", (project_id, fact_id)).fetchone() is None:
            raise HTTPException(404, f"Fact {fact_id} not found")
