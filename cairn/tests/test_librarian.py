from __future__ import annotations

import base64
import io
import json
import zipfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from cairn.server import app as server_app
from cairn.server import db, librarian, reporting
from tests.test_reporting import _minimal_docx_bytes, _minimal_png_bytes


@pytest.fixture
def librarian_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "test-librarian-token")
    monkeypatch.delenv("CAIRN_REPORT_MODEL", raising=False)
    monkeypatch.delenv("CAIRN_REPORT_BASE_URL", raising=False)
    monkeypatch.delenv("CAIRN_REPORT_API_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    empty_dispatch = tmp_path / "empty-dispatch.yaml"
    empty_dispatch.write_text("workers: []\n", encoding="utf-8")
    monkeypatch.setenv("CAIRN_REPORT_COMPOSER_CONFIG_PATH", str(empty_dispatch))
    db._db_path = None
    db.migrate(tmp_path / "librarian.db")
    with TestClient(server_app.app, headers={"X-Cairn-Internal-Token": "test-librarian-token"}) as client:
        yield client
    db._db_path = None


def _seed_finding(
    client: TestClient,
    project_id: str,
    *,
    worker: str,
    title: str,
    severity: str,
    location: str,
    description: str,
    verification: str,
    verification_detail: str,
    artifact_text: str,
    fact_desc: str = "Observed target evidence",
    fact_kind: str = "observation",
    test_result: str | None = "supported",
) -> dict:
    step = client.post(
        f"/projects/{project_id}/steps",
        json={"from": ["origin"], "description": f"Investigate {location}", "creator": "planner"},
    ).json()
    claim = client.post(
        f"/projects/{project_id}/steps/{step['id']}/claim",
        json={"worker": worker},
    )
    assert claim.status_code == 200
    headers = {k: v for k, v in claim.headers.items() if k.lower().startswith("x-rabbit-")}
    art = client.post(
        f"/projects/{project_id}/artifacts",
        headers={**headers, "Idempotency-Key": f"art-{step['id']}"},
        json={
            "kind": "tool_output",
            "media_type": "text/plain",
            "content_base64": base64.b64encode(artifact_text.encode("utf-8")).decode("ascii"),
            "redaction": "none",
            "provenance": {"source": "model_response"},
        },
    ).json()
    fact = client.post(
        f"/projects/{project_id}/steps/{step['id']}/facts",
        headers=headers,
        json={
            "description": f"{fact_desc}\n[Full output: artifact/{art['artifact_id']}]",
            "kind": fact_kind,
            "test_result": test_result,
            "source_fact_ids": ["origin"],
            "artifact_ids": [art["artifact_id"]],
        },
    ).json()
    finding = client.post(
        f"/projects/{project_id}/findings",
        headers=headers,
        json={
            "fact_id": fact["id"],
            "step_id": step["id"],
            "kind": "security_vulnerability",
            "severity": severity,
            "title": title,
            "description": description,
            "location": location,
            "evidence_artifact_id": art["artifact_id"],
            "verification": verification,
            "verification_detail": verification_detail,
        },
    ).json()
    return {"step_id": step["id"], "fact_id": fact["id"], "artifact_id": art["artifact_id"], "finding": finding}


def test_librarian_normalization_invariants_chains_cycles_and_coupled_verification() -> None:
    cards = [
        {
            "finding_id": "v001",
            "severity": "critical",
            "_finding": {"id": "v001", "verification": "unverified"},
            "_fact": {"kind": "observation", "test_result": "inconclusive"},
        },
        {
            "finding_id": "v002",
            "severity": "high",
            "_finding": {"id": "v002", "verification": "confirmed"},
            "_fact": {"kind": "observation", "test_result": "supported"},
        },
        {
            "finding_id": "v003",
            "severity": "medium",
            "_finding": {"id": "v003", "verification": "partial"},
            "_fact": {"kind": "observation", "test_result": "supported"},
        },
        {
            "finding_id": "v004",
            "severity": "high",
            "_finding": {"id": "v004", "verification": "confirmed"},
            "_fact": {"kind": "observation", "test_result": "supported"},
        },
        {
            "finding_id": "v005",
            "severity": "low",
            "_finding": {"id": "v005", "verification": "unverified"},
            "_fact": {"kind": "execution_error", "test_result": "execution_error"},
        },
        {
            "finding_id": "v006",
            "severity": "medium",
            "_finding": {"id": "v006", "verification": "partial"},
            "_fact": {"kind": "observation", "test_result": "supported"},
        },
    ]
    # Deliberately adversarial LLM payload:
    # - v002 (confirmed high) points to v001 (unverified critical) -> must flip canonical to v002!
    # - v003 -> v002 -> v001 transitive chain -> must flatten to v002!
    # - v004 <-> v006 cycle -> must break deterministically in favor of v004 (verified)!
    # - v005 has execution_error + unverified raw -> must NOT be allowed 'verified'!
    # - v999 hallucinated ID -> dropped!
    raw_payload = {
        "items": [
            {"finding_id": "v001", "canonical_finding_id": None, "evidence_status": "unverified", "rationale": "speculative"},
            {"finding_id": "v002", "canonical_finding_id": "v001", "evidence_status": "verified", "rationale": "confirmed proof"},
            {"finding_id": "v003", "canonical_finding_id": "v002", "evidence_status": "partial", "rationale": "chain dup"},
            {"finding_id": "v004", "canonical_finding_id": "v006", "evidence_status": "verified", "rationale": "cycle A"},
            {"finding_id": "v006", "canonical_finding_id": "v004", "evidence_status": "partial", "rationale": "cycle B"},
            {"finding_id": "v005", "canonical_finding_id": None, "evidence_status": "verified", "rationale": "exec err"},
            {"finding_id": "v999", "canonical_finding_id": None, "evidence_status": "verified", "rationale": "hallucinated"},
        ]
    }
    normalized = {item["finding_id"]: item for item in librarian._normalize_curation_items(raw_payload, cards)}
    assert set(normalized.keys()) == {"v001", "v002", "v003", "v004", "v005", "v006"}

    # Coupled verification invariant: confirmed v002 promoted over unverified critical v001; v003 flattened to v002.
    assert normalized["v002"]["canonical_finding_id"] is None
    assert normalized["v001"]["canonical_finding_id"] == "v002"
    assert normalized["v003"]["canonical_finding_id"] == "v002"

    # Cycle v004 <-> v006 broken cleanly with verified v004 as canonical.
    assert normalized["v004"]["canonical_finding_id"] is None
    assert normalized["v006"]["canonical_finding_id"] == "v004"

    # execution_error + unverified finding downgraded from verified -> unverified.
    assert normalized["v005"]["evidence_status"] == "unverified"
    assert normalized["v005"]["canonical_finding_id"] is None


def test_librarian_end_to_end_curate_cache_lossless_merge_reports_and_human_override(
    librarian_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = librarian_client.post(
        "/projects",
        json={"title": "Librarian E2E", "origin": "https://app.example.test/", "goal": "Audit web app"},
    ).json()
    pid = proj["project"]["id"]

    # Seed 2 duplicate findings for the same endpoint (with distinct verbatim secrets & artifacts),
    # 1 distinct verified finding, 1 unverified guess, and 1 human-ignored finding.
    s1 = _seed_finding(
        librarian_client,
        pid,
        worker="worker-1",
        title="Error-based SQLi in /search order param",
        severity="critical",
        location="https://app.example.test/search?order=",
        description="Extracted verbatim admin secret TOKEN_ALPHA_9981 via ORDER BY error.",
        verification="confirmed",
        verification_detail="GET /search?order=CAST(...) -> TOKEN_ALPHA_9981",
        artifact_text="RAW_ARTIFACT_PRIMARY: TOKEN_ALPHA_9981",
    )
    s2 = _seed_finding(
        librarian_client,
        pid,
        worker="worker-2",
        title="SQL injection on advanced search ordering",
        severity="high",
        location="/search (order parameter)",
        description="Independent confirmation leaked DB user secret TOKEN_BETA_4422.",
        verification="confirmed",
        verification_detail="GET /search?order=1/0 -> TOKEN_BETA_4422",
        artifact_text="RAW_ARTIFACT_DUPLICATE: TOKEN_BETA_4422",
    )
    s3 = _seed_finding(
        librarian_client,
        pid,
        worker="worker-3",
        title="Reflected XSS in /profile bio",
        severity="high",
        location="https://app.example.test/profile?bio=",
        description="Injected script executed in browser on /profile.",
        verification="confirmed",
        verification_detail="Headless Chromium DOM check proved execution.",
        artifact_text="RAW_ARTIFACT_XSS: executed",
    )
    s4 = _seed_finding(
        librarian_client,
        pid,
        worker="worker-4",
        title="Possible SSRF on /webhook",
        severity="medium",
        location="https://app.example.test/webhook",
        description="Speculative note without direct callback observed.",
        verification="unverified",
        verification_detail="",
        artifact_text="No OOB hit observed.",
        test_result="inconclusive",
    )
    s5 = _seed_finding(
        librarian_client,
        pid,
        worker="worker-5",
        title="Already ignored noise",
        severity="low",
        location="https://app.example.test/favicon.ico",
        description="Human ignored item.",
        verification="unverified",
        verification_detail="",
        artifact_text="200 OK",
    )
    f1, f2, f3, f4, f5 = (x["finding"]["id"] for x in (s1, s2, s3, s4, s5))

    # Human ignores f5 before curation.
    assert librarian_client.patch(
        f"/api/vulnerabilities/{pid}:{f5}/status",
        json={"status": "ignored"},
    ).status_code == 200

    # Upload a screenshot ONLY on duplicate f2 to verify lossless screenshot union in DOCX.
    shot_res = librarian_client.post(
        f"/api/vulnerabilities/{pid}:{f2}/evidence/screenshot",
        json={
            "filename": "dup-proof.png",
            "mime_type": "image/png",
            "content_base64": base64.b64encode(_minimal_png_bytes()).decode("ascii"),
        },
    )
    assert shot_res.status_code == 201

    # Configure fake model env + stub _invoke_model_provider.
    monkeypatch.setenv("CAIRN_REPORT_MODEL", "fake-librarian-model")
    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "https://llm.invalid/v1")
    monkeypatch.setenv("CAIRN_REPORT_API_KEY", "sk-test-librarian")

    calls: list[dict] = []

    def fake_invoke(config, system_prompt, user_prompt):
        calls.append({"model": config.model, "user_prompt": user_prompt})
        # Ignored finding f5 must NOT be sent to Librarian.
        assert f5 not in user_prompt
        # Raw secrets must be preserved verbatim (zero masking).
        assert "TOKEN_ALPHA_9981" in user_prompt
        assert "TOKEN_BETA_4422" in user_prompt
        return json.dumps({
            "items": [
                {
                    "finding_id": f1,
                    "canonical_finding_id": None,
                    "evidence_status": "verified",
                    "rationale": "Direct SQL error output confirms TOKEN_ALPHA_9981 extraction.",
                },
                {
                    "finding_id": f2,
                    "canonical_finding_id": f1,
                    "evidence_status": "verified",
                    "rationale": "Duplicate of same /search order SQLi root cause with corroborating TOKEN_BETA_4422.",
                },
                {
                    "finding_id": f3,
                    "canonical_finding_id": None,
                    "evidence_status": "verified",
                    "rationale": "Independent XSS on distinct /profile surface.",
                },
                {
                    "finding_id": f4,
                    "canonical_finding_id": None,
                    "evidence_status": "unverified",
                    "rationale": "No direct target callback or output observed.",
                },
            ]
        })

    monkeypatch.setattr(reporting, "_invoke_model_provider", fake_invoke)

    # 1) First curate call invokes LLM once and persists results.
    r1 = librarian_client.post(f"/api/projects/{pid}/curate")
    assert r1.status_code == 200
    body1 = r1.json()
    assert body1["cached"] is False
    assert body1["total_findings"] == 4
    assert body1["canonical_count"] == 3
    assert body1["duplicate_count"] == 1
    assert body1["evidence_counts"] == {"verified": 3, "partial": 0, "unverified": 1, "contradicted": 0}
    assert len(calls) == 1

    # 2) Second curate call hits cache (0 extra LLM calls).
    r2 = librarian_client.post(f"/api/projects/{pid}/curate")
    assert r2.status_code == 200
    assert r2.json()["cached"] is True
    assert len(calls) == 1

    # 3) force=true re-runs LLM.
    r3 = librarian_client.post(f"/api/projects/{pid}/curate?force=true")
    assert r3.status_code == 200
    assert r3.json()["cached"] is False
    assert len(calls) == 2

    # 4) GET /api/vulnerabilities curated=true vs curated=false.
    curated_vulns = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    curated_fids = [v["finding_id"] for v in curated_vulns]
    assert set(curated_fids) == {f1, f3, f4}
    assert f2 not in curated_fids
    v_f1 = next(v for v in curated_vulns if v["finding_id"] == f1)
    assert v_f1["evidence_status"] == "verified"
    assert v_f1["duplicate_finding_ids"] == [f2]
    assert v_f1["duplicate_count"] == 1
    # Verbatim corroborating evidence from duplicate f2 folded into f1's evidence highlights!
    assert any("TOKEN_BETA_4422" in line for line in v_f1["evidence"])

    raw_vulns = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed&curated=false").json()
    assert {v["finding_id"] for v in raw_vulns} == {f1, f2, f3, f4}

    # 5) Project Markdown report: curated folds f2 into f1 with verbatim corroborating proof & audit note;
    #    curated=false preserves all 4 raw confirmed findings.
    md_curated = librarian_client.get(f"/projects/{pid}/report").text
    assert "Confirmed Findings: 3" in md_curated
    assert "**Evidence Audit**: verified" in md_curated
    assert f"**Consolidated Duplicates**: `{f2}`" in md_curated
    assert "TOKEN_ALPHA_9981" in md_curated
    assert "TOKEN_BETA_4422" in md_curated
    assert "**Evidence Audit**: unverified" in md_curated

    md_raw = librarian_client.get(f"/projects/{pid}/report?curated=false").text
    assert "Confirmed Findings: 4" in md_raw

    # 6) Vulnerabilities MD export folds duplicates when project-scoped without explicit IDs.
    exp_md = librarian_client.get(f"/api/vulnerabilities/export?format=md&project_id={pid}&status=confirmed").text
    assert "Total Findings: 3" in exp_md
    assert f"**Consolidated Duplicates**: `{f2}`" in exp_md
    assert "### Corroborating Evidence" in exp_md
    assert "TOKEN_BETA_4422" in exp_md

    # 7) Client DOCX export folds duplicates AND unions screenshots & corroborating proof from f2 into f1!
    tpl = librarian_client.post(
        "/api/report-templates",
        json={
            "name": "Client Base",
            "filename": "base.docx",
            "content_base64": base64.b64encode(_minimal_docx_bytes()).decode("ascii"),
        },
    ).json()
    docx_res = librarian_client.get(f"/api/report-templates/{tpl['id']}/export?project_id={pid}")
    assert docx_res.status_code == 200
    with zipfile.ZipFile(io.BytesIO(docx_res.content), "r") as zf:
        doc_xml = zf.read("word/document.xml").decode("utf-8")
        media_files = [name for name in zf.namelist() if name.startswith("word/media/")]
    assert f"Consolidated Duplicates: {f2}" in doc_xml
    assert "Evidence Audit: verified" in doc_xml
    assert "Corroborating Evidence" in doc_xml
    assert "TOKEN_BETA_4422" in doc_xml
    assert "dup-proof.png" in doc_xml
    assert len(media_files) == 1

    # 8) Human ignores canonical f1 -> duplicate f2 automatically unfolds (never vanishes!).
    assert librarian_client.patch(
        f"/api/vulnerabilities/{pid}:{f1}/status",
        json={"status": "ignored"},
    ).status_code == 200
    after_ignore = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    assert {v["finding_id"] for v in after_ignore} == {f2, f3, f4}


def test_librarian_empty_project_and_graceful_auto_curate_fallback(
    librarian_client: TestClient,
) -> None:
    proj = librarian_client.post(
        "/projects",
        json={"title": "Empty & Fallback", "origin": "https://empty.example.test/", "goal": "Test fallback"},
    ).json()
    pid = proj["project"]["id"]

    # Empty project short-circuits cleanly even with no LLM configured.
    empty_res = librarian_client.post(f"/api/projects/{pid}/curate")
    assert empty_res.status_code == 200
    assert empty_res.json()["total_findings"] == 0
    assert empty_res.json()["cached"] is True

    # Add 1 finding; with no LLM configured, explicit POST /curate returns 503,
    # while GET /report?auto_curate=true gracefully falls back to raw Markdown (200).
    _seed_finding(
        librarian_client,
        pid,
        worker="worker-1",
        title="Open admin endpoint",
        severity="high",
        location="/admin",
        description="Accessible without auth.",
        verification="confirmed",
        verification_detail="GET /admin -> 200",
        artifact_text="HTTP 200 Admin UI",
    )
    unconfigured = librarian_client.post(f"/api/projects/{pid}/curate")
    assert unconfigured.status_code == 503

    report = librarian_client.get(f"/projects/{pid}/report?auto_curate=true")
    assert report.status_code == 200
    assert "Open admin endpoint" in report.text


def test_librarian_audit_regressions_prose_json_concurrency_description_only_and_hygiene(
    librarian_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Hygiene #2: Nonexistent project returns 404 without leaking an entry in _PROJECT_LOCKS.
    bogus_pid = "proj_nonexistent_lock_guard_999"
    assert bogus_pid not in librarian._PROJECT_LOCKS
    assert librarian_client.post(f"/api/projects/{bogus_pid}/curate").status_code == 404
    assert bogus_pid not in librarian._PROJECT_LOCKS

    # Bug #1 unit check: unfenced JSON with leading AND trailing prose parses outer dict cleanly.
    prose_wrapped = (
        "<think>Comparing clusters...</think>\n"
        "Here is the curated result:\n"
        '{"items": [{"finding_id": "v001", "canonical_finding_id": null, "evidence_status": "verified", "rationale": "ok"}]}\n'
        "Let me know if you need more detail."
    )
    parsed_items = reporting._parse_model_report_json(prose_wrapped, preferred_keys=("items",))
    assert isinstance(parsed_items.get("items"), list)
    assert parsed_items["items"][0]["finding_id"] == "v001"
    # Even without preferred_keys, widest outer dict wins over inner dict.
    parsed_widest = reporting._parse_model_report_json(prose_wrapped, preferred_keys=())
    assert isinstance(parsed_widest.get("items"), list)

    # Seed project with 3 findings: f1 (canonical), f2 (second canonical candidate),
    # f3 (description-only duplicate with empty verification_detail).
    proj = librarian_client.post(
        "/projects",
        json={"title": "Regression Suite", "origin": "https://reg.example.test/", "goal": "Audit"},
    ).json()
    pid = proj["project"]["id"]

    s1 = _seed_finding(
        librarian_client,
        pid,
        worker="w1",
        title="SQLi on /items id param",
        severity="high",
        location="/items?id=",
        description="Primary proof PRIMARY_SIG_1111.",
        verification="confirmed",
        verification_detail="id=1' -> PRIMARY_SIG_1111",
        artifact_text="ART_1",
    )
    s2 = _seed_finding(
        librarian_client,
        pid,
        worker="w2",
        title="SQLi on /items id param (union)",
        severity="critical",
        location="/items?id=",
        description="Secondary union proof UNION_SIG_2222.",
        verification="confirmed",
        verification_detail="id=1 UNION SELECT -> UNION_SIG_2222",
        artifact_text="ART_2",
    )
    s3 = _seed_finding(
        librarian_client,
        pid,
        worker="w3",
        title="Duplicate SQLi observation on /items",
        severity="high",
        location="/items?id=",
        description="Description-only verbatim corroboration DESC_ONLY_SECRET_7733.",
        verification="confirmed",
        verification_detail="",
        artifact_text="ART_3",
    )
    f1, f2, f3 = s1["finding"]["id"], s2["finding"]["id"], s3["finding"]["id"]

    monkeypatch.setenv("CAIRN_REPORT_MODEL", "fake-librarian-model")
    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "https://llm.invalid/v1")
    monkeypatch.setenv("CAIRN_REPORT_API_KEY", "sk-test-librarian")

    # Bug #1 E2E + Hygiene #1 (multiline rationale) + Bug #3 (description-only duplicate):
    def invoke_prose_and_desc_only(config, system_prompt, user_prompt):
        return (
            "Sure! Here is your curated JSON:\n"
            + json.dumps({
                "items": [
                    {
                        "finding_id": f1,
                        "canonical_finding_id": None,
                        "evidence_status": "verified",
                        "rationale": "Direct SQL error\n- second line\r\n  confirmed",
                    },
                    {
                        "finding_id": f2,
                        "canonical_finding_id": None,
                        "evidence_status": "verified",
                        "rationale": "Distinct union exploit",
                    },
                    {
                        "finding_id": f3,
                        "canonical_finding_id": f1,
                        "evidence_status": "verified",
                        "rationale": "Same /items id root cause",
                    },
                ]
            })
            + "\nAll findings accounted for."
        )

    monkeypatch.setattr(reporting, "_invoke_model_provider", invoke_prose_and_desc_only)
    cur1 = librarian_client.post(f"/api/projects/{pid}/curate")
    assert cur1.status_code == 200
    item_f1 = next(x for x in cur1.json()["items"] if x["finding_id"] == f1)
    assert "\n" not in item_f1["rationale"]
    assert "\r" not in item_f1["rationale"]
    assert item_f1["rationale"] == "Direct SQL error - second line confirmed"

    # Bug #3: description-only duplicate text appears verbatim in list highlights, MD report, MD export, and DOCX!
    vulns = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    v1 = next(v for v in vulns if v["finding_id"] == f1)
    assert any("DESC_ONLY_SECRET_7733" in h for h in v1["evidence"])

    md_proj = librarian_client.get(f"/projects/{pid}/report").text
    assert "DESC_ONLY_SECRET_7733" in md_proj

    md_exp = librarian_client.get(f"/api/vulnerabilities/export?format=md&project_id={pid}&status=confirmed").text
    assert "DESC_ONLY_SECRET_7733" in md_exp

    tpl = librarian_client.post(
        "/api/report-templates",
        json={
            "name": "Regression DOCX",
            "filename": "reg.docx",
            "content_base64": base64.b64encode(_minimal_docx_bytes()).decode("ascii"),
        },
    ).json()
    docx_res = librarian_client.get(f"/api/report-templates/{tpl['id']}/export?project_id={pid}")
    assert docx_res.status_code == 200
    with zipfile.ZipFile(io.BytesIO(docx_res.content), "r") as zf:
        doc_xml = zf.read("word/document.xml").decode("utf-8")
    assert "Corroborating Evidence" in doc_xml
    assert "DESC_ONLY_SECRET_7733" in doc_xml

    # Hygiene #4: changing a folded duplicate's description updates canonical evidence_fingerprint.
    with db.get_conn() as conn:
        fp_before = reporting.load_finding_context(conn, pid, f1)["evidence_fingerprint"]
        conn.execute(
            "UPDATE findings SET description=? WHERE project_id=? AND id=?",
            ("Updated duplicate description DESC_UPDATED_8844.", pid, f3),
        )
        fp_after = reporting.load_finding_context(conn, pid, f1)["evidence_fingerprint"]
    assert fp_before != fp_after

    # Hygiene #3: 404 report template export with auto_curate=true must NOT invoke Librarian LLM.
    auto_curate_called = {"count": 0}
    orig_auto = librarian.try_auto_curate_project

    def spy_auto(*args, **kwargs):
        auto_curate_called["count"] += 1
        return orig_auto(*args, **kwargs)

    monkeypatch.setattr(librarian, "try_auto_curate_project", spy_auto)
    missing_tpl_res = librarian_client.get(
        f"/api/report-templates/tpl_does_not_exist/export?project_id={pid}&auto_curate=true"
    )
    assert missing_tpl_res.status_code == 404
    assert auto_curate_called["count"] == 0

    # Bug #2 (write-side): concurrent unignore during LLM flight must NOT leave a 2-hop chain hiding f3.
    # Currently f3 -> f1 is stored in finding_curations. Ignore f3 before second curate.
    assert librarian_client.patch(
        f"/api/vulnerabilities/{pid}:{f3}/status", json={"status": "ignored"}
    ).status_code == 200

    def invoke_with_concurrent_unignore(config, system_prompt, user_prompt):
        # While LLM is in flight evaluating only {f1, f2}, user unignores f3!
        with db.get_conn() as conn:
            conn.execute(
                "UPDATE findings SET review_status='confirmed' WHERE project_id=? AND id=?",
                (pid, f3),
            )
        # LLM folds f1 -> f2; without full snapshot replace, stale f3 -> f1 would form f3 -> f1 -> f2!
        return json.dumps({
            "items": [
                {"finding_id": f1, "canonical_finding_id": f2, "evidence_status": "verified", "rationale": "folded"},
                {"finding_id": f2, "canonical_finding_id": None, "evidence_status": "verified", "rationale": "canon"},
            ]
        })

    monkeypatch.setattr(reporting, "_invoke_model_provider", invoke_with_concurrent_unignore)
    cur2 = librarian_client.post(f"/api/projects/{pid}/curate?force=true")
    assert cur2.status_code == 200
    after_race = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    # f2 (canonical) and f3 (concurrently unignored, uncurated) MUST BOTH be visible (f3 never vanishes!).
    assert {v["finding_id"] for v in after_race} == {f2, f3}

    # Bug #2 (read-side defense-in-depth): even if DB is manually corrupted with 2-hop chain or 2-cycle,
    # get_effective_canonical_id and curated listings never hide active findings.
    with db.get_conn() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO finding_curations("
            "project_id, finding_id, canonical_finding_id, evidence_status, rationale, model, findings_fingerprint, updated_at"
            ") VALUES(?,?,?,?,?,?,?,?)",
            (pid, f3, f1, "verified", "manual 2-hop", "manual", "fp", "2026-01-01T00:00:00Z"),
        )
        assert reporting.get_effective_canonical_id(conn, pid, f3) is None
        assert reporting.get_effective_canonical_id(conn, pid, f1) == f2
    curated_2hop = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    assert {v["finding_id"] for v in curated_2hop} == {f2, f3}

    # Corrupted 2-cycle f1 <-> f2: neither vanishes and neither absorbs the other.
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE finding_curations SET canonical_finding_id=? WHERE project_id=? AND finding_id=?",
            (f1, pid, f2),
        )
        assert reporting.get_effective_canonical_id(conn, pid, f1) is None
        assert reporting.get_effective_canonical_id(conn, pid, f2) is None
        ctx_f1 = reporting.load_finding_context(conn, pid, f1)
        assert ctx_f1["consolidated_duplicates"] == []
    curated_cycle = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed").json()
    assert {v["finding_id"] for v in curated_cycle} == {f1, f2, f3}


def test_librarian_lossless_both_fields_and_empty_items_fail_closed(
    librarian_client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = librarian_client.post(
        "/projects",
        json={"title": "Round 2 Regressions", "origin": "https://r2.example.test/", "goal": "Audit"},
    ).json()
    pid = proj["project"]["id"]

    s1 = _seed_finding(
        librarian_client,
        pid,
        worker="w1",
        title="SQLi on /search",
        severity="high",
        location="/search?q=",
        description="Primary SQLi summary.",
        verification="confirmed",
        verification_detail="q=1' -> SQL error",
        artifact_text="ART_A",
    )
    # Duplicate with DISTINCT non-empty verification_detail AND DISTINCT multi-line description!
    s2 = _seed_finding(
        librarian_client,
        pid,
        worker="w2",
        title="Duplicate SQLi on /search",
        severity="high",
        location="/search?q=",
        description="Extracted admin:S3cr3tP@ss99\nFLAG{only_in_desc_42}",
        verification="confirmed",
        verification_detail="q=1/0 -> HTTP 500",
        artifact_text="ART_B",
    )
    f1, f2 = s1["finding"]["id"], s2["finding"]["id"]

    monkeypatch.setenv("CAIRN_REPORT_MODEL", "fake-librarian-model")
    monkeypatch.setenv("CAIRN_REPORT_BASE_URL", "https://llm.invalid/v1")
    monkeypatch.setenv("CAIRN_REPORT_API_KEY", "sk-test-librarian")

    # 1) Empty items list or all-mismatched IDs must fail closed with 502 and NEVER poison cache!
    for bad_payload in (
        {"items": []},
        {"items": [{"finding_id": "wrong_id_1", "canonical_finding_id": None, "evidence_status": "verified", "rationale": "oops"}]},
    ):
        monkeypatch.setattr(reporting, "_invoke_model_provider", lambda _c, _s, _u, p=bad_payload: json.dumps(p))
        bad_res = librarian_client.post(f"/api/projects/{pid}/curate")
        assert bad_res.status_code == 502
        with db.get_conn() as conn:
            assert reporting.load_project_curations(conn, pid) == {}
        # Opt-in auto_curate falls back cleanly to 200 without poisoning finding_curations.
        fallback_rep = librarian_client.get(f"/projects/{pid}/report?auto_curate=true")
        assert fallback_rep.status_code == 200
        with db.get_conn() as conn:
            assert reporting.load_project_curations(conn, pid) == {}

    # 2) Valid curation folding f2 -> f1 must preserve BOTH verification_detail AND description verbatim!
    monkeypatch.setattr(
        reporting,
        "_invoke_model_provider",
        lambda _c, _s, _u: json.dumps({
            "items": [
                {"finding_id": f1, "canonical_finding_id": None, "evidence_status": "verified", "rationale": "Primary"},
                {"finding_id": f2, "canonical_finding_id": f1, "evidence_status": "verified", "rationale": "Same /search q SQLi"},
            ]
        }),
    )
    ok_res = librarian_client.post(f"/api/projects/{pid}/curate")
    assert ok_res.status_code == 200

    # Small limit=1 still returns canonical f1 even though newer f2 is a folded duplicate.
    vulns_lim1 = librarian_client.get(f"/api/vulnerabilities?project_id={pid}&status=confirmed&limit=1").json()
    assert [v["finding_id"] for v in vulns_lim1] == [f1]
    assert any(
        "q=1/0 -> HTTP 500" in h and "admin:S3cr3tP@ss99" in h and "FLAG{only_in_desc_42}" in h and "\n" not in h
        for h in vulns_lim1[0]["evidence"]
    )

    md_proj = librarian_client.get(f"/projects/{pid}/report").text
    assert "q=1/0 -> HTTP 500" in md_proj
    assert "admin:S3cr3tP@ss99" in md_proj
    assert "FLAG{only_in_desc_42}" in md_proj

    md_exp = librarian_client.get(f"/api/vulnerabilities/export?format=md&project_id={pid}&status=confirmed").text
    assert "q=1/0 -> HTTP 500" in md_exp
    assert "admin:S3cr3tP@ss99" in md_exp
    assert "FLAG{only_in_desc_42}" in md_exp

    tpl = librarian_client.post(
        "/api/report-templates",
        json={
            "name": "R2 DOCX",
            "filename": "r2.docx",
            "content_base64": base64.b64encode(_minimal_docx_bytes()).decode("ascii"),
        },
    ).json()
    docx_res = librarian_client.get(f"/api/report-templates/{tpl['id']}/export?project_id={pid}")
    assert docx_res.status_code == 200
    with zipfile.ZipFile(io.BytesIO(docx_res.content), "r") as zf:
        doc_xml = zf.read("word/document.xml").decode("utf-8")
    assert "q=1/0 -&gt; HTTP 500" in doc_xml or "q=1/0 -> HTTP 500" in doc_xml
    assert "admin:S3cr3tP@ss99" in doc_xml
    assert "FLAG{only_in_desc_42}" in doc_xml


def test_librarian_prompt_budget_scales_for_large_projects_without_dropping_findings() -> None:
    project = {"id": "proj_big", "title": "Large Pentest", "mode": "pentest"}

    def _make_cards(n: int) -> list[dict]:
        return [
            {
                "finding_id": f"v{i:03d}",
                "kind": "security_vulnerability",
                "severity": "high",
                "title": f"Finding title {i}",
                "location": f"https://target.example/api/v1/resource/{i}",
                "verification": "confirmed",
                "verification_detail": f"PROOF_{i}_" + ("A" * 1100),
                "description": f"DESC_{i}_" + ("B" * 1100),
                "fact_id": f"f{i:03d}",
                "fact_kind": "observation",
                "fact_test_result": "supported",
                "fact_excerpt": f"FACT_{i}_" + ("C" * 1100),
                "capabilities": [{"type": "exploit", "scope": f"host:{i}"}],
                "artifact_excerpts": [
                    {"id": f"art_{i}_1", "sha256": "deadbeef1234", "excerpt": "X" * 750},
                    {"id": f"art_{i}_2", "sha256": "cafebabe5678", "excerpt": "Y" * 750},
                    {"id": f"art_{i}_3", "sha256": "feedface9012", "excerpt": "Z" * 750},
                ],
                "_finding": {},
                "_fact": {},
            }
            for i in range(1, n + 1)
        ]

    # Small project (5 findings): retains rich detail and up to 2 artifact excerpts.
    small_prompt = librarian._build_user_prompt(project, _make_cards(5))
    assert "art_1_1" in small_prompt and "art_1_2" in small_prompt
    assert "art_1_3" not in small_prompt
    assert "FACT_1_" in small_prompt

    # Medium-large project (40 findings): stays compact (<= 55K chars) with all IDs + proofs preserved.
    medium_prompt = librarian._build_user_prompt(project, _make_cards(40))
    assert len(medium_prompt) <= 55_000
    for i in range(1, 41):
        assert f'"finding_id":"v{i:03d}"' in medium_prompt
        assert f"PROOF_{i}_" in medium_prompt
        assert f"DESC_{i}_" in medium_prompt
    assert "art_1_1" in medium_prompt and "art_1_2" not in medium_prompt

    # Very large project (100 findings): drops fact/artifact bloat while keeping all 100 IDs + proofs.
    huge_prompt = librarian._build_user_prompt(project, _make_cards(100))
    assert len(huge_prompt) <= 70_000
    assert "artifact_excerpts" not in huge_prompt
    assert "fact_excerpt" not in huge_prompt
    for i in range(1, 101):
        assert f'"finding_id":"v{i:03d}"' in huge_prompt
        assert f"PROOF_{i}_" in huge_prompt

    # Even with Korean/Portuguese project and finding titles, Librarian enforces English rationale.
    non_en_project = {"id": "proj_ko", "title": "한국어 웹 모의해킹 프로젝트", "mode": "pentest"}
    non_en_cards = _make_cards(2)
    non_en_cards[0]["title"] = "인증 우회 취약점 발견"
    non_en_cards[1]["title"] = "Vulnerabilidad de inyección SQL en el panel"
    non_en_prompt = librarian._build_user_prompt(non_en_project, non_en_cards)
    assert '"rationale_language":"English (keep technical terms and raw artifacts verbatim)"' in non_en_prompt
    assert "Korean" not in non_en_prompt
    assert "strictly in English" in librarian._LIBRARIAN_SYSTEM_PROMPT
