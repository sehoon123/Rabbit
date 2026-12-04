"""In-process Decision capacity holds; no worker or lifecycle service is started."""

from contextlib import contextmanager
import json

from fastapi import HTTPException
import pytest

from cairn.context_capacity import (
    FINDING_COHORT_DECISION_CONTEXT_POLICY,
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
)
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import SELECTED_DECISION_CONTEXT_POLICY, DecisionContextBudgetError
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.server import automation, db, evidence, project_review_admission
from cairn.server.models import Fact

from test_decision_automation import _apply
from test_evidence_conditions import _advance, _bind
from test_execution_reconciliation import _operator_client
from test_project_review_admission import (
    _authority, _claim, _enrolled, _identity, _ledger, _project, _release, client, clock,
)


def _capacity_denial(response, *, persisted=True):
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "PROJECT_REVIEW_REQUIRED"
    assert detail["retryable"] is False and detail["hold_persisted"] is persisted
    if persisted:
        assert detail["reason"] == "context_capacity_exhausted"
        return detail["capacity"]
    assert detail["reason"] in ("capacity_basis_unverified", "storage_unavailable")
    assert "capacity" not in detail
    return detail


def _saved_capacity(project_id):
    with db.get_conn() as conn:
        return conn.execute(
            "SELECT h.review_revision, h.project_epoch, h.event_seq, r.details_json FROM project_review_holds h "
            "JOIN project_review_records r USING (project_id, review_revision) "
            "WHERE h.reason = 'context_capacity_exhausted' AND h.project_id = ?", (project_id,),
        ).fetchone()


def _seed_steps(project_id, count):
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO steps (id, project_id, description, creator, created_at) VALUES (?, ?, ?, 'fixture', ?) ",
            ((f"s-existing-{i:03d}", project_id, f"Existing fixture {i}: " + "x" * 500, "2026-01-01T00:00:00Z")
             for i in range(count)),
        )


def _step_delta(count):
    return {"steps": [{"client_key": f"fixture-{i}", "description": f"Local review {i}: " + "x" * 470,
                       "from": ["origin"]} for i in range(count)]}


def test_snapshot_freeze_capacity_holds_after_exact_8_mib_boundary(client, clock):
    project_id = _enrolled(client)
    with db.get_conn() as conn:
        conn.execute("UPDATE facts SET description = '' WHERE project_id = ? AND id = 'origin'", (project_id,))
        project = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        small, _, _ = automation.build_decision_snapshot(conn, project)
        limit = 8 * 1024 * 1024
        pad = "x" * (limit - len(small))
        conn.execute("UPDATE facts SET description = ? WHERE project_id = ? AND id = 'origin'", (pad, project_id))
        exact, _, _ = automation.build_decision_snapshot(conn, project)
        assert len(exact) == limit
        conn.execute("UPDATE facts SET description = ? WHERE project_id = ? AND id = 'origin'", (pad + "x", project_id))
    before = _authority(project_id)
    basis = _capacity_denial(_claim(client, project_id, "too-large"))
    assert (basis["source"], basis["component"], basis["unit"], basis["observed_value"], basis["limit"]) == (
        "freeze", "snapshot_bytes", "utf8_bytes", limit + 1, limit,
    )
    assert not basis["is_lower_bound"] and len(basis["snapshot_sha256"]) == 64 and basis["execution_id"] is None
    saved = tuple(_saved_capacity(project_id))  # independent committed read immediately after denial
    assert json.loads(saved[-1])["capacity"] == basis
    assert _authority(project_id) == before
    with db.get_conn() as conn:
        conn.execute("UPDATE facts SET description = 'short' WHERE project_id = ? AND id = 'origin'", (project_id,))
    denial = _claim(client, project_id, "fresh-after-input-edit")
    assert denial.json()["detail"]["hold_persisted"] is True
    assert tuple(_saved_capacity(project_id)) == saved
    assert _ledger(project_id).fresh_claims_since_coverage == 0


def _enable_evidence(operator, project_id):
    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (id, project_id, description) VALUES ('f1', ?, 'Evidence fixture')", (project_id,))
    response = _bind(operator, project=project_id)
    assert response.status_code == 200, response.text
    return response.json()["condition_ref"]["scope_id"]


def test_enabled_evidence_projection_entry_limit_records_before_denying_claim(client, clock):
    project_id = _enrolled(client)
    with _operator_client() as operator:
        _enable_evidence(operator, project_id)
        with db.get_conn() as conn:
            conn.executemany("INSERT INTO facts (id, project_id, description) VALUES (?, ?, 'Inert observation')",
                             ((f"bulk-{i:05d}", project_id) for i in range(8190)))
        before = _authority(project_id)
        basis = _capacity_denial(_claim(client, project_id, "evidence-too-large"))
        assert (basis["source"], basis["component"], basis["unit"], basis["observed_value"], basis["limit"]) == (
            "freeze", "evidence_entries", "entries", 8193, 8192,
        )
        assert basis["item_count"] == 8193 and not basis["is_lower_bound"] and basis["snapshot_sha256"] is None
        assert _authority(project_id) == before
        result = operator.get(f"/projects/{project_id}/review/v1")
        assert result.status_code == 200, result.text
        [hold] = result.json()["holds"]
        assert hold["reason"] == "context_capacity_exhausted" and hold["basis"]["capacity"] == basis


@pytest.mark.parametrize(("count", "component", "unit", "limit", "observed"), [
    (255, "evidence_path_ids", "path_ids", 32_768, 32_896),
    (4096, "evidence_review_entries", "entries", 4096, 4097),
])
def test_enabled_evidence_review_and_path_limits_stay_distinct(client, clock, count, component, unit, limit, observed):
    project_id = _enrolled(client)
    with _operator_client() as operator:
        scope = _enable_evidence(operator, project_id)
        advanced = _advance(operator, scope, 1, project=project_id)
        assert advanced.status_code == 200, advanced.text
    facts = [Fact(id="f1", description="Seed observation")]
    for i in range(count):
        facts.append(Fact(id=f"chain-{i}", description="Derived review", kind="inference", source_fact_ids=[facts[-1].id]))
    with db.get_conn() as conn, pytest.raises(project_review_admission.ProjectionCapacityError) as caught:
        evidence.build_evidence_view(conn, project_id, facts=facts, steps=[])
    measurement = caught.value.measurement
    assert (measurement.component, measurement.unit, measurement.limit, measurement.observed_value) == (
        component, unit, limit, observed,
    )
    assert measurement.item_count == count + 1 and not measurement.is_lower_bound
    assert _saved_capacity(project_id) is None  # A projection/read is not an admission write.


def test_uncommitted_capacity_hold_is_not_claimed_persisted(client, clock, monkeypatch):
    project_id = _enrolled(client)
    with db.get_conn() as conn:
        conn.execute("CREATE TRIGGER fail_capacity_hold BEFORE INSERT ON project_review_holds BEGIN SELECT RAISE(IGNORE); END")
    monkeypatch.setattr(automation, "_MAX_SNAPSHOT_BYTES", 1)
    before = _authority(project_id)
    denial = _capacity_denial(_claim(client, project_id, "failed-hold"), persisted=False)
    assert denial["reason"] == "storage_unavailable"
    assert _authority(project_id) == before and _saved_capacity(project_id) is None
    assert _ledger(project_id).review_revision == 0


@pytest.mark.parametrize("interleave", [False, True])
def test_staged_selected_context_refusal_rolls_back_before_independent_basis_revalidation(client, clock, monkeypatch, interleave):
    project_id = _enrolled(client)
    _seed_steps(project_id, 10)
    claim = _claim(client, project_id, "before-stage")
    assert claim.status_code == 200, claim.text
    before = _authority(project_id)
    original_conn = project_review_admission.get_conn
    connections = []

    @contextmanager
    def count_transactions():
        with original_conn() as conn:
            connections.append(conn)
            if len(connections) == 2:
                assert _authority(project_id) == before
                if interleave:
                    with original_conn() as other:
                        # Title changes the measured input without advancing any graph counter.
                        other.execute("UPDATE projects SET title = 'Intervening edit' WHERE id = ?", (project_id,))
            yield conn

    monkeypatch.setattr(project_review_admission, "get_conn", count_transactions)
    response = _apply(client, project_id, claim, _step_delta(64))
    assert len(connections) == 2 and connections[0] is not connections[1]
    if interleave:
        _capacity_denial(response, persisted=False)
        assert _saved_capacity(project_id) is None
        assert {k: v for k, v in _authority(project_id).items() if k != "projects"} == {
            k: v for k, v in before.items() if k != "projects"
        }
    else:
        basis = _capacity_denial(response)
        assert (basis["source"], basis["component"], basis["item_count"], basis["limit"]) == (
            "prospective_apply", "open_steps", 74, 32_768,
        )
        assert basis["observed_value"] > basis["limit"] and not basis["is_lower_bound"]
        assert basis["input_snapshot_sha256"] == claim.headers["X-Rabbit-Snapshot-SHA256"]
        assert basis["snapshot_sha256"] != basis["input_snapshot_sha256"] and len(basis["apply_request_sha256"]) == 64
        saved = tuple(_saved_capacity(project_id))
        assert saved[:3] == (2, 0, int(claim.headers["X-Rabbit-Event-Seq"]))
        assert json.loads(saved[-1])["capacity"] == basis
        assert _authority(project_id) == before
        assert _apply(client, project_id, claim, _step_delta(64)).json()["detail"]["hold_persisted"] is True
        assert tuple(_saved_capacity(project_id)) == saved


def test_staged_snapshot_guard_also_rolls_back_as_prospective_capacity(client, clock, monkeypatch):
    project_id = _enrolled(client)
    claim = _claim(client, project_id, "before-stage")
    before = _authority(project_id)
    measure = automation.build_decision_snapshot

    def restrict_only_staging(conn, project, **kwargs):
        if conn.execute("SELECT COUNT(*) FROM steps WHERE project_id = ?", (project_id,)).fetchone()[0]:
            with monkeypatch.context() as patch:
                patch.setattr(automation, "_MAX_SNAPSHOT_BYTES", 1)
                return measure(conn, project, **kwargs)
        return measure(conn, project, **kwargs)

    monkeypatch.setattr(automation, "build_decision_snapshot", restrict_only_staging)
    basis = _capacity_denial(_apply(client, project_id, claim, _step_delta(1)))
    assert basis["component"] == "snapshot_bytes" and basis["source"] == "prospective_apply"
    assert _authority(project_id) == before and _saved_capacity(project_id) is not None


def test_ungoverned_apply_does_not_measure_or_refuse_staged_selected_context(client, monkeypatch):
    project_id = _project(client)
    _seed_steps(project_id, 10)
    claim = _claim(client, project_id, "legacy-claim")

    def unexpected(*_args, **_kwargs):
        pytest.fail("ungoverned Apply must not check the selected context prefix")

    monkeypatch.setattr(automation, "measure_selected_decision_required_prefix", unexpected)
    commit = _apply(client, project_id, claim, _step_delta(64))
    assert commit.status_code == 200, commit.text
    assert len(commit.json()["created_steps"]) == 64
    assert _apply(client, project_id, claim, _step_delta(64)).content == commit.content
    assert _saved_capacity(project_id) is None


@pytest.mark.parametrize("size", [26_213, 26_214])
def test_staged_warning_uses_exact_required_bytes_and_counts_but_does_not_hold(client, clock, monkeypatch, caplog, size):
    project_id = _enrolled(client)
    claim = _claim(client, project_id, "warning-claim")
    original = automation.measure_selected_decision_required_prefix
    base_sizes = []

    def measure_and_abort(snapshot):
        base_sizes.append(original(snapshot).utf8_bytes)
        raise HTTPException(409, "Calibration only, roll back")

    with monkeypatch.context() as patch:
        patch.setattr(automation, "measure_selected_decision_required_prefix", measure_and_abort)
        assert _apply(client, project_id, claim, _step_delta(1)).status_code == 409
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET title = title || ? WHERE id = ?", ("x" * (size - base_sizes[0]), project_id))
    applied = _apply(client, project_id, claim, _step_delta(1))
    assert applied.status_code == 200, applied.text
    warnings = [entry.message for entry in caplog.records if "Decision context capacity warning" in entry.message]
    if size == 26_214:
        [warning] = warnings
        assert "required_utf8_bytes=26214" in warning and "'open_steps': 1" in warning
        assert "'global_progress_overview': 1" in warning and "'unresolved_failures': 0" in warning
    else:
        assert warnings == []
    assert _saved_capacity(project_id) is None and _ledger(project_id).state == "observed"


def _make_report(client, project_id, claim, *, policy=SELECTED_DECISION_CONTEXT_POLICY):
    identity = DecisionIdentity.from_headers(claim.headers)
    path = f"/projects/{project_id}/decisions/{identity.execution_id}"
    response = client.get(path + "/snapshot", headers=identity.request_headers())
    assert response.status_code == 200, response.text
    with pytest.raises(DecisionContextBudgetError) as caught:
        derive_decision_context_pin(response.content, identity, project_id=project_id,
                                    project_created_at=claim.json()["created_at"], policy=policy)
    return path + "/capacity-report", identity.request_headers(), {
        "snapshot_sha256": identity.snapshot_sha256, "measurement": caught.value.measurement.model_dump(mode="json"),
    }


@pytest.mark.parametrize("policy", [
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY, RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_DECISION_CONTEXT_POLICY, SELECTED_DECISION_CONTEXT_POLICY,
], ids=["v4", "v6", "v7", "v8"])
def test_current_dispatcher_report_reproduces_capacity_on_stored_snapshot_only(client, clock, monkeypatch, policy):
    project_id = _enrolled(client)
    _seed_steps(project_id, 65)
    claim = _claim(client, project_id, "report-claim")
    assert claim.status_code == 200, claim.text
    path, headers, report = _make_report(client, project_id, claim, policy=policy)
    heartbeat = client.post(path.replace("capacity-report", "heartbeat"), headers=_identity(claim, "report-heartbeat"),
                            json={"worker": "inert-decider"})
    assert heartbeat.status_code == 200, heartbeat.text
    before = _authority(project_id)

    def unexpected(*_args, **_kwargs):
        pytest.fail("capacity report must not freeze the live graph")

    monkeypatch.setattr(automation, "build_decision_snapshot", unexpected)
    basis = _capacity_denial(client.post(path, headers=headers, json=report))
    assert (basis["source"], basis["policy"], basis["component"]) == ("dispatcher", policy, "open_steps")
    assert basis["snapshot_sha256"] == basis["input_snapshot_sha256"] == report["snapshot_sha256"]
    assert basis["execution_id"] == claim.headers["X-Rabbit-Execution-Id"]
    assert _authority(project_id) == before
    saved = tuple(_saved_capacity(project_id))
    assert _capacity_denial(client.post(path, headers=headers, json=report)) == basis
    assert tuple(_saved_capacity(project_id)) == saved
    with _operator_client() as operator:
        assert operator.post(path, headers=headers, json=report).status_code == 403
        result = operator.get(f"/projects/{project_id}/review/v1")
        assert result.json()["holds"][0]["basis"]["capacity"] == basis
    assert _release(client, project_id, claim, "release-after-report").status_code == 200
    _capacity_denial(client.post(path, headers=headers, json=report), persisted=False)
    assert tuple(_saved_capacity(project_id)) == saved


@pytest.mark.parametrize("invalid", ["generation", "digest", "policy", "size", "title", "snapshot", "oversized", "duplicate"])
def test_dispatcher_report_invalid_or_stale_basis_fails_closed_without_hold(client, clock, invalid):
    project_id = _enrolled(client)
    _seed_steps(project_id, 65)
    claim = _claim(client, project_id, "report-claim")
    assert claim.status_code == 200, claim.text
    path, headers, report = _make_report(client, project_id, claim)
    if invalid == "generation":
        headers["X-Rabbit-Generation"] = "2"
    elif invalid == "digest":
        report["snapshot_sha256"] = "0" * 64
    elif invalid == "policy":
        report["measurement"]["policy"] = "rabbit:decision-context:selected-v3"
    elif invalid == "size":
        report["measurement"]["observed_value"] += 1
    elif invalid == "title":
        assert client.put(f"/projects/{project_id}/title", json={"title": "Edited"}).status_code == 200
    elif invalid == "snapshot":
        with db.get_conn() as conn:
            conn.execute("UPDATE executions SET input_snapshot_json = '{}' WHERE project_id = ?", (project_id,))
    content = json.dumps(report)
    if invalid == "oversized":
        content += ' ' * 1024
    elif invalid == "duplicate":
        content = '{"snapshot_sha256": "ignored",' + content[1:]
    before = _authority(project_id)
    _capacity_denial(client.post(path, headers=headers, content=content), persisted=False)
    assert _authority(project_id) == before and _saved_capacity(project_id) is None


def test_untyped_projection_error_cannot_create_capacity_hold(client, clock, monkeypatch):
    project_id = _enrolled(client)

    def legacy_diagnostic(*_args, **_kwargs):
        raise HTTPException(413, "Project snapshot exceeds 8 MiB")

    monkeypatch.setattr(automation, "build_decision_snapshot", legacy_diagnostic)
    response = _claim(client, project_id, "untyped")
    assert response.status_code == 413 and response.json()["detail"] == "Project snapshot exceeds 8 MiB"
    assert _saved_capacity(project_id) is None and _ledger(project_id).state == "observed"
