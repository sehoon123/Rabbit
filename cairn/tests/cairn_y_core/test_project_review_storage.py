from contextlib import closing
import hashlib
import json
import sqlite3

import pytest

from cairn.server import db, project_review_admission as admission
from cairn.server.project_review import ReconciliationBasis, ReviewStateError, record_review_hold
from cairn.server.project_review_storage import (
    STORAGE_MEASUREMENT_SEAM,
    STORAGE_POLICY_ENV,
    RetainedStoragePolicy,
    StorageHoldBasis,
    measure_retained_storage,
)
from test_execution_reconciliation import _operator_client
from test_project_review_admission import (
    _BEFORE, _START, _STEP_BODY, _authority, _claim, _enroll, _ledger, _project, _step,
    client, clock,
)


def _instance(conn, project_id):
    return conn.execute("SELECT created_at FROM projects WHERE id = ?", (project_id,)).fetchone()[0]


def _snapshot(conn, project_id, text):
    conn.execute(
        "INSERT INTO executions (execution_id, project_id, kind, worker, owner_actor, project_epoch, generation, "
        "status, input_snapshot_json, input_snapshot_sha256) VALUES (?, ?, 'decide', 'fixture', 'fixture', 0, 1, "
        "'succeeded', ?, ?)", (f"fixture-{project_id}-{len(text)}", project_id, text, hashlib.sha256(text.encode()).hexdigest()),
    )


def _artifact(conn, project_id, content):
    conn.execute(
        "INSERT INTO artifacts (artifact_id, project_id, kind, media_type, byte_length, sha256, content, redaction, "
        "created_at) VALUES (?, ?, 'diagnostic', 'application/octet-stream', ?, ?, ?, 'none', ?)",
        (f"artifact-{project_id}-{len(content)}", project_id, len(content), hashlib.sha256(content).hexdigest(), content, _START),
    )


def _policy(tmp_path, monkeypatch, **contents):
    path = tmp_path / "storage-policy.json"
    path.write_text(json.dumps(contents), encoding="utf-8")
    monkeypatch.setenv(STORAGE_POLICY_ENV, str(path))


def test_measure_retained_storage_counts_known_component_bytes_and_never_writes(client, tmp_path):
    project_id, other = _project(client), _project(client, "other")
    snapshot, artifact = '{"example":"é💾"}', b"\x00\x01inert"
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        instance = _instance(conn, project_id)
        _snapshot(conn, project_id, snapshot)
        _artifact(conn, project_id, artifact)
        _snapshot(conn, other, snapshot * 2)
        _artifact(conn, other, artifact * 2)
    roots = {name: tmp_path / name for name in ("decide", "execute", "evidence", "staging")}
    for root in roots.values():
        root.mkdir()
    expected_journals = expected_graphs = 0
    for index, filename in enumerate(("a" * 64 + ".json", "archived-" + "b" * 32 + ".json")):
        decision = json.dumps({"project_id": project_id, "project_instance": [instance], "snapshot_json": snapshot},
                              ensure_ascii=False, separators=(",", ":")).encode()
        (roots["decide"] / filename).write_bytes(decision)
        graph = f'goals: ["é{index}"]\n'
        step = json.dumps({"project_id": project_id, "instance": [instance, _START], "graph_yaml": graph},
                          ensure_ascii=bool(index), indent=index).encode()
        (roots["execute"] / filename).write_bytes(step)
        graph_bytes = len(json.dumps(graph, ensure_ascii=bool(index)).encode()) - 2
        expected_graphs += graph_bytes
        expected_journals += len(decision) + len(step) - graph_bytes
    (roots["decide"] / ("c" * 64 + ".json")).write_text(json.dumps({
        "project_id": other, "project_instance": [instance], "snapshot_json": snapshot * 20,
    }))
    (roots["decide"] / ("d" * 64 + ".json")).write_text(json.dumps({
        "project_id": project_id, "project_instance": ["old-instance"], "snapshot_json": snapshot * 20,
    }))
    (roots["evidence"] / "s001.md").write_bytes(b"a" * 5)
    (roots["evidence"] / "s002.md").write_bytes(b"b" * 11)
    (roots["evidence"] / "README.md").write_bytes(b"ignored")
    (roots["staging"] / "decide-fixture").mkdir()
    (roots["staging"] / "execute_conclude-fixture").mkdir()
    for name, data in (("decision-test-history.json", b"root"), ("decision-test-history-0001.json", b"abc"),
                       ("decision-test-history-0002.json", b"123456"), ("decision-test-history-index-0001.json", b"xyz"),
                       ("decision-fact-original-001.txt", b"ignored")):
        (roots["staging"] / "decide-fixture" / name).write_bytes(data)
    (roots["staging"] / "execute_conclude-fixture" / "graph.yaml").write_bytes(b"export")
    policy = RetainedStoragePolicy.model_validate({
        "warning_bytes": 10, "limit_bytes": 10_000, "decision_journal_roots": [str(roots["decide"])],
        "execute_journal_roots": [str(roots["execute"])], "projects": {project_id: {
            "project_created_at": instance, "evidence_notes_dir": str(roots["evidence"]),
            "staging_roots": [str(roots["staging"])],
        }},
    })

    def disk_inventory():
        return {file: file.read_bytes() for root in roots.values() for file in root.rglob("*") if file.is_file()}

    before_disk, before_db = disk_inventory(), _authority(project_id)
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        conn.set_authorizer(lambda code, *_: (
            sqlite3.SQLITE_DENY if code in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE)
            else sqlite3.SQLITE_OK
        ))
        observation = measure_retained_storage(conn, project_id, policy, clock=lambda: _BEFORE)
    expected = {
        "sqlite_decision_snapshots": len(snapshot.encode()), "dispatcher_journals": expected_journals,
        "execute_graph_exports": expected_graphs + len(b"export"), "step_evidence_notes": 16,
        "sqlite_artifacts": len(artifact), "staged_test_history_lookups": 16,
    }
    report = observation.report()
    assert report["components"] == {name: {"known_bytes": length, "bytes": length} for name, length in expected.items()}
    assert report["total_bytes"] == report["known_bytes"] == sum(expected.values())
    assert report["warning_reached"] is True and report["hard_limit_reached"] is False
    assert observation.hold_basis() is None
    assert disk_inventory() == before_disk
    assert _authority(project_id) == before_db


def test_storage_warning_is_advisory_and_known_lower_bound_at_limit_holds_before_fresh_work(
    client, clock, tmp_path, monkeypatch,
):
    project_id, other = _project(client), _project(client, "control")
    step_id = _step(client, project_id)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        instance = _instance(conn, project_id)
        _snapshot(conn, project_id, '"' + "é" * 19 + '"')  # Exactly 40 retained UTF-8 bytes.
        _artifact(conn, other, b"c" * 100)
    roots = tmp_path / "notes"
    roots.mkdir()
    note = roots / "s001.md"
    note.write_bytes(b"evidence remains")
    length = 40 + note.stat().st_size
    _policy(tmp_path, monkeypatch, warning_bytes=length, limit_bytes=100,
            decision_journal_roots=[str(tmp_path / "unreadable-namespace")], projects={project_id: {
                "project_created_at": instance, "evidence_notes_dir": str(roots),
            }})
    report_path = f"/projects/{project_id}/review/v1"
    with closing(_operator_client()) as operator:
        assert operator.get(report_path).json()["storage"]["status"] == "unmeasured"
        accepted = _claim(client, project_id, "accepted", step_id=step_id)
        assert accepted.status_code == 200, accepted.text
        warning = operator.get(report_path).json()
        assert warning["state"] == "observed" and warning["holds"] == []
        measurement = warning["storage"]["measurement"]
        assert measurement["known_bytes"] == length and measurement["total_bytes"] is None
        assert measurement["warning_reached"] is True and measurement["hard_limit_reached"] is None
        assert measurement["components"]["dispatcher_journals"] == {"known_bytes": 0, "bytes": None}
        with db.get_conn() as conn:
            _artifact(conn, project_id, b"a" * (100 - length))
        before = _authority(project_id)
        refused = client.post(f"/projects/{project_id}/steps", json=_STEP_BODY)
        assert refused.status_code == 409 and refused.json()["detail"] == {
            "code": "PROJECT_REVIEW_REQUIRED", "message": "Fresh project work requires review",
            "reason": "storage_high_water", "retryable": False, "hold_persisted": True,
        }
        assert _authority(project_id) == before
        assert note.read_bytes() == b"evidence remains"
        assert _ledger(project_id).hold_reasons == {"storage_high_water"}
        # The compact report must not remeasure. It still exposes the durable first occurrence.
        with monkeypatch.context() as m:
            m.setattr(admission, "measure_retained_storage", lambda *a, **k: pytest.fail("report must not measure"))
            held = operator.get(report_path).json()
        hold = held["holds"][0]
        assert hold["reason"] == "storage_high_water"
        assert hold["basis"]["storage"] == {
            "basis_version": 1, "component": "retained_total", "measurement_seam": STORAGE_MEASUREMENT_SEAM,
            "observed_bytes": 100, "limit_bytes": 100, "is_lower_bound": True, "measured_at": _BEFORE,
            "project_created_at": instance,
        }
        assert held["storage"]["measurement"]["hard_limit_reached"] is True
        replay = _claim(client, project_id, "accepted", step_id=step_id)
        assert replay.content == accepted.content and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert _authority(project_id) == before
        assert _step(client, other)
        with db.get_conn() as conn:
            assert conn.execute("SELECT COUNT(*) FROM project_review_holds WHERE project_id = ?", (other,)).fetchone()[0] == 0


@pytest.mark.parametrize("coexisting", [False, True], ids=["quiet-observed", "previously-held"])
def test_storage_watchdog_is_independent_and_keeps_existing_hold_basis(client, clock, tmp_path, monkeypatch, coexisting):
    project_id = _project(client)
    existing = set()
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        instance = _instance(conn, project_id)
        _artifact(conn, project_id, b"payload")
        if coexisting:
            existing.add("reconciliation_required")
            record_review_hold(conn, project_id=project_id, reason="reconciliation_required", detected_at=_START,
                               basis=ReconciliationBasis(1, True))
    notes = tmp_path / "empty-evidence"
    notes.mkdir()
    _policy(tmp_path, monkeypatch, warning_bytes=5, limit_bytes=7, decision_journal_roots=[], execute_journal_roots=[],
            projects={project_id: {"project_created_at": instance, "evidence_notes_dir": str(notes), "staging_roots": []}})
    before = _authority(project_id)
    assert admission.sweep_project_review().recorded == 1
    assert _ledger(project_id).hold_reasons == {"storage_high_water"} | existing
    with db.get_conn() as conn:
        first = conn.execute("SELECT details_json FROM project_review_records WHERE project_id = ? ORDER BY review_revision",
                             (project_id,)).fetchall()
    basis = json.loads(first[-1][0])["storage"]
    assert basis["is_lower_bound"] is False and basis["observed_bytes"] == 7 and basis["measured_at"] == _BEFORE
    clock.now = "2026-01-01T04:00:01Z"
    assert admission.sweep_project_review().recorded == 0
    with db.get_conn() as conn:
        assert conn.execute("SELECT details_json FROM project_review_records WHERE project_id = ? ORDER BY review_revision",
                            (project_id,)).fetchall() == first
    assert _authority(project_id) == before


def test_storage_hold_rejects_mismatched_basis_and_does_not_claim_failed_commit(client, clock, tmp_path, monkeypatch):
    project_id = _project(client)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        _artifact(conn, project_id, b"frozen")
        wrong = StorageHoldBasis(observed_bytes=6, limit_bytes=5, is_lower_bound=True,
                                 measured_at=_BEFORE, project_created_at="other-instance")
        with pytest.raises(ReviewStateError, match="project instance or time"):
            record_review_hold(conn, project_id=project_id, reason="storage_high_water", detected_at=_BEFORE, basis=wrong)
        conn.execute("CREATE TRIGGER suppress_storage_hold BEFORE UPDATE ON project_review "
                     "WHEN NEW.state = 'held' BEGIN SELECT RAISE(IGNORE); END")
    _policy(tmp_path, monkeypatch, warning_bytes=4, limit_bytes=5)
    before = _authority(project_id)
    denied = client.post(f"/projects/{project_id}/steps", json=_STEP_BODY)
    assert denied.status_code == 409
    detail = denied.json()["detail"]
    assert detail["reason"] == "storage_unavailable" and detail["hold_persisted"] is False
    assert _ledger(project_id).state == "observed" and _authority(project_id) == before
