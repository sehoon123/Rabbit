from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass
import json
import sqlite3
from threading import Event
from time import perf_counter

from fastapi.testclient import TestClient
import pytest

from cairn.server import automation, db, project_review_admission, services
from cairn.server.app import app
from cairn.server.project_review import (
    CriterionAttestation,
    ReviewStateError,
    charge_fresh_claim,
    enroll_project_review,
    evaluate_progress_trip,
    read_review_ledger,
    record_review_hold,
    verify_criterion,
)
from cairn.server.routers import projects, steps
from conftest import configure_authenticated_test_client, confirm_test_execution_cleanup
from test_execution_reconciliation import _operator_client

_START = "2026-01-01T00:00:00Z"
_BEFORE = "2026-01-01T03:59:59Z"
_DUE = "2026-01-01T04:00:00Z"
_LATE = "2026-01-03T04:00:00Z"
_STEP_BODY = {"from": ["origin"], "description": "Inspect inert fixture", "creator": "operator"}


@dataclass
class ReviewClock:
    now: str | None = _BEFORE

    def __call__(self) -> str | None:
        return self.now


@pytest.fixture
def clock(monkeypatch):
    clock = ReviewClock()
    monkeypatch.setattr(project_review_admission, "utcnow", clock)
    return clock


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "review.db")
    context = tmp_path / "context"
    context.mkdir()
    monkeypatch.setenv("CAIRN_PROJECT_CONTEXT_ROOT", str(context))
    # No lifespan here: admission must also be safe with no watchdog.
    client = TestClient(app, headers=configure_authenticated_test_client(monkeypatch))
    yield client
    client.close()


def _project(client, key="project"):
    response = client.post("/projects", headers={"Idempotency-Key": key}, json={
        "title": "Inert review fixture", "origin": "Existing evidence", "goal": "Verify criterion",
    })
    assert response.status_code == 201, response.text
    return response.json()["project"]["id"]


def _enroll(conn, project_id):
    seq = conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()[0]
    enroll_project_review(
        conn, project_id=project_id, enrolled_at=_START, coverage_started_utc=_START, coverage_start_event_seq=seq,
    )


def _enrolled(client):
    project_id = _project(client)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
    return project_id


def _step(client, project_id, **fields):
    response = client.post(f"/projects/{project_id}/steps", json=_STEP_BODY | fields)
    assert response.status_code == 201, response.text
    return response.json()["id"]


def _claim(client, project_id, key, *, step_id=None, epoch=0, receipt_only=False):
    headers = {"Idempotency-Key": key}
    if step_id is None:
        return client.post(f"/projects/{project_id}/decisions/claim", headers=headers,
                           json={"worker": "inert-decider", "trigger": "manual"})
    if epoch is not None:
        headers["X-Rabbit-Expected-Project-Epoch"] = str(epoch)
    path = f"/projects/{project_id}/steps/{step_id}/claim"
    return client.post(path + ("/receipt" if receipt_only else ""), headers=headers, json={"worker": "inert-executor"})


def _identity(claim, key):
    return {"Idempotency-Key": key} | {
        name: claim.headers[name] for name in ("X-Rabbit-Execution-Id", "X-Rabbit-Project-Epoch", "X-Rabbit-Generation")
    }


def _release(client, project_id, claim, key, *, step_id=None):
    segment = f"decisions/{claim.headers['X-Rabbit-Execution-Id']}" if step_id is None else f"steps/{step_id}"
    return client.post(f"/projects/{project_id}/{segment}/release", headers=_identity(claim, key),
                       json={"worker": "inert-decider" if step_id is None else "inert-executor"})


def _stop(client, project_id):
    return client.put(f"/projects/{project_id}/status", headers={
        "Idempotency-Key": "stop", "X-Rabbit-Expected-Project-Epoch": "0",
    }, json={"status": "stopped"})


def _refused(response, reason="held"):
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "PROJECT_REVIEW_REQUIRED"
    assert detail["reason"] == reason
    assert detail["retryable"] is False
    assert detail["hold_persisted"] is (reason == "held")
    assert "X-Rabbit-Execution-Id" not in response.headers


def _ledger(project_id):
    with db.get_conn() as conn:
        conn.execute("BEGIN")
        return read_review_ledger(conn, project_id=project_id)


def _prime_claims(project_id, count):
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        for _ in range(count):
            charge_fresh_claim(conn, project_id=project_id, recorded_at=_BEFORE, claim_kind="decide",
                               receipt_disposition="fresh")


def test_automatic_retry_charges_one_fresh_execute_and_receipt_replay_charges_zero(
    client, clock,
) -> None:
    project_id = _enrolled(client)
    step_id = _step(client, project_id)
    first = _claim(client, project_id, "automatic-first", step_id=step_id)
    assert first.status_code == 200, first.text
    assert _release(client, project_id, first, "automatic-release", step_id=step_id).status_code == 200
    execution_id = first.headers["X-Rabbit-Execution-Id"]
    events = f"/projects/{project_id}/executions/{execution_id}/events"
    assert client.post(
        events,
        headers=_identity(first, "automatic-terminal"),
        json={"runtime_seq": 1, "type": "runtime_terminal", "payload": {
            "outcome": "failed", "exit_code": 1, "reason": "fixture failure",
        }},
    ).status_code == 200
    assert client.post(
        events,
        headers=_identity(first, "automatic-cleanup"),
        json={"runtime_seq": 2, "type": "cleanup_confirmed", "payload": {
            "supervisor_id": "host-supervisor", "processes_remaining": 0,
            "reaped": True, "pipes_drained": True, "note": "fixture cleanup",
        }},
    ).status_code == 200

    second = _claim(client, project_id, "automatic-second", step_id=step_id)
    assert second.status_code == 200, second.text
    ledger_after_fresh = _ledger(project_id)
    replay = _claim(
        client, project_id, "automatic-second", step_id=step_id, receipt_only=True,
    )
    assert replay.status_code == 200 and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
    assert _ledger(project_id) == ledger_after_fresh
    assert ledger_after_fresh.fresh_claims_since_coverage == 2
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id=? AND step_id=? AND kind='execute'",
            (project_id, step_id),
        ).fetchone()[0] == 2


def _hold_basis(project_id):
    with db.get_conn() as conn:
        hold = conn.execute(
            "SELECT h.detected_at, h.event_seq, r.details_json FROM project_review_holds h "
            "JOIN project_review_records r USING (project_id, review_revision) "
            "WHERE h.project_id = ? AND h.reason = 'no_verified_progress'", (project_id,),
        ).fetchone()
    assert hold is not None
    return hold[0], hold[1], json.loads(hold[2])


def _authority(project_id):
    with db.get_conn() as conn:
        results = {"projects": conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchall()}
        for table in (
            "steps", "step_sources", "goals", "goal_sources", "facts", "fact_sources", "fact_artifacts",
            "findings", "scoped_counters", "executions", "events", "receipts", "artifacts",
        ):
            results[table] = conn.execute(f"SELECT * FROM {table} WHERE project_id = ? ORDER BY rowid", (project_id,)).fetchall()
        return {table: [tuple(row) for row in rows] for table, rows in results.items()}


def test_enroll_project_review_is_atomic_and_membership_lasts_until_project_deletion(client, clock):
    project_id = _project(client)
    with db.get_conn() as conn:
        conn.execute("CREATE TRIGGER fail_head BEFORE INSERT ON project_review BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(ReviewStateError, match="initial project review head was not written"), db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
    with db.get_conn() as conn:
        assert conn.execute("SELECT * FROM project_review_membership").fetchall() == []
        assert conn.execute("SELECT * FROM project_review").fetchall() == []
        conn.execute("DROP TRIGGER fail_head")
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
    with db.get_conn() as conn:
        conn.execute("PRAGMA recursive_triggers=OFF")
        for sql, args in (
            ("UPDATE project_review_membership SET enrolled_at = ? WHERE project_id = ?", (_DUE, project_id)),
            ("DELETE FROM project_review_membership WHERE project_id = ?", (project_id,)),
            ("INSERT OR REPLACE INTO project_review_membership VALUES (?, ?)", (project_id, _DUE)),
        ):
            with pytest.raises(sqlite3.IntegrityError):
                conn.execute(sql, args)
        assert tuple(conn.execute("SELECT * FROM project_review_membership").fetchone()) == (project_id, _START)
    assert _ledger(project_id).state == "observed"
    assert client.delete(f"/projects/{project_id}").status_code == 204
    with db.get_conn() as conn:
        assert conn.execute("SELECT * FROM project_review_membership").fetchall() == []
        assert conn.execute("SELECT * FROM project_review").fetchall() == []


@pytest.mark.parametrize("damage", ["missing_head", "malformed_head", "malformed_membership", "unreadable_membership"])
def test_governed_coverage_fault_refuses_fresh_claims(client, clock, damage):
    project_id = _project(client)
    with db.get_conn() as conn:
        if damage == "unreadable_membership":
            conn.execute("DROP TABLE project_review_membership")
        else:
            conn.execute("INSERT INTO project_review_membership VALUES (?, ?)", (
                project_id, "2026-02-30T00:00:00Z" if damage == "malformed_membership" else _START,
            ))
            if damage != "missing_head":
                conn.execute("INSERT INTO project_review VALUES (?, 0, 'observed', ?, ?, 0, ?)", (
                    project_id, _START, 9000 if damage == "malformed_head" else 0, _START,
                ))
    before = _authority(project_id)
    _refused(_claim(client, project_id, "claim"), "coverage_unavailable")
    assert _authority(project_id) == before


def test_marker_not_overlay_is_governed_membership(client, clock):
    project_id = _project(client)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO project_review VALUES (?, 0, 'observed', ?, 0, 0, ?)", (project_id, _START, _START))
    clock.now = _LATE
    assert _claim(client, project_id, "legacy-project").status_code == 200
    assert _ledger(project_id).fresh_claims_since_coverage == 0
    assert project_review_admission.sweep_project_review().inspected == 0


@pytest.mark.parametrize("last_kind", ["decide", "execute"])
def test_governed_project_keeps_dispatching_after_no_progress_claim_limit(client, clock, last_kind):
    project_id = _enrolled(client)
    for index in range(12):
        decision = _claim(client, project_id, f"initial-{index}")
        assert decision.status_code == 200, decision.text
        assert _release(client, project_id, decision, f"initial-release-{index}").status_code == 200
    assert (_ledger(project_id).state, _ledger(project_id).fresh_claims_since_coverage) == ("held", 12)
    assert _hold_basis(project_id)[2]["trigger"] == "claim_limit"

    for index in range(8):
        decision = _claim(client, project_id, f"continued-{index}")
        assert decision.status_code == 200, decision.text
        assert _release(client, project_id, decision, f"continued-release-{index}").status_code == 200

    step_id = _step(client, project_id) if last_kind == "execute" else None
    last = _claim(client, project_id, "last", step_id=step_id)
    assert last.status_code == 200, last.text
    assert _ledger(project_id).fresh_claims_since_coverage == 12
    summaries = client.get("/projects").json()
    summary = next(item for item in summaries if item["id"] == project_id)
    assert summary["project_review_held"] is False


@pytest.mark.parametrize("boundary", ["freeze", "decide_receipt", "execute_receipt"])
def test_final_admission_after_preparation_gives_elapsed_precedence_at_equality(client, clock, monkeypatch, boundary):
    project_id = _enrolled(client)
    step_id = _step(client, project_id) if boundary == "execute_receipt" else None
    _prime_claims(project_id, 11)
    if boundary == "freeze":
        module, seam = automation, "build_decision_snapshot"
    else:
        module, seam = (steps if step_id else automation), "record_receipt"
    original = getattr(module, seam)

    def cross_cutoff(*args, **kwargs):
        result = original(*args, **kwargs)
        clock.now = _DUE
        return result

    monkeypatch.setattr(module, seam, cross_cutoff)
    admitted = _claim(client, project_id, "twelfth", step_id=step_id)
    assert admitted.status_code == 200, admitted.text
    assert _ledger(project_id).fresh_claims_since_coverage == 11
    detected, _, basis = _hold_basis(project_id)
    assert (detected, basis["trigger"], basis["due_at"]) == (_DUE, "elapsed_limit", _DUE)
    summary = next(item for item in client.get("/projects").json() if item["id"] == project_id)
    assert summary["project_review_held"] is False


def _clock_high_water(project_id):
    with db.get_conn() as conn:
        return conn.execute("SELECT high_water_utc FROM project_review_clock WHERE project_id = ?", (project_id,)).fetchone()[0]


def test_uncharged_admission_retains_its_final_clock_without_a_review_record(client, clock, monkeypatch):
    pid = _enrolled(client)
    prepare = "2026-01-01T01:00:00Z"
    samples = iter((prepare, _BEFORE))
    with monkeypatch.context() as patch:
        patch.setattr(project_review_admission, "utcnow", lambda: next(samples))
        _step(client, pid)
    assert _clock_high_water(pid) == _BEFORE
    head = _ledger(pid)
    assert (head.review_revision, head.fresh_claims_since_coverage, head.last_evaluated_utc) == (0, 0, _START)
    clock.now = prepare
    _refused(_claim(client, pid, "regressed-after-uncharged-write"), "clock_unavailable")
    assert _ledger(pid) == head


def test_unwritten_clock_sample_cannot_grant_fresh_work(client, clock):
    pid = _enrolled(client)
    with db.get_conn() as conn:
        conn.execute("CREATE TRIGGER skip_clock BEFORE UPDATE ON project_review_clock BEGIN SELECT RAISE(IGNORE); END")
    authority = _authority(pid)
    _refused(_claim(client, pid, "clock-write-failed"), "storage_unavailable")
    assert _clock_high_water(pid) == _START and _ledger(pid).review_revision == 0
    assert _authority(pid) == authority


@pytest.mark.parametrize("fault", ["unavailable", "backward", "backward_at_commit"])
def test_governed_clock_fault_denies_without_false_hold(client, clock, monkeypatch, fault):
    project_id = _enrolled(client)
    _prime_claims(project_id, 1)
    if fault == "backward_at_commit":
        original = automation.build_decision_snapshot

        def rewind_clock(*args, **kwargs):
            result = original(*args, **kwargs)
            clock.now = _BEFORE
            return result

        # A recent verification keeps elapsed from tripping before the freeze.
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            verify_criterion(conn, project_id=project_id, actor_id="operator:fixture", recorded_at=_BEFORE,
                             attestation=CriterionAttestation(project_id, "g001", "attested", _BEFORE,
                                                              "signed_offline", "2" * 64, "current"))
        clock.now = _DUE  # later than the persisted evaluation; the recheck regresses to that evaluation
        monkeypatch.setattr(automation, "build_decision_snapshot", rewind_clock)
    else:
        clock.now = None if fault == "unavailable" else _START
    before = _authority(project_id)
    _refused(_claim(client, project_id, "clock-fault"), "clock_unavailable")
    assert _authority(project_id) == before
    assert (_ledger(project_id).state, _ledger(project_id).fresh_claims_since_coverage) == ("observed", 1)


@pytest.mark.parametrize("route", ["steps", "intents", "decide/claim", "execute"])
def test_claim_charge_requires_the_new_worker_allocation_to_be_written(client, clock, route):
    project_id = _enrolled(client)
    step_id = _step(client, project_id) if route == "execute" else None
    _prime_claims(project_id, 11)
    event = {
        "steps": "BEFORE INSERT ON steps",
        "intents": "BEFORE INSERT ON steps",
        "decide/claim": "BEFORE UPDATE OF decide_worker ON projects WHEN NEW.decide_worker IS NOT NULL",
        "execute": "BEFORE INSERT ON executions",
    }[route]
    with db.get_conn() as conn:
        conn.execute(f"CREATE TRIGGER suppress_allocation {event} BEGIN SELECT RAISE(IGNORE); END")
    before = _authority(project_id)
    if route == "execute":
        response = _claim(client, project_id, "suppressed", step_id=step_id)
    else:
        body = {"worker": "inert-worker"}
        body |= {"trigger": "manual"} if route == "decide/claim" else _STEP_BODY
        response = client.post(f"/projects/{project_id}/{route}", json=body)
    assert response.status_code == 409 and "was not written" in response.json()["detail"], response.text
    assert _authority(project_id) == before
    ledger = _ledger(project_id)
    assert (ledger.state, ledger.fresh_claims_since_coverage) == ("observed", 11)


@pytest.mark.parametrize("route", ["reconcile", "retry-approval"])
def test_held_project_automatic_cleanup_makes_manual_retry_approval_obsolete(client, clock, route):
    project_id = _enrolled(client)
    done, pending = _step(client, project_id), _step(client, project_id)
    done_claim = _claim(client, project_id, "done", step_id=done)
    pending_claim = _claim(client, project_id, "pending", step_id=pending)
    stopped = _stop(client, project_id)
    assert stopped.status_code == 200, stopped.text
    confirm_test_execution_cleanup(client, project_id, done_claim, automatic=True)
    with (closing(_operator_client()) if route == "retry-approval" else nullcontext(client)) as actor:
        def reconcile(step_id, claim, key):
            body = {"note": "Inert execution ended"}
            if route == "reconcile":
                body["disposition"] = "retry_safe"
            return actor.post(f"/projects/{project_id}/steps/{step_id}/{route}", json=body, headers={
                **_identity(claim, key), "X-Rabbit-Expected-Project-Epoch": "1",
            })

        assert reconcile(done, done_claim, "obsolete-approval").status_code == 409
        assert _ledger(project_id).fresh_claims_since_coverage == 2
        clock.now = _DUE
        assert project_review_admission.sweep_project_review().recorded == 1  # stopped also ages
        confirm_test_execution_cleanup(client, project_id, pending_claim, automatic=True)
        before = _authority(project_id)
        assert reconcile(pending, pending_claim, "obsolete-pending-approval").status_code == 409
        assert _stop(client, project_id).headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert _authority(project_id) == before
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM steps WHERE project_id=? AND reconciliation_required=0",
            (project_id,),
        ).fetchone()[0] == 2
    assert _ledger(project_id).state == "held"


@pytest.mark.parametrize("terminal", ["release", "expiry"])
def test_held_project_cleanup_proof_and_no_retry_disposition_are_preserved(client, clock, monkeypatch, terminal):
    project_id = _enrolled(client)
    step_id = _step(client, project_id)
    claim = _claim(client, project_id, "execute", step_id=step_id)
    assert claim.status_code == 200, claim.text
    clock.now = _DUE
    assert project_review_admission.sweep_project_review().recorded == 1
    if terminal == "release":
        result = _release(client, project_id, claim, "release", step_id=step_id)
        assert result.status_code == 200, result.text
    else:
        monkeypatch.setattr(services, "utcnow", lambda: claim.headers["X-Rabbit-Lease-Expires-At"])
        result = client.get(f"/projects/{project_id}")
        assert result.status_code == 200, result.text
    with db.get_conn() as conn:
        execution = conn.execute("SELECT status, cleanup_confirmed FROM executions WHERE project_id = ?", (project_id,)).fetchone()
        assert tuple(execution) == ("cancelled" if terminal == "release" else "expired", 0)
    confirm_test_execution_cleanup(client, project_id, claim, automatic=True)
    with closing(_operator_client()) as operator:
        decline = operator.post(f"/projects/{project_id}/steps/{step_id}/retry-decline", headers={
            **_identity(claim, "decline"), "X-Rabbit-Expected-Project-Epoch": "0",
        })
        assert decline.status_code == 409  # cleanup already enabled automatic retry
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT reconciliation_required, abandoned FROM steps WHERE project_id=? AND id=?",
            (project_id, step_id),
        ).fetchone()) == (0, 0)
    assert _ledger(project_id).state == "held"


def test_project_review_watchdog_cannot_hide_a_due_root_behind_other_root_progress(client, clock):
    project_id = _enrolled(client)
    goal = client.post(f"/projects/{project_id}/goals", json={"description": "Another root", "creator": "operator"})
    assert goal.status_code == 201, goal.text
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert verify_criterion(conn, project_id=project_id, actor_id="operator:fixture", recorded_at=_BEFORE,
                                attestation=CriterionAttestation(project_id, "g001", "attested", _BEFORE,
                                                                 "signed_offline", "3" * 64, "current")) == "recorded"
    clock.now = _DUE
    assert project_review_admission.sweep_project_review().recorded == 1
    detected, _, basis = _hold_basis(project_id)
    assert (detected, basis["root_incarnation"], basis["due_at"]) == (_DUE, goal.json()["id"], _DUE)


def test_project_review_watchdog_holds_quiet_project_from_lifespan(client, clock, monkeypatch):
    from cairn.server import app as app_module

    project_id = _enrolled(client)
    clock.now = _LATE
    monkeypatch.setattr(db, "DEFAULT_DB", db._db_path)
    monkeypatch.setattr(app_module, "start_report_agent", lambda: None)
    monkeypatch.setattr(app_module, "stop_report_agent", lambda: None)
    checked = Event()
    original = project_review_admission.sweep_project_review

    def observe_sweep(after):
        result = original(after)
        checked.set()
        return result

    monkeypatch.setattr(project_review_admission, "sweep_project_review", observe_sweep)
    with TestClient(app):
        assert checked.wait(5)
    detected, _, basis = _hold_basis(project_id)
    assert (basis["trigger"], basis["due_at"], detected) == ("elapsed_limit", _DUE, _LATE)
    assert _authority(project_id)["executions"] == []


def test_project_review_watchdog_uses_bounded_keyset_pages_on_many_projects(client, clock):
    total, enrolled = 10_000, 1_024
    ids = [f"fixture-{i:06d}" for i in range(total)]
    watched = ids[-enrolled:]
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.executemany("INSERT INTO projects (id, title, created_at) VALUES (?, 'Fixture', ?)", ((pid, _START) for pid in ids))
        conn.executemany("INSERT INTO goals (id, project_id, description, created_at) VALUES ('g001', ?, 'Criterion', ?)",
                         ((pid, _START) for pid in ids))
        for pid in watched:
            _enroll(conn, pid)
        for sql, args, expected in (
            (project_review_admission._WATCHDOG_PAGE_SQL, (watched[0], 64), "SEARCH project_review_membership USING PRIMARY KEY"),
            (project_review_admission._UNRESOLVED_ROOTS_SQL, (watched[0],), "SEARCH goals USING INDEX project_review_unresolved_roots"),
        ):
            plan = [row[3] for row in conn.execute("EXPLAIN QUERY PLAN " + sql, args)]
            assert any(expected in line for line in plan), plan

    for instant, expected_holds in ((_BEFORE, 0), (_LATE, enrolled)):
        clock.now = instant
        after = ""
        inspected = recorded = 0
        times = []
        while True:
            started = perf_counter()
            page = project_review_admission.sweep_project_review(after)
            times.append((perf_counter() - started) * 1000)
            assert 0 <= page.inspected <= 64
            inspected += page.inspected
            recorded += page.recorded
            if not page.next_after:
                break
            assert page.next_after > after
            after = page.next_after
        assert (inspected, recorded) == (enrolled, expected_holds)
        assert len(times) == 17  # 16 full pages and the terminal empty page.
        print(f"watchdog ({total} projects/{enrolled} members, {recorded} holds): "
              f"sum {sum(times):.2f} ms, max page {max(times):.2f} ms, pages {len(times)}")
