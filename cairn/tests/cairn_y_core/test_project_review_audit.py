from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
import sqlite3
from statistics import median
from threading import Event
from time import perf_counter

from fastapi.testclient import TestClient
import pytest

from cairn.server import db, project_review_audit as audit
from cairn.server.app import app
from cairn.server.project_review_report import REVIEW_REPORT_MAX_BYTES, REVIEW_REPORT_SAMPLE_LIMIT
from cairn.server.routers import project_review as router
from cairn.server.routers.auth import SESSION_COOKIE_NAME
from test_evidence_conditions import _relation
from test_project_review_acceptance_traces import _conclusion
from test_project_review_admission import _START, _authority, _claim, _enroll, _identity, _project, _release, _step, _stop
from test_project_review_operator import _REVIEWED, _bind_evidence, _checked_command, _command, _latch, clients


@pytest.fixture(autouse=True)
def copies(monkeypatch):
    store = audit.ReviewAuditCopies()
    monkeypatch.setattr(router, "_AUDIT_COPIES", store)
    return store


def _capture_path(project_id):
    return f"/projects/{project_id}/review/v1/audit"


def _capture(client, project_id):
    response = client.post(_capture_path(project_id))
    assert response.status_code == 201, response.text
    assert response.headers["Cache-Control"] == "no-store"
    return response.json()


def _page(client, project_id, snapshot, work, cursor=None):
    params = {"snapshot": snapshot}
    if cursor is not None:
        params["cursor"] = cursor
    return client.get(f"{_capture_path(project_id)}/{work}", params=params)


def _insert_steps(conn, project_id, rows):
    conn.executemany(
        "INSERT INTO steps (id, description, reconciliation_required, project_id, creator, created_at) "
        "VALUES (?, ?, ?, ?, 'fixture', ?)", ((*row, project_id, _START) for row in rows),
    )


def _insert_errors(conn, project_id, rows):
    conn.executemany(
        "INSERT INTO facts (id, description, project_id, created_at, kind) VALUES (?, ?, ?, ?, 'execution_error')",
        ((*row, project_id, _START) for row in rows),
    )


def _drill(client, capture, work, *, expected_total):
    items, sizes = [], []
    cursor = None
    while True:
        response = _page(client, capture["project_id"], capture["snapshot"], work, cursor)
        assert response.status_code == 200, response.text
        assert response.headers["Cache-Control"] == "no-store"
        data = response.json()
        assert data["cutoff"] == capture["cutoff"] and data["snapshot"] == capture["snapshot"]
        assert data["api_version"] == 1 and data["work_class"] == work
        assert data["total"] == expected_total and data["total_known"] is (expected_total is not None)
        assert data["partial"] is False
        assert data["row_limit"] == audit.AUDIT_PAGE_ROWS and len(data["items"]) <= audit.AUDIT_PAGE_ROWS
        assert data["byte_limit"] == audit.AUDIT_PAGE_BYTES and len(response.content) <= audit.AUDIT_PAGE_BYTES
        items.extend(data["items"])
        sizes.append(len(data["items"]))
        if data["next_cursor"] is None:
            assert len(items) == data["listed_total"]
            return items, sizes
        assert data["items"] and data["next_cursor"] != cursor
        cursor = data["next_cursor"]


def test_review_audit_fixed_pages_order_totals_excerpts_and_all_work_classes(clients):
    internal, operator = clients
    project_id = _project(internal)
    count = 88  # More than both P8's report sample and P7's 64 quarantines.
    ids = {
        "open_work": [f"s-open-{i:03d}" for i in range(count)],
        "quarantines": [f"s-quar-{i:03d}" for i in range(count)],
        "unsuperseded_errors": [f"f-error-{i:03d}" for i in range(count)],
    }

    def description(i):
        if i < 32:
            return "\x01" * 300  # JSON escaping makes the byte cap bind before the row cap.
        if i == 32:
            return "a" * 255 + "é" * 20  # Byte cut falls inside a code point.
        return "short enough"

    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        for work, keys in ids.items():
            if work == "unsuperseded_errors":
                _insert_errors(conn, project_id, ((keys[i], description(i)) for i in reversed(range(count))))
            else:
                _insert_steps(conn, project_id,
                              ((keys[i], description(i), int(work == "quarantines")) for i in reversed(range(count))))
        _insert_steps(conn, project_id, [("s-unrelated-abandoned", "excluded", 0)])
        conn.execute("UPDATE steps SET abandoned = 1 WHERE project_id = ? AND id = 's-unrelated-abandoned'", (project_id,))
        conn.execute("UPDATE goals SET status = 'completed' WHERE project_id = ? AND id = 'g001'", (project_id,))
        conn.execute("UPDATE steps SET goal_id = 'g001' WHERE project_id = ? AND id = 's-open-001'", (project_id,))
        conn.execute("UPDATE steps SET worker = 'worker' WHERE project_id = ? AND id = 's-open-002'", (project_id,))
    before = _authority(project_id)
    report = operator.get(f"/projects/{project_id}/review/v1").json()
    assert report["step_blockers"]["partial"] is True
    assert report["step_blockers"]["dispatcher_reconciliation_sample_complete"] is False
    assert report["audit"]["capture_path"] == _capture_path(project_id)
    capture = _capture(operator, project_id)
    assert capture["work_classes"] == [*ids, "criterion_verifications", "inconclusive_conclusions"]
    assert _drill(operator, capture, "criterion_verifications", expected_total=0) == ([], [0])
    assert _drill(operator, capture, "inconclusive_conclusions", expected_total=0) == ([], [0])
    for work, expected_ids in ids.items():
        items, sizes = _drill(operator, capture, work, expected_total=count)
        assert [item["id"] for item in items] == expected_ids
        assert 0 < sizes[0] < audit.AUDIT_PAGE_ROWS and audit.AUDIT_PAGE_ROWS in sizes[1:]
        assert items[0]["description_truncated"] and items[0]["description_excerpt"] == "\x01" * 256
        assert items[32]["description_truncated"] and items[32]["description_excerpt"] == "a" * 255
        assert not items[33]["description_truncated"] and items[33]["description_excerpt"] == "short enough"
        assert items[0]["record_kind"] == ("fact" if work == "unsuperseded_errors" else "step")
        if work == "open_work":
            assert items[1]["status"] == "retired_by_goal" and items[2]["status"] == "claimed"
        if work == "quarantines":
            assert all(item["status"] == "quarantined" for item in items)
    assert _authority(project_id) == before


def test_review_report_and_audit_count_and_link_only_recorded_inconclusive_conclusions(clients):
    internal, operator = clients
    project_id, other = _project(internal), _project(internal, "other")

    def conclude(project, result, *, replay=False):
        step_id = _step(internal, project)
        claim = _claim(internal, project, f"claim-{step_id}", step_id=step_id)
        assert claim.status_code == 200, claim.text
        path = f"/projects/{project}/steps/{step_id}/conclude"
        headers, payload = _identity(claim, f"conclude-{step_id}"), _conclusion(result)
        response = internal.post(path, headers=headers, json=payload)
        assert response.status_code == 200, response.text
        if replay:
            repeated = internal.post(path, headers=headers, json=payload)
            assert repeated.content == response.content
            assert repeated.headers["X-Rabbit-Receipt-Replayed"] == "true"
        return {"step_id": step_id, "fact_id": response.json()["fact"]["id"]}

    count = audit.AUDIT_PAGE_ROWS + 2
    links = sorted(
        (conclude(project_id, "inconclusive", replay=i == 0) for i in range(count)),
        key=lambda link: link["step_id"],
    )
    conclude(project_id, "supported")
    conclude(project_id, "execution_error")
    conclude(other, "inconclusive")
    released = _step(internal, project_id)
    claim = _claim(internal, project_id, "released-claim", step_id=released)
    assert claim.status_code == 200, claim.text
    assert _release(internal, project_id, claim, "release", step_id=released).status_code == 200
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        # A typed Fact alone is not a conclusion unless it is linked as the Step outcome.
        conn.execute(
            "INSERT INTO facts (id, project_id, description, kind, created_at, producer_step_id, test_result) "
            "VALUES ('f-unlinked', ?, 'Unlinked fixture', 'observation', ?, ?, 'inconclusive')",
            (project_id, _START, released),
        )
        _enroll(conn, project_id)
    before = _authority(project_id)
    report = operator.get(f"/projects/{project_id}/review/v1")
    assert report.status_code == 200, report.text
    assert len(report.content) <= REVIEW_REPORT_MAX_BYTES
    assert report.json()["inconclusive_conclusions"] == {
        "items": links[:REVIEW_REPORT_SAMPLE_LIMIT], "total": count, "limit": REVIEW_REPORT_SAMPLE_LIMIT, "partial": True,
    }
    capture = _capture(operator, project_id)
    items, pages = _drill(operator, capture, "inconclusive_conclusions", expected_total=count)
    assert pages == [audit.AUDIT_PAGE_ROWS, 2]
    assert items == [
        {"record_kind": "inconclusive_conclusion", "id": link["step_id"], "fact_id": link["fact_id"],
         "description_excerpt": "Offline fixture check", "description_truncated": False}
        for link in links
    ]
    assert _page(internal, project_id, capture["snapshot"], "inconclusive_conclusions").status_code == 403
    assert _authority(project_id) == before


def test_review_audit_pages_verification_receipts_at_fixed_revision_even_after_revocation(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    evidence_at = "2026-01-01T01:00:00Z"
    basis_ref = _bind_evidence(operator, project_id, "origin", evidence_at, monkeypatch)
    _checked_command(operator, project_id, "start", _latch(project_id), "review_started")
    count = audit.AUDIT_PAGE_ROWS + 2

    def verify(index):
        response = _command(operator, project_id, f"verify-{index}", index + 2, "criterion_verified", root_incarnation="g001",
                            criterion_id=f"criterion-{index}", criterion_statement="a" * 255 + "évidence", evidence_event_seq=basis_ref)
        assert response.status_code == 200, response.text
        return response.json()["review_revision"]

    revisions = [verify(index) for index in range(count)]
    capture = _capture(operator, project_id)
    assert capture["cutoff"]["review_revision"] == revisions[-1]
    late_revision = verify(count)
    _checked_command(operator, project_id, "revoke", late_revision, "criterion_revoked", verified_revision=revisions[0])
    before = _authority(project_id)
    work = "criterion_verifications"
    records, pages = _drill(operator, capture, work, expected_total=count)
    assert len(pages) > 1 and [row["verified_revision"] for row in records] == revisions
    assert records[0] == {
        "record_kind": "criterion_verified", "id": f"{revisions[0]:016d}",
        "description_excerpt": "a" * 255, "description_truncated": True,
        "verified_revision": revisions[0], "root_incarnation": "g001", "criterion_id": "criterion-0",
        "evidence_at": evidence_at, "recorded_at": _REVIEWED, "basis_kind": "authenticated_event", "basis_ref": basis_ref,
    }
    fresh = _capture(operator, project_id)
    fresh_records, _ = _drill(operator, fresh, work, expected_total=count + 1)
    assert fresh_records[:-1] == records and fresh_records[-1]["verified_revision"] == late_revision
    assert _authority(project_id) == before
    assert _page(internal, project_id, capture["snapshot"], work).status_code == 403


def test_review_audit_shows_retirement_and_dispute_and_lists_errors_when_supersession_unknown(clients):
    internal, operator = clients
    project_id = _project(internal)
    retired_step = _step(internal, project_id)
    with db.get_conn() as conn:
        _insert_errors(conn, project_id, [("f1", "original error"), ("f2", "disputed error"), ("f3", "replacement")])
    first = _relation(operator, "conflict_candidate", key="candidate", project=project_id)
    assert first.status_code == 200, first.text
    confirmed = _relation(operator, "confirm_conflict", key="confirm", project=project_id,
                          candidate_event_seq=first.json()["event_seq"])
    assert confirmed.status_code == 200, confirmed.text
    replaced = _relation(operator, "supersedes", key="supersede", project=project_id, facts=("f1", "f3"))
    assert replaced.status_code == 200, replaced.text
    revision = _latch(project_id)
    stopped = _stop(internal, project_id)
    assert stopped.status_code == 200, stopped.text
    _checked_command(operator, project_id, "start", revision, "review_started")
    _checked_command(operator, project_id, "retire", revision + 1, "work_disposition", step_id=retired_step,
                     disposition="retired_no_retry")
    capture = _capture(operator, project_id)
    steps, _ = _drill(operator, capture, "open_work", expected_total=1)
    assert steps[0]["id"] == retired_step and steps[0]["status"] == "retired_no_retry"
    assert steps[0]["disposition_review_revision"] == revision + 2
    errors, _ = _drill(operator, capture, "unsuperseded_errors", expected_total=2)
    assert [(row["id"], row["supersession"], row["dispute"]) for row in errors] == [
        ("f2", "not_superseded", "confirmed_conflict"), ("f3", "not_superseded", "none"),
    ]
    with db.get_conn() as conn:
        # A damaged evidence relation must not make the audit claim zero errors.
        conn.execute("UPDATE projects SET event_seq = event_seq + 1 WHERE id = ?", (project_id,))
        conn.execute(
            "INSERT INTO events (project_id, event_seq, type, actor_id, created_at, payload_json) "
            "SELECT id, event_seq, 'evidence.relation.supersedes', 'user:fixture', ?, '{}' FROM projects WHERE id = ?",
            (_START, project_id),
        )
    unknown = _capture(operator, project_id)
    errors, _ = _drill(operator, unknown, "unsuperseded_errors", expected_total=None)
    assert [row["id"] for row in errors] == ["f1", "f2", "f3"]
    assert all(row["supersession"] == row["dispute"] == "unknown" for row in errors)
    still_pinned, _ = _drill(operator, capture, "unsuperseded_errors", expected_total=2)
    assert [row["id"] for row in still_pinned] == ["f2", "f3"]


def test_review_audit_pins_committed_wal_cut_before_and_between_pages(clients, monkeypatch):
    internal, operator = clients
    project_id = _project(internal)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        _insert_steps(conn, project_id, ((f"s{i:03d}", "original", 0) for i in range(40)))
    reached, committed = Event(), Event()
    original = audit._load_relation_history

    def after_first_read(*args, **kwargs):
        reached.set()
        assert committed.wait(10), "WAL writer did not commit independently"
        return original(*args, **kwargs)

    monkeypatch.setattr(audit, "_load_relation_history", after_first_read)
    with ThreadPoolExecutor(max_workers=1) as executor:
        capturing = executor.submit(_capture, operator, project_id)
        try:
            assert reached.wait(10)
            with db.get_conn() as conn:
                conn.execute("UPDATE projects SET event_seq = 1 WHERE id = ?", (project_id,))
                conn.execute("UPDATE steps SET description = 'late', reconciliation_required = 1 "
                             "WHERE project_id = ? AND id = 's038'", (project_id,))
                _insert_steps(conn, project_id, [("s099", "late", 0)])
        finally:
            committed.set()
        frozen = capturing.result(timeout=10)
    assert frozen["cutoff"]["event_seq"] == 0
    first = _page(operator, project_id, frozen["snapshot"], "open_work").json()
    assert first["total"] == 40 and first["next_cursor"]
    with db.get_conn() as conn:
        conn.execute("UPDATE steps SET description = 'changed again' WHERE project_id = ? AND id = 's039'", (project_id,))
        _insert_steps(conn, project_id, [("s004a", "interleaving new ID", 0)])
    second = _page(operator, project_id, frozen["snapshot"], "open_work", first["next_cursor"]).json()
    assert second["cutoff"] == first["cutoff"] and second["next_cursor"] is None
    assert [row["id"] for row in first["items"] + second["items"]] == [f"s{i:03d}" for i in range(40)]
    assert all(row["description_excerpt"] == "original" for row in second["items"])
    fresh = _capture(operator, project_id)
    assert fresh["cutoff"]["event_seq"] == 1
    quar, _ = _drill(operator, fresh, "quarantines", expected_total=1)
    assert quar[0]["id"] == "s038"


def test_review_audit_is_session_project_class_and_copy_bound_and_capacity_is_explicit(clients, copies, monkeypatch):
    internal, operator = clients
    project_id, other, legacy = _project(internal), _project(internal, "other"), _project(internal, "legacy")
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, project_id)
        _enroll(conn, other)
        _insert_steps(conn, project_id, ((f"s{i:03d}", "open", 0) for i in range(40)))
    capture = _capture(operator, project_id)
    snapshot = capture["snapshot"]
    first = _page(operator, project_id, snapshot, "open_work").json()
    cursor = first["next_cursor"]
    assert cursor is not None
    assert _page(operator, project_id, snapshot, "quarantines", cursor).status_code == 404
    tampered = ("A" if cursor[0] != "A" else "B") + cursor[1:]
    assert _page(operator, project_id, snapshot, "open_work", tampered).status_code == 404
    assert _page(operator, other, snapshot, "open_work", cursor).status_code == 404
    second = _capture(operator, project_id)["snapshot"]
    assert _page(operator, project_id, second, "open_work", cursor).status_code == 404
    assert operator.post(_capture_path(legacy)).status_code == 404
    assert _page(internal, project_id, snapshot, "open_work").status_code == 403
    assert internal.post(_capture_path(project_id)).status_code == 403
    with closing(TestClient(app, base_url="https://testserver")) as anonymous:
        assert _page(anonymous, project_id, snapshot, "open_work").status_code == 401
        assert anonymous.post(_capture_path(project_id)).status_code == 401
    # A separate valid session to the same user cannot access the first session's copy.
    old_token = operator.cookies.get(SESSION_COOKIE_NAME)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO sessions (token, user_id, created_at, expires_at) "
                     "SELECT 'different-test-session', user_id, created_at, expires_at FROM sessions WHERE token = ?",
                     (old_token,))
    with closing(TestClient(app, base_url="https://testserver", cookies={
        SESSION_COOKIE_NAME: "different-test-session",
    })) as other_session:
        assert _page(other_session, project_id, snapshot, "open_work").status_code == 404
        assert other_session.get(f"/projects/{project_id}/review/v1").status_code == 200
    with copies.capture_slot():
        response = operator.post(_capture_path(project_id))
        assert response.status_code == 503 and response.json()["detail"]["code"] == "PROJECT_REVIEW_AUDIT_CAPACITY"
    with monkeypatch.context() as limited:
        limited.setattr(audit, "_AUDIT_COPY_ROWS", 1)
        assert operator.post(_capture_path(project_id)).status_code == 503
    _capture(operator, project_id)
    _capture(operator, project_id)
    assert operator.post(_capture_path(project_id)).status_code == 503
    saved_clock = audit.monotonic
    monkeypatch.setattr(audit, "monotonic", lambda: saved_clock() + audit.AUDIT_COPY_TTL_SECONDS + 1)
    assert _page(operator, project_id, snapshot, "open_work").status_code == 404
    rebound = _capture(operator, project_id)["snapshot"]
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET created_at = ? WHERE id = ?", (_START, project_id))
    assert _page(operator, project_id, rebound, "open_work").status_code == 404


def test_review_audit_page_cost_is_two_indexed_reads_and_no_source_scan(clients, copies, monkeypatch):
    internal, operator = clients
    cuts = []
    for count in (128, 30_000):
        project_id = _project(internal, f"bench-{count}")
        with db.get_conn() as conn:
            conn.execute("BEGIN IMMEDIATE")
            _enroll(conn, project_id)
            _insert_errors(conn, project_id, ((f"f{i:05d}", "retained failure",) for i in range(count)))
        capture = _capture(operator, project_id)
        cursor = copies._encode_cursor(capture["snapshot"], "unsuperseded_errors", f"f{count - 40:05d}")
        cuts.append((project_id, capture["snapshot"], cursor, count))
    traces = []

    @contextmanager
    def counted_conn():
        with db.get_conn() as conn:
            entries = []
            vm_steps = 0

            def vm_step():
                nonlocal vm_steps
                vm_steps += 1
                return 0

            conn.set_authorizer(lambda op, table, *_: (
                sqlite3.SQLITE_DENY if op == sqlite3.SQLITE_READ and table not in {"projects", "project_review_membership"}
                else sqlite3.SQLITE_OK
            ))
            conn.set_trace_callback(entries.append)
            conn.set_progress_handler(vm_step, 1)
            yield conn
            conn.set_trace_callback(None)
            conn.set_progress_handler(None, 0)
            # Complete the explicit transaction so trace/counts cover only page-binding SQL.
            reads = [sql for sql in entries if sql.startswith("SELECT ")]
            plans = [conn.execute("EXPLAIN QUERY PLAN " + sql).fetchone()[3] for sql in reads]
            traces.append((vm_steps, plans))

    lookups = 0
    key = audit._ROW_ID

    def counted_key(row):
        nonlocal lookups
        lookups += 1
        return key(row)

    monkeypatch.setattr(router, "get_conn", counted_conn)
    monkeypatch.setattr(audit, "_ROW_ID", counted_key)
    for project_id, snapshot, cursor, count in cuts:
        timings = []
        measurements = []
        seeks = []
        for _ in range(20):
            lookups = 0
            started = perf_counter()
            response = _page(operator, project_id, snapshot, "unsuperseded_errors", cursor)
            timings.append((perf_counter() - started) * 1000)
            assert response.status_code == 200, response.text
            vm_steps, plans = traces.pop()
            assert len(plans) == 2 and all(
                "SEARCH" in plan and ("(project_id=?)" in plan or "(id=?)" in plan) for plan in plans
            )
            assert vm_steps <= 64 and 0 < lookups <= count.bit_length() + 1
            seeks.append(lookups)
            data = response.json()
            assert len(data["items"]) == audit.AUDIT_PAGE_ROWS
            assert data["items"][0]["id"] == f"f{count - 39:05d}"
            measurements.append(vm_steps)
        print(f"P11 audit {count:>5} rows, late 32-row page: 2 indexed SELECTs, "
              f"{min(measurements)}–{max(measurements)} SQLite VM steps, {max(seeks)} key comparisons, "
              f"median {median(timings):.3f} ms HTTP")
