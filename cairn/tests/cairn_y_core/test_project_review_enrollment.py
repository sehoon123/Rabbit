from collections.abc import Sequence
import json
import os

from click.testing import CliRunner
import pytest

from cairn.cli import main
from cairn.server import db, project_review_enrollment
from cairn.server.routers import project_review as review_router
from test_project_review_admission import (
    _BEFORE, _DUE, _START, _authority, _claim, _project, _refused, _release, _step, clock,
)
from test_project_review_operator import _bind_evidence, _code, _command, _review_path, clients

pytestmark = pytest.mark.skipif(not hasattr(os, "geteuid"), reason="offline enrollment requires a POSIX database owner")
_ENROLLED = "2026-01-01T00:00:02Z"


@pytest.fixture
def project_id(clients, monkeypatch):
    internal, _ = clients
    monkeypatch.setattr(project_review_enrollment, "utcnow", lambda: _ENROLLED)
    return _project(internal)


def _event_seq(project_id):
    with db.get_conn() as conn:
        return conn.execute("SELECT event_seq FROM projects WHERE id = ?", (project_id,)).fetchone()[0]


def _argv(project_id, seq, *, cut_utc=_START):
    return [
        "enroll-project-review", "--db-path", str(db._db_path), "--project-id", project_id,
        "--coverage-start-event-seq", str(seq), "--coverage-started-utc", cut_utc, "--confirm-dispatch-quiescent",
    ]


def _invoke(argv: Sequence[str]):
    return CliRunner().invoke(main, argv)


def _review_rows(project_id):
    with db.get_conn() as conn:
        return {
            table: [tuple(row) for row in conn.execute(f"SELECT * FROM {table} WHERE project_id = ?", (project_id,))]
            for table in ("project_review_membership", "project_review_clock", "project_review", "project_review_records", "project_review_holds")
        }


def test_enroll_project_review_cli_transitions_unprotected_to_observed_and_refuses_repeat(clients, project_id):
    internal, operator = clients
    path = _review_path(project_id)
    assert operator.get(path).status_code == 404
    assert not any(_review_rows(project_id).values())
    legacy_claim = _claim(internal, project_id, "before-coverage")
    assert legacy_claim.status_code == 200, legacy_claim.text
    assert _release(internal, project_id, legacy_claim, "drained-before-cut").status_code == 200
    seq = _event_seq(project_id)
    assert seq > 0
    before = _authority(project_id)
    argv = _argv(project_id, seq)
    result = _invoke(argv)
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "project_id": project_id, "project_epoch": 0, "event_seq": seq,
        "previous_state": "unprotected", "state": "observed", "review_revision": 0,
        "coverage_start_event_seq": seq, "coverage_started_utc": _START, "enrolled_at": _ENROLLED,
        "fresh_claims_since_coverage": 0,
    }
    enrolled = _review_rows(project_id)
    assert enrolled == {
        "project_review_membership": [(project_id, _ENROLLED)], "project_review_clock": [(project_id, _ENROLLED)],
        "project_review": [(project_id, 0, "observed", _START, seq, 0, _ENROLLED)],
        "project_review_records": [], "project_review_holds": [],
    }
    response = operator.get(path)
    assert response.status_code == 200, response.text
    report = response.json()
    assert (report["state"], report["review_revision"], report["fresh_claims_since_coverage"]) == ("observed", 0, 0)
    assert report["coverage_started_utc"] == _START and report["coverage_start_event_seq"] == seq
    assert report["holds"] == []

    duplicate = _invoke(argv)
    assert duplicate.exit_code == 1 and "membership or head already exists" in duplicate.output
    assert _review_rows(project_id) == enrolled
    assert _authority(project_id) == before


def test_enroll_project_review_cli_refuses_a_moved_cut(clients, project_id):
    internal, operator = clients
    seq = _event_seq(project_id)
    _step(internal, project_id)  # A real event changes the cut after it was read.
    assert _event_seq(project_id) > seq
    before = _authority(project_id)
    result = _invoke(_argv(project_id, seq))
    assert result.exit_code == 1 and "project changed before review enrollment" in result.output
    assert _authority(project_id) == before
    assert not any(_review_rows(project_id).values())
    assert operator.get(_review_path(project_id)).status_code == 404


@pytest.mark.parametrize("existing", ["membership", "head"])
def test_enroll_project_review_cli_will_not_repair_a_partial_overlay(project_id, existing):
    seq = _event_seq(project_id)
    with db.get_conn() as conn:
        if existing == "membership":
            conn.execute("INSERT INTO project_review_membership VALUES (?, ?)", (project_id, _ENROLLED))
        else:
            conn.execute("INSERT INTO project_review VALUES (?, 0, 'observed', ?, ?, 0, ?)",
                         (project_id, _START, seq, _ENROLLED))
    before = _review_rows(project_id)
    result = _invoke(_argv(project_id, seq))
    assert result.exit_code == 1 and "membership or head already exists" in result.output
    assert _review_rows(project_id) == before


@pytest.mark.parametrize("option", ["--db-path", "--coverage-start-event-seq", "--coverage-started-utc", "--confirm-dispatch-quiescent"])
def test_enroll_project_review_cli_requires_explicit_cut_and_quiescence(project_id, option):
    argv = _argv(project_id, _event_seq(project_id))
    index = argv.index(option)
    del argv[index:index + (1 if option == "--confirm-dispatch-quiescent" else 2)]
    result = _invoke(argv)
    assert result.exit_code == 2 and f"Missing option '{option}'" in result.output
    assert not any(_review_rows(project_id).values())


def test_enroll_project_review_cli_refuses_nonowner_even_with_database_access(project_id, monkeypatch):
    uid = db._db_path.stat().st_uid
    monkeypatch.setattr(project_review_enrollment.os, "geteuid", lambda: uid + 1)
    result = _invoke(_argv(project_id, _event_seq(project_id)))
    assert result.exit_code == 1 and "requires the local POSIX database owner" in result.output
    assert not any(_review_rows(project_id).values())


@pytest.mark.parametrize("lease", ["strict_execute", "compatibility_decide", "compatibility_step"])
def test_enroll_project_review_cli_refuses_undrained_leases(clients, project_id, lease):
    internal, _ = clients
    if lease == "strict_execute":
        claim = _claim(internal, project_id, "outstanding-execution", step_id=_step(internal, project_id))
        assert claim.status_code == 200, claim.text
    elif lease == "compatibility_decide":
        claim = internal.post(f"/projects/{project_id}/decide/claim", json={"worker": "inert-decider", "trigger": "manual"})
        assert claim.status_code == 200, claim.text
    else:
        _step(internal, project_id, worker="inert-executor")
    before = _authority(project_id)
    result = _invoke(_argv(project_id, _event_seq(project_id)))
    assert result.exit_code == 1 and "recorded execution or lease that is not drained" in result.output
    assert _authority(project_id) == before
    assert not any(_review_rows(project_id).values())


def test_enroll_project_review_cli_refuses_a_busy_database(project_id):
    argv = _argv(project_id, _event_seq(project_id))
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        result = _invoke(argv)
        assert result.exit_code == 1 and "database is locked" in result.output
    assert not any(_review_rows(project_id).values())


@pytest.mark.parametrize(("trigger", "message"), [
    ("BEFORE INSERT ON project_review BEGIN SELECT RAISE(IGNORE); END", "initial project review head was not written"),
    ("BEFORE INSERT ON project_review_clock BEGIN SELECT RAISE(IGNORE); END", "initial project review clock was not written"),
    ("AFTER INSERT ON project_review BEGIN UPDATE projects SET event_seq = event_seq + 1 WHERE id = NEW.project_id; END",
     "project review enrollment readback mismatch"),
])
def test_enroll_project_review_cli_rolls_back_when_write_or_readback_fails(project_id, trigger, message):
    with db.get_conn() as conn:
        conn.execute(f"CREATE TRIGGER invalid_enrollment {trigger}")
    before = _authority(project_id)
    result = _invoke(_argv(project_id, _event_seq(project_id)))
    assert result.exit_code == 1 and message in result.output
    assert not any(_review_rows(project_id).values())
    assert _authority(project_id) == before


def test_enrollment_day_elapsed_hold_measures_observation_age_until_review_starts(clients, project_id, clock, monkeypatch):
    internal, operator = clients
    monkeypatch.setattr(review_router, "utcnow", clock)
    path = _review_path(project_id)
    result = _invoke(_argv(project_id, _event_seq(project_id)))
    assert result.exit_code == 0, result.output
    evidence_at = "2026-01-01T02:00:00Z"
    evidence_event_seq = _bind_evidence(operator, project_id, "origin", evidence_at, monkeypatch)
    verification = dict(root_incarnation="g001", criterion_id="independent-check",
                        criterion_statement="Fixture evidence meets the predeclared criterion.",
                        evidence_event_seq=evidence_event_seq)
    step_id = _step(internal, project_id)
    clock.now = _BEFORE
    claim = _claim(internal, project_id, "before-elapsed")
    assert claim.status_code == 200, claim.text
    assert _release(internal, project_id, claim, "finish-before-elapsed").status_code == 200
    observed = operator.get(path).json()
    assert (observed["state"], observed["fresh_claims_since_coverage"], observed["holds"]) == ("observed", 1, [])
    revision = observed["review_revision"]
    _code(_command(operator, project_id, "early-start", revision, "review_started"), "PROJECT_REVIEW_COMMAND_REFUSED")
    _code(_command(operator, project_id, "early-verify", revision, "criterion_verified", **verification),
          "PROJECT_REVIEW_COMMAND_REFUSED")
    assert operator.get(path).json() == observed
    root, = observed["root_progress"]["items"]
    assert root["last_verified_progress_at"] is None and root["observation_age_seconds"] == 14399

    clock.now = _DUE
    _refused(_claim(internal, project_id, "at-elapsed", step_id=step_id))
    held = operator.get(path).json()
    assert (held["state"], held["fresh_claims_since_coverage"]) == ("held", 1)
    hold, = held["holds"]
    assert hold["due_at"] == hold["detected_at"] == _DUE
    assert hold["basis"]["anchor_kind"] == "observation_age" and hold["basis"]["anchor_at"] == _START

    revision = held["review_revision"]
    start = _command(operator, project_id, "start", revision, "review_started")
    assert start.status_code == 200, start.text
    verified = _command(operator, project_id, "verify", revision + 1, "criterion_verified", **verification)
    assert verified.status_code == 200, verified.text
    under_review = operator.get(path).json()
    assert under_review["root_progress"]["items"][0]["last_verified_progress_at"] == evidence_at
    closed = _command(operator, project_id, "close", revision + 2, "review_closed", disposition="Evidence reviewed.")
    assert closed.status_code == 200, closed.text
    _refused(_claim(internal, project_id, "after-close", step_id=step_id))
    assert operator.get(path).json()["holds"] == held["holds"]
