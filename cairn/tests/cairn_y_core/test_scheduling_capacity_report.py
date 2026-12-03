"""Scheduling-read evidence capacity reports against temp SQLite and in-process HTTP."""

from contextlib import closing
import json

import pytest

from cairn.server import db, evidence

from test_dispatcher_project_review import _dispatcher, _review_status, advance_review_retry_clock
from test_dispatcher_project_review_races import _poll, _responses, no_external_transport
from test_execution_reconciliation import _operator_client
from test_project_review_admission import _authority, _enrolled, _ledger, _project, client as server, clock
from test_project_review_capacity import _capacity_denial, _enable_evidence, _saved_capacity


def test_scheduling_read_records_measured_capacity_hold_without_claim(tmp_path, server, clock):
    project_id = _enrolled(server)
    path = f"/projects/{project_id}"
    with closing(_operator_client()) as operator:
        _enable_evidence(operator, project_id)
        with db.get_conn() as conn:
            conn.executemany(
                "INSERT INTO facts (id, project_id, description) VALUES (?, ?, 'Inert observation')",
                ((f"bulk-{i:05d}", project_id) for i in range(8190)),
            )
        loop, transport = _dispatcher(tmp_path, server)
        summary = _poll(loop)
        assert summary.status == "active" and not summary.project_review_held
        before = _authority(project_id)
        assert _ledger(project_id).state == "observed"
        transport.requests.clear()

        loop._dispatch_available([summary])

        saved = _saved_capacity(project_id)
        assert saved is not None, "a scheduling-read refusal must record its measured reason"
        read, denial = transport.requests
        assert (read.request.method, read.url, read.status_code) == ("GET", loop.client._url(path), 413)
        assert denial.request.method == "POST" and denial.url == loop.client._url(path + "/scheduling/capacity-report")
        report = json.loads(denial.request.body)
        assert report == read.json()["detail"]["capacity_report"]
        basis = _capacity_denial(denial)
        assert (basis["source"], basis["component"], basis["observed_value"], basis["limit"]) == (
            "scheduling_read", "evidence_entries", 8193, 8192,
        )
        assert basis["item_count"] == 8193 and not basis["is_lower_bound"]
        assert all(basis[key] is None for key in ("execution_id", "generation", "snapshot_sha256"))
        assert json.loads(saved[-1])["capacity"] == basis
        assert _authority(project_id) == before and not before["executions"]
        assert not loop.executor.queued and loop.decision_recovery.load(project_id) is None
        assert _ledger(project_id).fresh_claims_since_coverage == 0
        assert _review_status(loop)[0]["hold_persisted"] is True
        assert not loop._try_dispatch_project(summary) and len(transport.requests) == 2
        result = operator.get(path + "/review/v1")
        assert result.status_code == 200, result.text
        [hold] = result.json()["holds"]
        assert hold["reason"] == "context_capacity_exhausted" and hold["basis"]["capacity"] == basis
        assert operator.post(path + "/scheduling/capacity-report", json=report).status_code == 403
        # Redelivery is current but cannot append another hold or create authority.
        assert _capacity_denial(server.post(path + "/scheduling/capacity-report", json=report)) == basis
        assert tuple(_saved_capacity(project_id)) == tuple(saved) and _authority(project_id) == before
        loop.client.close()


@pytest.mark.parametrize("case", ["untyped-413", "changed-measurement", "stale-epoch", "now-fits", "ungoverned"])
def test_scheduling_capacity_report_cannot_latch_an_unverified_or_ungoverned_hold(
    tmp_path, server, clock, advance_review_retry_clock, monkeypatch, case,
):
    project_id = _project(server) if case == "ungoverned" else _enrolled(server)
    with closing(_operator_client()) as operator:
        _enable_evidence(operator, project_id)
    monkeypatch.setattr(evidence, "_MAX_EVIDENCE_OUTPUT_ENTRIES", 2)
    if case == "untyped-413":
        def unmeasured_refusal(*_args, **_kwargs):
            raise evidence._projection_too_large()  # Same 413/code, but no typed measurement.

        monkeypatch.setattr(evidence, "build_evidence_view", unmeasured_refusal)
    loop, transport = _dispatcher(tmp_path, server)
    summary = _poll(loop)
    before = _authority(project_id)
    transport.requests.clear()
    deliver = transport.send

    def send(request, **kwargs):
        if request.url.endswith("/capacity-report"):
            assert _saved_capacity(project_id) is None  # The scheduling GET itself did not write a hold.
            if case == "now-fits":
                monkeypatch.setattr(evidence, "_MAX_EVIDENCE_OUTPUT_ENTRIES", 3)
            if case in {"changed-measurement", "stale-epoch"}:
                report = json.loads(request.body)
                if case == "changed-measurement":
                    report["measurement"]["observed_value"] += 1
                else:
                    report["project_epoch"] += 1
                request.body = json.dumps(report).encode()
                request.headers["Content-Length"] = str(len(request.body))
        return deliver(request, **kwargs)

    monkeypatch.setattr(transport, "send", send)
    loop._dispatch_available([summary])
    read, *reports = transport.requests
    assert read.request.method == "GET" and read.status_code == 413
    assert read.json()["detail"]["code"] == "EVIDENCE_PROJECTION_TOO_LARGE"
    if case == "untyped-413":
        assert "capacity_report" not in read.json()["detail"] and reports == []
    else:
        [result] = reports
        assert result.request.method == "POST" and result.url.endswith("/scheduling/capacity-report")
        if case == "ungoverned":
            assert result.status_code == 204
        else:
            assert _capacity_denial(result, persisted=False)["reason"] == "capacity_basis_unverified"
    assert _saved_capacity(project_id) is None and _authority(project_id) == before
    assert not loop.executor.queued
    if case == "now-fits":
        healthy = _poll(loop)
        loop._contain_project_reviews([healthy])
        loop._dispatch_available([healthy])
        assert not _responses(transport, "/claim") and not _responses(transport, "/status")
        assert _review_status(loop)[0]["retry_after_seconds"] == 2
        advance_review_retry_clock(2)
        loop._dispatch_available([_poll(loop)])
        recovered, = _responses(transport, "/decisions/claim")
        assert recovered.status_code == 200 and recovered.headers["X-Rabbit-Receipt-Replayed"] == "false"
        assert len(loop.executor.queued) == 1 and _ledger(project_id).fresh_claims_since_coverage == 1
        assert not _review_status(loop) and _saved_capacity(project_id) is None
        assert len(_responses(transport, "/capacity-report")) == 1 and not _responses(transport, "/status")
    loop.client.close()
