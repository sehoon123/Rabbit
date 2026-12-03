"""The final Decide heartbeat must release only an inert, freshly admitted start."""

import pytest
import requests

from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.runtime.process import ProcessResult

from test_dispatcher_project_review import _dispatcher, _hold, _review_status
from test_dispatcher_project_review_races import (
    InertProcess, InertProcessBackend, _poll, _responses, no_external_transport,
)
from test_project_review_admission import _enrolled, _ledger, client as server, clock


@pytest.mark.parametrize("delivery", ["lost-before-hold", "missing-marker", "ambiguous-marker", "fresh"])
def test_decide_pre_start_requires_explicitly_fresh_heartbeat(tmp_path, server, clock, monkeypatch, delivery):
    project_id = _enrolled(server)
    loop, transport = _dispatcher(tmp_path, server)
    loop.config.runtime.prompt_group = "mock"
    summary = _poll(loop)
    assert not summary.project_review_held
    process = InertProcess(while_running=lambda: ProcessResult(1, "", ""))
    loop.container_manager = InertProcessBackend(process)
    # Only the synchronous admission heartbeats participate in this interleaving.
    monkeypatch.setattr(HeartbeatLease, "_run", lambda _lease: None)
    deliver = transport.send
    first_final_reply = None

    def send(request, **kwargs):
        nonlocal first_final_reply
        response = deliver(request, **kwargs)
        if process.at_boundary and request.url.endswith("/heartbeat") and first_final_reply is None:
            assert response.status_code == 200 and response.headers["X-Rabbit-Receipt-Replayed"] == "false"
            first_final_reply = response
            if delivery == "lost-before-hold":
                _hold(clock)  # The heartbeat committed, but the dispatcher has seen neither the reply nor the hold.
                raise requests.ConnectionError("inert transport: final heartbeat reply lost")
            if delivery == "missing-marker":
                del response.headers["X-Rabbit-Receipt-Replayed"]
            elif delivery == "ambiguous-marker":
                response.headers["X-Rabbit-Receipt-Replayed"] = "false, false"
        return response

    monkeypatch.setattr(transport, "send", send)
    assert loop._try_dispatch_project(summary)
    outcome = loop.executor.run_next()
    assert (process.at_boundary, process.launches) == (1, int(delivery == "fresh"))
    assert first_final_reply is not None
    heartbeats = _responses(transport, "/heartbeat")
    if delivery == "lost-before-hold":
        original, replay = heartbeats[-2:]
        assert original is first_final_reply
        assert replay.status_code == 200 and replay.headers["X-Rabbit-Receipt-Replayed"] == "true"
        assert replay.content == original.content
        assert replay.request.headers["Idempotency-Key"] == original.request.headers["Idempotency-Key"]
        assert replay.headers["X-Rabbit-Lease-Expires-At"] == original.headers["X-Rabbit-Lease-Expires-At"]
        assert _ledger(project_id).state == "held" and not _review_status(loop)
    else:
        assert heartbeats[-1] is first_final_reply
        assert _ledger(project_id).state == "observed"
    assert all(reply.headers["X-Rabbit-Receipt-Replayed"] == "false"
               for reply in heartbeats[:heartbeats.index(first_final_reply)])
    assert _ledger(project_id).fresh_claims_since_coverage == 1
    assert not _responses(transport, "/apply")
    if delivery != "fresh":
        assert outcome == "heartbeat_pending"
        saved = loop.decision_recovery.load(project_id)
        assert saved["status"] == "running" and saved["reason"] == "admission_heartbeat_not_fresh"
        assert not _responses(transport, "/release")
    loop.client.close()
