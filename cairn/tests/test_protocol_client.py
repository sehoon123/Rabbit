from __future__ import annotations

import logging
from unittest.mock import MagicMock, Mock

from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity, ExecuteIdentity


def test_client_applies_default_timeout_to_all_requests() -> None:
    client = CairnClient("http://cairn.example")

    json_response = Mock(status_code=200, headers={}, text="")
    client._http.request = Mock(return_value=json_response)
    client._request_json("GET", "/projects", None, None)

    snapshot_response = Mock(status_code=200, content=b"snapshot")
    artifact_response = Mock(status_code=200)
    artifact_response.iter_content.return_value = [b"artifact"]
    client._http.get = Mock(side_effect=[snapshot_response, artifact_response])
    identity = DecisionIdentity(
        "execution-1", 1, 1, "2099-01-01T00:00:00Z", 1, 1, 1, "sha256",
    )
    client.get_decision_snapshot("project-1", identity)
    client.get_artifact_content("project-1", "artifact-1")

    assert client._http.request.call_args.kwargs["timeout"] == (5, 60)
    assert [call.kwargs["timeout"] for call in client._http.get.call_args_list] == [
        (5, 60),
        (5, 60),
    ]


def test_scheduler_state_report_uses_internal_authenticated_request() -> None:
    client = CairnClient("http://cairn.example", internal_token="internal-secret")
    response = Mock(status_code=200, headers={}, text="")
    client._http.request = Mock(return_value=response)
    state = {"reported_at": "2026-01-01T00:00:00Z", "decide_queue": []}

    result = client.report_scheduler_state(state)

    assert result.ok
    client._http.request.assert_called_once_with(
        "POST",
        "http://cairn.example/scheduler/state",
        json=state,
        headers={"X-Cairn-Internal-Token": "internal-secret"},
        timeout=(5, 60),
        allow_redirects=False,
    )


def test_step_heartbeat_uses_an_isolated_http_session(monkeypatch, caplog) -> None:
    client = CairnClient("http://cairn.example", internal_token="internal-secret")
    client._http = Mock()
    response = Mock(status_code=200, headers={}, text="")
    heartbeat_http = MagicMock()
    heartbeat_http.__enter__.return_value = heartbeat_http
    heartbeat_http.request.return_value = response
    session_factory = Mock(return_value=heartbeat_http)
    monkeypatch.setattr("cairn.dispatcher.protocol.client.requests.Session", session_factory)
    monkeypatch.setattr(client, "_typed", lambda result, _model: result)
    caplog.set_level(logging.INFO, logger="cairn.dispatcher.protocol.client")
    identity = ExecuteIdentity("execution-1", 0, 2, "2099-01-01T00:00:00Z")

    result = client.heartbeat_step("project-1", "step-1", "worker-1", identity)

    assert result.status_code == 200
    client._http.request.assert_not_called()
    heartbeat_http.request.assert_called_once_with(
        "POST",
        "http://cairn.example/projects/project-1/steps/step-1/heartbeat",
        json={"worker": "worker-1"},
        headers={
            "X-Rabbit-Execution-Id": "execution-1",
            "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": "2",
            "X-Cairn-Internal-Token": "internal-secret",
        },
        timeout=(5, 60),
        allow_redirects=False,
    )
    assert "execute heartbeat succeeded" in caplog.text
    assert "execution_id=execution-1" in caplog.text
