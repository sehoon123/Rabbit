from __future__ import annotations

from unittest.mock import Mock

from cairn.dispatcher.protocol.client import CairnClient, DecisionIdentity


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
