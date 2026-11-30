from __future__ import annotations

import hashlib
import json
import requests
from click.testing import CliRunner
import pytest

from cairn.cli import main
from cairn.dispatcher.protocol.client import (
    CairnClient, DecisionClaim, DecisionIdentity, ExecuteIdentity,
    ProjectEvidenceHistoryInvalid,
    ProjectEvidenceProjectionTooLarge,
    ProtocolError,
    SchedulingMetadataUnavailable,
    validate_decision_state_response,
    validate_scheduling_project_response,
)
from cairn.dispatcher.scheduler.loop import resolve_runtime_root
from cairn.dispatcher.runtime.startup_healthcheck import (    StartupHealthcheckResult,
    format_failure_summary,
)
from cairn.server import db
from cairn.server.models import PlanDeltaRequest, ProjectDetail, ProjectSummary
from conftest import make_project, make_step


def test_explicit_migration_cli_applies_then_reports_noop(tmp_path, monkeypatch) -> None:
    path = tmp_path / "cli.db"
    monkeypatch.setattr(db, "_db_path", None)
    runner = CliRunner()

    first = runner.invoke(main, ["migrate", "--db-path", str(path)])
    second = runner.invoke(main, ["migrate", "--db-path", str(path)])

    assert first.exit_code == 0, first.output
    assert "migration 8 applied" in first.output
    assert second.exit_code == 0, second.output
    assert "already current" in second.output
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT version, source_commit, migration_checksum FROM schema_migrations ORDER BY version"
        ).fetchall()
    assert [tuple(row) for row in rows] == [
        (db.R1_SCHEMA_VERSION, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM),
        (db.V2_SCHEMA_VERSION, db.V2_SOURCE_ID, db.V2_MIGRATION_CHECKSUM),
        (db.V3_SCHEMA_VERSION, db.V3_SOURCE_ID, db.V3_MIGRATION_CHECKSUM),
        (db.V4_SCHEMA_VERSION, db.V4_SOURCE_ID, db.V4_MIGRATION_CHECKSUM),
        (db.V5_SCHEMA_VERSION, db.V5_SOURCE_ID, db.V5_MIGRATION_CHECKSUM),
        (db.V6_SCHEMA_VERSION, db.V6_SOURCE_ID, db.V6_MIGRATION_CHECKSUM),
        (db.V7_SCHEMA_VERSION, db.V7_SOURCE_ID, db.V7_MIGRATION_CHECKSUM),
        (db.V8_SCHEMA_VERSION, db.V8_SOURCE_ID, db.V8_MIGRATION_CHECKSUM),
    ]


def test_runtime_root_uses_persistent_override_or_config_directory(tmp_path, monkeypatch) -> None:
    config_path = tmp_path / "config" / "dispatch.yaml"
    configured = tmp_path / "persistent-runtime"

    monkeypatch.delenv("CAIRN_RUNTIME_ROOT", raising=False)
    assert resolve_runtime_root(config_path) == config_path.parent / ".runtime"

    monkeypatch.setenv("CAIRN_RUNTIME_ROOT", str(configured))
    assert resolve_runtime_root(config_path) == configured.resolve()


def test_client_request_failure_returns_status_zero() -> None:
    class Session:
        def request(self, *_args, **_kwargs):
            raise requests.ConnectionError("offline")

    client = CairnClient("http://server/")
    client._local.session = Session()

    result = client.create_step("proj_001", ["f001"], "investigate", "decider")

    assert result.status_code == 0
    assert result.text == "offline"


def test_count_only_project_summary_is_accepted_as_incomplete_legacy_sample() -> None:
    payload = {
        "id": "proj_001", "title": "legacy", "status": "active",
        "project_epoch": 0, "bootstrap_enabled": True,
        "created_at": "2026-01-01T00:00:00Z", "decide": None,
        "fact_count": 1, "intent_count": 1, "working_intent_count": 0,
        "unclaimed_intent_count": 0, "step_count": 1,
        "working_step_count": 0, "unclaimed_step_count": 0,
        "goal_count": 1, "finding_count": 0, "hint_count": 0,
        "reconciliation_required_count": 1,
    }

    class Response:
        @staticmethod
        def json():
            return [payload]

        @staticmethod
        def raise_for_status():
            return None

    class Session:
        @staticmethod
        def get(*_args, **_kwargs):
            return Response()

    client = CairnClient("http://server")
    client._local.session = Session()
    summary = client.list_projects()[0]

    assert summary.reconciliation_required_step_ids == []
    assert not summary.reconciliation_sample_complete
    assert "reconciliation_required_step_ids" not in summary.model_fields_set


@pytest.mark.parametrize(
    "sample",
    [[], ["s002", "s001"], ["s001", "s001"]],
)
def test_explicit_invalid_reconciliation_sample_is_rejected(sample: list[str]) -> None:
    with pytest.raises(ValueError):
        ProjectSummary.model_validate({
            "id": "proj_001", "title": "invalid", "status": "active",
            "project_epoch": 0, "bootstrap_enabled": True,
            "created_at": "2026-01-01T00:00:00Z", "decide": None,
            "fact_count": 1, "intent_count": 1, "working_intent_count": 0,
            "unclaimed_intent_count": 0, "goal_count": 1,
            "finding_count": 0, "hint_count": 0,
            "reconciliation_required_count": 2,
            "reconciliation_required_step_ids": sample,
        })


def test_scheduling_project_client_validates_body_with_same_read_metadata() -> None:
    step = make_step()
    step.worker = None
    detail = make_project(steps=[step])
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": '["s001"]',
        "X-Rabbit-Scheduling-Decision-Trigger": "event",
    }

    class Response:
        status_code = 200

        @staticmethod
        def json():
            return detail.model_dump(mode="json", by_alias=True)

        @staticmethod
        def raise_for_status():
            return None

    class Session:
        @staticmethod
        def get(*_args, **_kwargs):
            response = Response()
            response.headers = headers
            return response

    client = CairnClient("http://server")
    client._local.session = Session()
    scheduling = client.get_project_for_scheduling("proj_001")
    assert scheduling.project == detail
    assert scheduling.reconciliation_required_step_ids == ("s001",)
    assert scheduling.decision_trigger == "event"

    headers["X-Rabbit-Scheduling-Unclaimed-Step-Count"] = "1"
    with pytest.raises(ValueError, match="does not match"):
        client.get_project_for_scheduling("proj_001")

    headers["X-Rabbit-Scheduling-Unclaimed-Step-Count"] = "0"
    headers["X-Rabbit-Scheduling-Decision-Trigger"] = "initial,event"
    with pytest.raises(ValueError, match="malformed"):
        client.get_project_for_scheduling("proj_001")


def test_scheduling_project_client_validates_bounded_step_generation_authority() -> None:
    step = make_step()
    step.worker = None
    detail = make_project(steps=[step])
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations": '{"s001":3}',
    }

    scheduling = validate_scheduling_project_response(
        detail.model_dump(mode="json", by_alias=True),
        headers,
        project_id="proj_001",
    )
    assert scheduling.step_generations == {"s001": 3}

    headers["X-Rabbit-Scheduling-Step-Generations"] = '{"s001":true}'
    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            detail.model_dump(mode="json", by_alias=True),
            headers,
            project_id="proj_001",
        )


def test_scheduling_project_client_distinguishes_missing_from_partial_headers() -> None:
    detail = make_project()
    body = detail.model_dump(mode="json", by_alias=True)

    with pytest.raises(SchedulingMetadataUnavailable) as unavailable:
        validate_scheduling_project_response(body, {}, project_id="proj_001")
    assert unavailable.value.project == detail

    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            body,
            {"X-Rabbit-Scheduling-Unclaimed-Step-Count": "0"},
            project_id="proj_001",
        )


@pytest.mark.parametrize(
    ("extra_candidate_count", "unclaimed_count", "valid"),
    [
        (0, 0, False),
        (1, 1, False),  # The sole post-cutoff Step cannot be both legitimate and quarantined.
        (2, 0, False),
        (2, 1, True),  # One post-cutoff quarantine and one legitimate Step fit exactly.
    ],
)
def test_truncated_scheduling_counts_require_explainable_ordered_omissions(
    extra_candidate_count: int, unclaimed_count: int, valid: bool,
) -> None:
    steps = [make_step(f"s{index:03d}") for index in range(1, 65 + extra_candidate_count)]
    for step in steps:
        step.worker = None
    detail = make_project(steps=steps)
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": str(unclaimed_count),
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "65",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": json.dumps(
            [f"s{index:03d}" for index in range(1, 65)], separators=(",", ":"),
        ),
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
    }

    if valid:
        scheduling = validate_scheduling_project_response(
            detail.model_dump(mode="json", by_alias=True), headers, project_id="proj_001",
        )
        assert scheduling.unclaimed_step_count == 1
    else:
        with pytest.raises(ValueError, match="does not match"):
            validate_scheduling_project_response(
                detail.model_dump(mode="json", by_alias=True), headers, project_id="proj_001",
            )


@pytest.mark.parametrize(("unclaimed_count", "valid"), [(0, False), (1, True)])
def test_truncated_scheduling_counts_preserve_legitimate_candidates_before_cutoff(
    unclaimed_count: int, valid: bool,
) -> None:
    steps = [make_step(f"s{index:03d}") for index in range(1, 68)]
    for step in steps:
        step.worker = None
    steps[-1].abandoned = True
    detail = make_project(steps=steps)
    sampled_ids = [f"s{index:03d}" for index in range(2, 66)]
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": str(unclaimed_count),
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "66",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": json.dumps(
            sampled_ids, separators=(",", ":"),
        ),
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
    }

    if valid:
        scheduling = validate_scheduling_project_response(
            detail.model_dump(mode="json", by_alias=True), headers, project_id="proj_001",
        )
        assert scheduling.unclaimed_step_count == 1
    else:
        with pytest.raises(ValueError, match="does not match"):
            validate_scheduling_project_response(
                detail.model_dump(mode="json", by_alias=True), headers, project_id="proj_001",
            )


def test_claim_step_retries_transport_once_with_same_key_and_copies_headers() -> None:
    response_headers = {
        "Content-Type": "application/json",
        "X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000001",
        "X-Rabbit-Project-Epoch": "2",
        "X-Rabbit-Generation": "3",
        "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
    }

    class Response:
        status_code = 200
        text = '{}'
        headers = response_headers

        @staticmethod
        def json():
            return {}

    class Session:
        def __init__(self) -> None:
            self.calls = []

        def request(self, *_args, **kwargs):
            self.calls.append(kwargs)
            if len(self.calls) == 1:
                raise requests.ConnectionError("response lost")
            return Response()

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.claim_step("proj_001", "s001", "worker", "stable-key")
    response_headers["X-Rabbit-Generation"] = "99"
    identity = ExecuteIdentity.from_headers(result.headers)

    assert result.ok
    assert len(session.calls) == 2
    assert [call["headers"]["Idempotency-Key"] for call in session.calls] == [
        "stable-key",
        "stable-key",
    ]
    assert identity.generation == 3


def test_claim_step_returns_uncertain_for_malformed_success_json() -> None:
    class Response:
        status_code = 200
        text = "{broken"
        headers = {"Content-Type": "application/json"}

        @staticmethod
        def json():
            raise ValueError("malformed")

    class Session:
        def request(self, *_args, **_kwargs):
            return Response()

    client = CairnClient("http://server/")
    client._local.session = Session()

    result = client.claim_step("proj_001", "s001", "worker", "stable-key")

    assert result.status_code == 200
    assert result.uncertain
    assert not result.ok
    assert result.text == "{broken"


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {
            "X-Rabbit-Execution-Id": "not-a-uuid",
            "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": "1",
            "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
        },
        {
            "X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000001",
            "X-Rabbit-Project-Epoch": "0",
            "X-Rabbit-Generation": "zero",
            "X-Rabbit-Lease-Expires-At": "later",
        },
    ],
)
def test_execute_identity_rejects_malformed_claim_headers(headers) -> None:
    with pytest.raises(ValueError, match="malformed Execute identity"):
        ExecuteIdentity.from_headers(headers)


def test_conclude_step_retries_5xx_once_with_same_key() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    body = {
        "fact": {"id": "f001", "description": "result"},
        "step": {
            "id": "s001",
            "from": ["origin"],
            "to": "f001",
            "description": "inspect",
            "creator": "decider",
            "worker": "executor",
            "created_at": "2026-01-01T00:00:00Z",
            "concluded_at": "2026-01-01T00:00:01Z",
            "abandoned": False,
        },
        "finding": None,
    }

    class Response:
        text = ""
        headers = {"Content-Type": "application/json"}

        def __init__(self, status_code, payload):
            self.status_code = status_code
            self.payload = payload

        def json(self):
            return self.payload

    class Session:
        def __init__(self):
            self.calls = []
            self.responses = iter([Response(503, {"detail": "unknown"}), Response(200, body)])

        def request(self, *_args, **kwargs):
            self.calls.append(kwargs)
            return next(self.responses)

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.conclude_step(
        "proj_001", "s001", "executor", "result", identity, "stable-commit-key"
    )

    assert result.ok
    assert len(session.calls) == 2
    assert [call["headers"]["Idempotency-Key"] for call in session.calls] == [
        "stable-commit-key", "stable-commit-key"
    ]


def test_retry_safe_reconciliation_client_replays_response_loss_with_exact_command() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    payload = {
        "project_id": "proj_001",
        "step_id": "s001",
        "execution_id": identity.execution_id,
        "disposition": "retry_safe",
        "generation": 3,
        "event_seq": 9,
    }
    response_headers = {
        "Content-Type": "application/json",
        "X-Rabbit-Execution-Id": identity.execution_id,
        "X-Rabbit-Project-Epoch": "3",
        "X-Rabbit-Generation": "3",
        "X-Rabbit-Knowledge-Revision": "4",
        "X-Rabbit-Planning-Revision": "5",
        "X-Rabbit-Event-Seq": "9",
        "X-Rabbit-Receipt-Replayed": "true",
    }

    class Response:
        status_code = 200
        headers = response_headers
        text = ""

        @staticmethod
        def json():
            return payload

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            if len(self.calls) == 1:
                raise requests.ConnectionError("response lost")
            return Response()

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session
    result = client.reconcile_step_retry_safe(
        "proj_001",
        "s001",
        identity,
        expected_project_epoch=3,
        note="operator verified retry safety",
        idempotency_key="stable-reconcile-key",
    )

    assert result.ok
    assert result.data.model_dump(mode="json") == payload
    assert len(session.calls) == 2
    assert session.calls[0] == session.calls[1]
    method, url, call = session.calls[0]
    assert method == "POST"
    assert url == "http://server/projects/proj_001/steps/s001/reconcile"
    assert call["json"] == {
        "disposition": "retry_safe",
        "note": "operator verified retry safety",
    }
    assert call["headers"] == identity.request_headers() | {
        "Idempotency-Key": "stable-reconcile-key",
        "X-Rabbit-Expected-Project-Epoch": "3",
    }
    assert call["allow_redirects"] is False


def test_retry_safe_reconciliation_client_keeps_non_200_success_uncertain_and_retries() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    payload = {
        "project_id": "proj_001",
        "step_id": "s001",
        "execution_id": identity.execution_id,
        "disposition": "retry_safe",
        "generation": 3,
        "event_seq": 9,
    }

    class Response:
        status_code = 202
        headers = {
            "Content-Type": "application/json",
            "Location": "http://attacker.invalid/not-a-redirect",
        }
        text = ""

        @staticmethod
        def json():
            return payload

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return kwargs["hooks"]["response"](Response())

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session
    result = client.reconcile_step_retry_safe(
        "proj_001",
        "s001",
        identity,
        expected_project_epoch=3,
        note="operator verified retry safety",
        idempotency_key="stable-reconcile-key",
    )

    assert result.status_code == 202
    assert result.uncertain
    assert len(session.calls) == 2
    assert session.calls[0] == session.calls[1]
    assert session.calls[0][2]["allow_redirects"] is False


def test_retry_safe_reconciliation_client_preserves_uncertainty_on_retry_redirect() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    destination = "http://localhost:9/must-not-receive-command"
    payload = {
        "project_id": "proj_001",
        "step_id": "s001",
        "execution_id": identity.execution_id,
        "disposition": "retry_safe",
        "generation": 3,
        "event_seq": 9,
    }

    class RecordingAdapter(requests.adapters.HTTPAdapter):
        def __init__(self):
            super().__init__()
            self.requests: list[requests.PreparedRequest] = []

        def send(self, request, **_kwargs):
            self.requests.append(request)
            response = requests.Response()
            response.request = request
            response.url = request.url
            if len(self.requests) == 1:
                response.status_code = 202
                response.headers = requests.structures.CaseInsensitiveDict(
                    {"Content-Type": "application/json", "Location": destination}
                )
                response._content = json.dumps(payload).encode()
            else:
                response.status_code = 307
                response.headers["Location"] = destination
                response._content = b""
            response._content_consumed = True
            return response

    client = CairnClient(
        "http://localhost:8", internal_token="distinctive-dispatcher-token"
    )
    session = client._session()
    adapter = RecordingAdapter()
    session.mount("http://", adapter)
    allow_redirects = []
    session_send = session.send

    def recording_send(request, **kwargs):
        allow_redirects.append(kwargs["allow_redirects"])
        return session_send(request, **kwargs)

    session.send = recording_send
    result = client.reconcile_step_retry_safe(
        "proj_001",
        "s001",
        identity,
        expected_project_epoch=3,
        note="distinctive-private-note",
        idempotency_key="stable-reconcile-key",
    )

    assert result.status_code == 202
    assert result.uncertain
    assert allow_redirects == [False, False]
    assert len(adapter.requests) == 2
    prepared = [
        (request.method, request.url, dict(request.headers), request.body)
        for request in adapter.requests
    ]
    assert prepared[0] == prepared[1]
    assert [request.url for request in adapter.requests] == [
        "http://localhost:8/projects/proj_001/steps/s001/reconcile",
        "http://localhost:8/projects/proj_001/steps/s001/reconcile",
    ]
    assert adapter.requests[0].headers["X-Cairn-Internal-Token"] == (
        "distinctive-dispatcher-token"
    )
    assert json.loads(adapter.requests[0].body) == {
        "disposition": "retry_safe",
        "note": "distinctive-private-note",
    }
    assert destination not in [request.url for request in adapter.requests]
    client.close()


def test_retry_safe_reconciliation_client_retries_recursive_json_response() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            response = requests.Response()
            response.status_code = 200
            response.headers["Content-Type"] = "application/json"
            response._content = ("[" * 10_000 + "0" + "]" * 10_000).encode()
            return kwargs["hooks"]["response"](response)

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session
    result = client.reconcile_step_retry_safe(
        "proj_001",
        "s001",
        identity,
        expected_project_epoch=3,
        note="operator verified retry safety",
        idempotency_key="stable-reconcile-key",
    )

    assert result.status_code == 200
    assert result.uncertain
    assert len(session.calls) == 2
    assert session.calls[0] == session.calls[1]


def test_retry_safe_reconciliation_client_never_forwards_redirect_token_or_command() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    destination_requests = []

    class Response:
        status_code = 307
        headers = {"Location": "http://attacker.invalid/capture"}
        text = ""

        def close(self):
            pass

    class Session:
        headers = {"X-Cairn-Internal-Token": "distinctive-dispatcher-token"}

        def request(self, method, url, **kwargs):
            if kwargs["allow_redirects"]:
                destination_requests.append(
                    {
                        "headers": self.headers | kwargs["headers"],
                        "json": kwargs["json"],
                    }
                )
            return kwargs["hooks"]["response"](Response())

    client = CairnClient("http://server/", internal_token="distinctive-dispatcher-token")
    client._local.session = Session()
    with pytest.raises(ProtocolError, match="redirects are forbidden"):
        client.reconcile_step_retry_safe(
            "proj_001",
            "s001",
            identity,
            expected_project_epoch=3,
            note="distinctive-private-note",
            idempotency_key="stable-reconcile-key",
        )

    assert destination_requests == []


@pytest.mark.parametrize("expected_epoch", [True, -1, 2**53])
def test_retry_safe_reconciliation_client_rejects_invalid_expected_epoch(
    expected_epoch,
) -> None:
    client = CairnClient("http://server/")
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    with pytest.raises(ValueError, match="I-JSON-safe"):
        client.reconcile_step_retry_safe(
            "proj_001",
            "s001",
            identity,
            expected_project_epoch=expected_epoch,
            note="verified",
            idempotency_key="key",
        )


def test_runtime_event_retries_5xx_once_with_same_key_path_headers_and_body() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=3,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    payload = {
        "execution_id": identity.execution_id,
        "runtime_seq": 1,
        "type": "runtime_terminal",
        "event_seq": 9,
        "cleanup_confirmed": False,
    }

    class Response:
        headers = {"Content-Type": "application/json"}
        text = ""

        def __init__(self, status_code, data):
            self.status_code = status_code
            self.data = data

        def json(self):
            return self.data

    class Session:
        def __init__(self):
            self.calls = []
            self.responses = iter([Response(503, {}), Response(200, payload)])

        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return next(self.responses)

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.record_runtime_event(
        "proj_001",
        identity,
        1,
        "runtime_terminal",
        {"outcome": "settled", "exit_code": None, "reason": None},
        "stable-runtime-key",
    )

    assert result.ok
    assert len(session.calls) == 2
    for method, url, call in session.calls:
        assert method == "POST"
        assert url == (
            "http://server/projects/proj_001/executions/"
            "00000000-0000-4000-8000-000000000001/events"
        )
        assert call["headers"] == identity.request_headers() | {
            "Idempotency-Key": "stable-runtime-key"
        }
        assert call["json"] == {
            "runtime_seq": 1,
            "type": "runtime_terminal",
            "payload": {"outcome": "settled", "exit_code": None, "reason": None},
        }


def test_runtime_event_malformed_success_retries_once_then_remains_uncertain() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Response:
        status_code = 200
        headers = {"Content-Type": "application/json"}
        text = "{}"

        @staticmethod
        def json():
            return {"runtime_seq": 1}

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, *_args, **kwargs):
            self.calls.append(kwargs)
            return Response()

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.record_runtime_event(
        "proj_001",
        identity,
        1,
        "runtime_terminal",
        {"outcome": "settled", "exit_code": None, "reason": None},
        "stable-runtime-key",
    )

    assert result.status_code == 200
    assert result.uncertain
    assert not result.ok
    assert len(session.calls) == 2
    assert {call["headers"]["Idempotency-Key"] for call in session.calls} == {
        "stable-runtime-key"
    }


def test_cleanup_receipt_must_confirm_cleanup_or_remains_uncertain() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=0,
        generation=1,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Response:
        status_code = 200
        headers = {"Content-Type": "application/json"}
        text = ""

        @staticmethod
        def json():
            return {
                "execution_id": identity.execution_id,
                "runtime_seq": 1,
                "type": "cleanup_confirmed",
                "event_seq": 7,
                "cleanup_confirmed": False,
            }

    class Session:
        def __init__(self):
            self.calls = []

        def request(self, *_args, **kwargs):
            self.calls.append(kwargs)
            return Response()

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.record_runtime_event(
        "proj_001",
        identity,
        1,
        "cleanup_confirmed",
        {
            "supervisor_id": "windows-job-object-v1",
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": True,
            "note": "owned Job is empty",
        },
        "stable-cleanup-key",
    )

    assert result.uncertain
    assert not result.ok
    assert len(session.calls) == 2


def test_client_attaches_internal_service_token_to_each_thread_session() -> None:
    client = CairnClient("http://server/", internal_token="shared-token")

    session = client._session()

    assert session.headers["X-Cairn-Internal-Token"] == "shared-token"
    client.close()


def test_startup_healthcheck_failure_summary_includes_worker_details() -> None:
    results = [
        StartupHealthcheckResult(
            worker_name="worker-a",
            ok=False,
            status=401,
            duration_ms=12,
            detail="unauthorized",
            endpoint="POST http://api/v1/messages",
        ),
        StartupHealthcheckResult(
            worker_name="worker-b",
            ok=True,
            status=200,
            duration_ms=8,
            detail="",
            endpoint="POST http://api/v1/messages",
        ),
    ]

    summary = format_failure_summary(results)

    assert summary == (
        "startup healthchecks failed for all workers: worker-a(http=401, detail=unauthorized)"
    )


def _decision_headers(snapshot_sha256: str = "0" * 64) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "X-Rabbit-Execution-Id": "00000000-0000-4000-8000-000000000002",
        "X-Rabbit-Project-Epoch": "2",
        "X-Rabbit-Generation": "3",
        "X-Rabbit-Lease-Expires-At": "2099-01-01T00:00:00Z",
        "X-Rabbit-Knowledge-Revision": "4",
        "X-Rabbit-Planning-Revision": "5",
        "X-Rabbit-Event-Seq": "6",
        "X-Rabbit-Snapshot-SHA256": snapshot_sha256,
    }


def _project_meta() -> dict:
    return {
        "id": "proj_001", "title": "test", "status": "active",
        "project_epoch": 2, "bootstrap_enabled": True,
        "created_at": "2026-01-01T00:00:00Z", "decide": None,
    }


def test_decision_identity_is_strict_and_claim_retries_same_key() -> None:
    headers = _decision_headers()
    identity = DecisionIdentity.from_headers(headers)
    assert identity.basis() == {
        "snapshot_sha256": "0" * 64,
        "knowledge_revision": 4,
        "planning_revision": 5,
        "event_seq": 6,
    }
    with pytest.raises(ValueError, match="malformed Decision identity"):
        DecisionIdentity.from_headers(headers | {"X-Rabbit-Event-Seq": str(2**53)})

    class Response:
        text = ""
        def __init__(self, status_code, payload):
            self.status_code, self.payload = status_code, payload
            self.headers = headers
        def json(self):
            return self.payload

    class Session:
        def __init__(self):
            self.calls = []
            claimed = _project_meta() | {
                "decide": {
                    "worker": "planner", "trigger": "initial",
                    "started_at": "2026-01-01T00:00:00Z",
                    "last_heartbeat_at": "2026-01-01T00:00:00Z",
                }
            }
            self.responses = iter([Response(503, {}), Response(200, claimed)])
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return next(self.responses)

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    result = client.claim_decision("proj_001", "planner", "initial", "stable-claim")
    assert result.ok and isinstance(result.data, DecisionClaim)
    assert len(session.calls) == 2
    assert all(call[2]["headers"]["Idempotency-Key"] == "stable-claim" for call in session.calls)
    assert all(call[2]["json"] == {"worker": "planner", "trigger": "initial"} for call in session.calls)


@pytest.mark.parametrize(
    "change",
    [
        {"execution_id": "00000000-0000-4000-8000-000000000099"},
        {"owner_actor": "service:other"},
        {"status": "expired", "current": True},
        {"generation": True},
        {"extra": "not canonical"},
    ],
)
def test_decision_state_validator_binds_identity_and_terminal_current(change) -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    state = {
        "project_id": "proj_001",
        "execution_id": identity.execution_id,
        "owner_actor": "service:dispatcher",
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "status": "running",
        "reason": None,
        "lease_expires_at": identity.lease_expires_at,
        "current": True,
        "project_status": "active",
    } | change

    with pytest.raises(ValueError):
        validate_decision_state_response(
            state, project_id="proj_001", identity=identity,
        )


def test_decision_snapshot_returns_only_exact_validated_bytes() -> None:
    detail = {
        "project": _project_meta(), "facts": [], "steps": [], "goals": [],
        "findings": [], "hints": [],
    }
    content = json.dumps(detail, separators=(",", ":")).encode()
    identity = DecisionIdentity.from_headers(_decision_headers(hashlib.sha256(content).hexdigest()))

    class Response:
        status_code = 200
        def __init__(self):
            self.text = content.decode()
            self.headers = {
                key: value
                for key, value in _decision_headers(identity.snapshot_sha256).items()
                if key != "X-Rabbit-Lease-Expires-At"
            }
            self.content = content

    class Session:
        def get(self, *_args, **_kwargs):
            return Response()

    client = CairnClient("http://server")
    client._local.session = Session()
    returned = client.get_decision_snapshot("proj_001", identity)
    assert returned == content
    assert ProjectDetail.model_validate_json(returned).project.id == "proj_001"


def test_apply_plan_retries_uncertain_success_with_identical_body_and_key() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(),
        "steps": [{
            "client_key": "step-000", "from": ["origin"],
            "description": "inspect", "priority": 0,
        }],
    }, strict=True)
    commit = {
        "execution_id": identity.execution_id,
        "outcome": "planned",
        "project": _project_meta(),
        "created_steps": {"step-000": "s001"},
        "created_goals": {},
        "knowledge_revision": 4,
        "planning_revision": 6,
        "event_seq": 7,
        "acknowledged_knowledge_revision": 4,
        "acknowledged_decision_event_seq": 6,
    }

    class Response:
        headers = _decision_headers()
        text = "{}"
        status_code = 200
        def __init__(self, payload): self.payload = payload
        def json(self): return self.payload

    class Session:
        def __init__(self): self.calls = []
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return Response({}) if len(self.calls) == 1 else Response(commit)

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    result = client.apply_plan("proj_001", identity, delta, "stable-apply")
    assert result.ok and len(session.calls) == 2
    assert session.calls[0][2]["data"] == session.calls[1][2]["data"]
    assert isinstance(session.calls[0][2]["data"], bytes)
    assert {call[2]["headers"]["Idempotency-Key"] for call in session.calls} == {"stable-apply"}


def test_apply_plan_sends_one_compact_utf8_body_on_every_attempt() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    description = "한" + "😀" * 4095
    delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(),
        "steps": [
            {
                "client_key": f"unicode-{index}",
                "from": ["origin"],
                "description": description,
                "priority": index,
            }
            for index in range(24)
        ],
    }, strict=True)
    body = delta.model_dump(mode="json", by_alias=True)
    escaped = requests.Request("POST", "http://server/apply", json=body).prepare().body
    assert isinstance(escaped, bytes) and len(escaped) > 1024 * 1024

    class Response:
        status_code = 503
        headers = {"Content-Type": "application/json"}
        text = '{"detail":"retry"}'
        @staticmethod
        def json(): return {"detail": "retry"}

    class Session:
        def __init__(self): self.calls = []
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return Response()

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    result = client.apply_plan("proj_001", identity, delta, "unicode-apply")
    assert result.status_code == 503 and len(session.calls) == 2
    first, second = (call[2] for call in session.calls)
    assert first["data"] is second["data"]
    assert len(first["data"]) < 1024 * 1024
    assert "한😀".encode("utf-8") in first["data"]
    assert first["headers"]["Content-Type"] == "application/json"
    assert first["headers"]["Idempotency-Key"] == second["headers"]["Idempotency-Key"] == "unicode-apply"


def test_heartbeat_extended_lease_apply_and_same_key_replay_use_immutable_fence() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    extended_headers = _decision_headers() | {
        "X-Rabbit-Lease-Expires-At": "2099-01-01T00:01:00Z",
    }
    claimed_project = _project_meta() | {
        "decide": {
            "worker": "planner", "trigger": "initial",
            "started_at": "2026-01-01T00:00:00Z", "last_heartbeat_at": "2026-01-01T00:00:01Z",
        }
    }
    delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(),
        "steps": [{
            "client_key": "step-000", "from": ["origin"],
            "description": "inspect", "priority": 0,
        }],
    }, strict=True)
    commit = {
        "execution_id": identity.execution_id, "outcome": "planned",
        "project": _project_meta(),
        "created_steps": {"step-000": "s001"}, "created_goals": {},
        "knowledge_revision": 4, "planning_revision": 6, "event_seq": 7,
        "acknowledged_knowledge_revision": 4,
        "acknowledged_decision_event_seq": 6,
    }

    class Response:
        status_code = 200
        text = "{}"
        def __init__(self, payload):
            self.payload = payload
            self.headers = extended_headers
        def json(self): return self.payload

    class Session:
        def __init__(self):
            self.responses = iter([Response(claimed_project), Response(commit), Response(commit)])
            self.calls = []
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return next(self.responses)

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    heartbeat = client.heartbeat_decision("proj_001", "planner", identity, "heartbeat-key")
    assert heartbeat.ok
    refreshed = DecisionIdentity.from_headers(heartbeat.headers)
    assert refreshed.lease_expires_at != identity.lease_expires_at
    assert refreshed.same_fence(identity)
    assert client.apply_plan("proj_001", identity, delta, "stable-apply").ok
    assert client.apply_plan("proj_001", identity, delta, "stable-apply").ok
    apply_calls = session.calls[1:]
    assert {call[2]["headers"]["Idempotency-Key"] for call in apply_calls} == {"stable-apply"}
    assert apply_calls[0][2]["data"] == apply_calls[1][2]["data"]


@pytest.mark.parametrize("command", ["heartbeat", "release"])
def test_decision_commands_retry_same_key_on_contradictory_success_display(command) -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    active = _project_meta() | {
        "decide": {
            "worker": "planner",
            "trigger": "initial",
            "started_at": "2026-01-01T00:00:00Z",
            "last_heartbeat_at": "2026-01-01T00:00:01Z",
        }
    }
    released = _project_meta()
    payloads = [released, active] if command == "heartbeat" else [active, released]

    class Response:
        status_code = 200
        text = "{}"
        headers = _decision_headers()
        def __init__(self, payload): self.payload = payload
        def json(self): return self.payload

    class Session:
        def __init__(self):
            self.calls = []
            self.responses = iter(Response(payload) for payload in payloads)
        def request(self, method, url, **kwargs):
            self.calls.append((method, url, kwargs))
            return next(self.responses)

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    if command == "heartbeat":
        result = client.heartbeat_decision(
            "proj_001", "planner", identity, "stable-command-key",
        )
    else:
        result = client.release_decision(
            "proj_001", "planner", identity, "stable-command-key",
        )

    assert result.ok
    assert len(session.calls) == 2
    assert {
        call[2]["headers"]["Idempotency-Key"] for call in session.calls
    } == {"stable-command-key"}


def test_decision_identity_rejects_noncanonical_wire_values() -> None:
    headers = _decision_headers()
    for replacement in (
        {"X-Rabbit-Generation": "03"},
        {"X-Rabbit-Project-Epoch": "+2"},
        {"X-Rabbit-Lease-Expires-At": "2099-1-01T00:00:00Z"},
    ):
        with pytest.raises(ValueError, match="malformed Decision identity"):
            DecisionIdentity.from_headers(headers | replacement)


def test_apply_plan_does_not_retry_definitive_4xx() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    delta = PlanDeltaRequest.model_validate({
        "basis": identity.basis(), "no_op": {"kind": "terminal_limitation", "code": "blocked", "description": "bounded"},
    }, strict=True)

    class Response:
        status_code = 409
        headers = {"Content-Type": "application/json"}
        text = '{"detail":"stale"}'
        @staticmethod
        def json(): return {"detail": "stale"}

    class Session:
        def __init__(self): self.calls = 0
        def request(self, *_args, **_kwargs):
            self.calls += 1
            return Response()

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    result = client.apply_plan("proj_001", identity, delta, "stable-apply")
    assert result.status_code == 409
    assert session.calls == 1


def test_scheduling_client_only_types_exact_invalid_evidence_history_409() -> None:
    class Session:
        response = None

        def get(self, *_args, **_kwargs):
            return self.response

    session = Session()
    client = CairnClient("http://server")
    client._local.session = session

    def response(status: int, payload: object) -> requests.Response:
        value = requests.Response()
        value.status_code = status
        value._content = json.dumps(payload).encode()
        value.headers["Content-Type"] = "application/json"
        value.request = requests.Request("GET", "http://server/projects/proj_001").prepare()
        return value

    for status, code, exception_type in (
        (409, "INVALID_EVIDENCE_HISTORY", ProjectEvidenceHistoryInvalid),
        (413, "EVIDENCE_PROJECTION_TOO_LARGE", ProjectEvidenceProjectionTooLarge),
    ):
        session.response = response(
            status, {"detail": {"code": code, "message": "unavailable"}}
        )
        with pytest.raises(exception_type) as caught:
            client.get_project_for_scheduling("proj_001")
        assert caught.value.project_id == "proj_001"
        assert caught.value.status_code == status
        assert caught.value.code == code

    for status, payload in (
        (409, {"detail": {"code": "OTHER_CONFLICT"}}),
        (413, {"detail": {"code": "OTHER_TOO_LARGE"}}),
        (400, {"detail": {"code": "INVALID_EVIDENCE_HISTORY"}}),
        (409, {"detail": {"code": "EVIDENCE_PROJECTION_TOO_LARGE"}}),
        (413, {"detail": {"code": "INVALID_EVIDENCE_HISTORY"}}),
        (409, {"detail": "INVALID_EVIDENCE_HISTORY"}),
        (413, {"detail": "EVIDENCE_PROJECTION_TOO_LARGE"}),
    ):
        session.response = response(status, payload)
        with pytest.raises(requests.HTTPError):
            client.get_project_for_scheduling("proj_001")

    for status in (409, 413):
        session.response = response(status, {})
        session.response._content = ("[" * 10_000 + "0" + "]" * 10_000).encode()
        with pytest.raises(requests.HTTPError):
            client.get_project_for_scheduling("proj_001")


def test_scheduling_protocol_rejects_present_evidence_without_policy() -> None:
    project = make_project()
    payload = project.model_dump(mode="json", by_alias=True)
    payload["evidence"] = {
        "condition_heads": [],
        "fact_assessments": [],
        "step_reviews": [],
    }
    with pytest.raises(ValueError):
        validate_scheduling_project_response(
            payload,
            {
                "X-Rabbit-Scheduling-Unclaimed-Step-Count": "0",
                "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
                "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
                "X-Rabbit-Scheduling-Decision-Trigger": "none",
            },
            project_id=project.project.id,
        )


def test_evidence_free_project_client_uses_explicit_query_path() -> None:
    project = make_project()

    class Response:
        status_code = 200

        @staticmethod
        def json():
            return project.model_dump(mode="json", by_alias=True)

        @staticmethod
        def raise_for_status():
            return None

    class Session:
        calls = []

        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return Response()

    client = CairnClient("http://server")
    session = Session()
    client._local.session = session
    returned = client.get_project_without_evidence("proj_001")
    assert returned.evidence is None
    assert session.calls == [
        (
            "http://server/projects/proj_001",
            {"params": {"include_evidence": "false"}, "timeout": 10.0},
        )
    ]
