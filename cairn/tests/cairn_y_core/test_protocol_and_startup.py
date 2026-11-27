from __future__ import annotations

import requests
from click.testing import CliRunner
import pytest

from cairn.cli import main
from cairn.dispatcher.protocol.client import CairnClient, ExecuteIdentity
from cairn.dispatcher.scheduler.loop import resolve_runtime_root
from cairn.dispatcher.runtime.startup_healthcheck import (    StartupHealthcheckResult,
    format_failure_summary,
)
from cairn.server import db


def test_explicit_migration_cli_applies_then_reports_noop(tmp_path, monkeypatch) -> None:
    path = tmp_path / "cli.db"
    monkeypatch.setattr(db, "_db_path", None)
    runner = CliRunner()

    first = runner.invoke(main, ["migrate", "--db-path", str(path)])
    second = runner.invoke(main, ["migrate", "--db-path", str(path)])

    assert first.exit_code == 0, first.output
    assert "migration 1 applied" in first.output
    assert second.exit_code == 0, second.output
    assert "already current" in second.output
    with db.get_conn() as conn:
        row = conn.execute("SELECT version, source_commit, migration_checksum FROM schema_migrations").fetchone()
    assert tuple(row) == (db.R1_SCHEMA_VERSION, db.R1_SOURCE_COMMIT, db.R1_MIGRATION_CHECKSUM)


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
