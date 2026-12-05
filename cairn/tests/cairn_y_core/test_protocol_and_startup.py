from __future__ import annotations

import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace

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
    validate_execute_heartbeat_response,
    validate_finish_step_response,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.cleanup_delivery import (
    CleanupDeliveryStore,
    deliver_cleanup_record,
)
from cairn.dispatcher.runtime.cleanup_recovery import (
    reconcile_current_linux_cleanup,
    reconcile_dispatcher_local_cleanup,
    verified_cleanup_payload,
)
from cairn.dispatcher.runtime.decision_recovery import (
    DecisionRecoveryStore, persist_decision_admission_failure,
)
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    DISPATCHER_LOCAL_REAP_SUPERVISOR,
    begin_cleanup_observation,
    cleanup_owner_digest,
    cleanup_payload,
    reconcile_linux_cleanup_observation,
    record_cleanup_observation,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore
from cairn.dispatcher.scheduler.loop import resolve_runtime_root
from cairn.dispatcher.tasks.decide import run_decision_receipt_recovery
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.dispatcher.runtime.startup_healthcheck import (    StartupHealthcheckResult,
    format_failure_summary,
)
from cairn.server import db
from cairn.server.models import (
    DispatcherLocalReapCandidate, FinishStepRequest, PlanDeltaRequest, ProjectDetail, ProjectSummary,
)
from conftest import make_config, make_execute_identity, make_project, make_step


def test_explicit_migration_cli_applies_then_reports_noop(tmp_path, monkeypatch) -> None:
    path = tmp_path / "cli.db"
    monkeypatch.setattr(db, "_db_path", None)
    runner = CliRunner()

    first = runner.invoke(main, ["migrate", "--db-path", str(path)])
    second = runner.invoke(main, ["migrate", "--db-path", str(path)])

    assert first.exit_code == 0, first.output
    assert "migration 23 applied" in first.output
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
        (db.V9_SCHEMA_VERSION, db.V9_SOURCE_ID, db.V9_MIGRATION_CHECKSUM),
        (db.V10_SCHEMA_VERSION, db.V10_SOURCE_ID, db.V10_MIGRATION_CHECKSUM),
        (db.V11_SCHEMA_VERSION, db.V11_SOURCE_ID, db.V11_MIGRATION_CHECKSUM),
        (db.V12_SCHEMA_VERSION, db.V12_SOURCE_ID, db.V12_MIGRATION_CHECKSUM),
        (db.V13_SCHEMA_VERSION, db.V13_SOURCE_ID, db.V13_MIGRATION_CHECKSUM),
        (db.V14_SCHEMA_VERSION, db.V14_SOURCE_ID, db.V14_MIGRATION_CHECKSUM),
        (db.V15_SCHEMA_VERSION, db.V15_SOURCE_ID, db.V15_MIGRATION_CHECKSUM),
        (db.V16_SCHEMA_VERSION, db.V16_SOURCE_ID, db.V16_MIGRATION_CHECKSUM),
        (db.V17_SCHEMA_VERSION, db.V17_SOURCE_ID, db.V17_MIGRATION_CHECKSUM),
        (db.V18_SCHEMA_VERSION, db.V18_SOURCE_ID, db.V18_MIGRATION_CHECKSUM),
        (db.V19_SCHEMA_VERSION, db.V19_SOURCE_ID, db.V19_MIGRATION_CHECKSUM),
        (db.V20_SCHEMA_VERSION, db.V20_SOURCE_ID, db.V20_MIGRATION_CHECKSUM),
        (db.V21_SCHEMA_VERSION, db.V21_SOURCE_ID, db.V21_MIGRATION_CHECKSUM),
        (db.V22_SCHEMA_VERSION, db.V22_SOURCE_ID, db.V22_MIGRATION_CHECKSUM),
        (db.V23_SCHEMA_VERSION, db.V23_SOURCE_ID, db.V23_MIGRATION_CHECKSUM),
    ]


def _execute_heartbeat_headers(identity: ExecuteIdentity) -> dict[str, str]:
    return identity.request_headers() | {
        "X-Rabbit-Lease-Expires-At": identity.lease_expires_at,
        "X-Rabbit-Knowledge-Revision": "0", "X-Rabbit-Planning-Revision": "0",
        "X-Rabbit-Event-Seq": "1", "X-Rabbit-Receipt-Replayed": "true",
    }


def test_execute_heartbeat_keeps_exact_legacy_step_projection() -> None:
    identity = make_execute_identity()
    headers = _execute_heartbeat_headers(identity)
    step = make_step()
    step.last_heartbeat_at = step.created_at
    body = step.model_dump(mode="json", by_alias=True)
    args = {"step_id": step.id, "worker": step.worker, "identity": identity}
    assert validate_execute_heartbeat_response(body, headers, **args) == identity
    assert validate_execute_heartbeat_response(body | {"test_key": None}, headers, **args) == identity
    nullable_text = {"test_key": None, "test_question": None, "test_method": None}
    assert validate_execute_heartbeat_response(body | nullable_text, headers, **args) == identity

    del body["goal_id"]
    with pytest.raises(ValueError, match="heartbeat Step fields are malformed"):
        validate_execute_heartbeat_response(body, headers, **args)


@pytest.mark.parametrize(("mutation", "message"), [
    pytest.param({"test_key": 42}, "test_key", id="key-type"),
    pytest.param({"test_question": True}, "test_question", id="question-type"),
    pytest.param({"test_method": []}, "test_method", id="method-type"),
    pytest.param({"test_condition_fact_ids": "f001"}, "test_condition_fact_ids", id="conditions-type"),
    pytest.param({"test_condition_fact_ids": [1]}, "test_condition_fact_ids", id="condition-id-type"),
    pytest.param({
        "test_key": None, "test_question": None, "test_method": None,
        "test_condition_fact_ids": None,
    }, "test_condition_fact_ids", id="null-conditions"),
    pytest.param({"test_result": "supported"}, "Step (response )?fields are malformed", id="unknown-field"),
    pytest.param({"priority": "0"}, "priority", id="legacy-type"),
])
def test_execute_step_response_validators_reject_malformed_fields(
    mutation: dict[str, object], message: str,
) -> None:
    step = make_step()
    identity = make_execute_identity()
    heartbeat = step.model_dump(mode="json", by_alias=True) | {
        "last_heartbeat_at": step.created_at,
        "test_key": "fixture-ready", "test_question": "Is the fixture ready?",
        "test_method": "Read fixture status", "test_condition_fact_ids": ["f001"],
    }
    finish = FinishStepRequest(outcome_fact_id="f002")
    finished = heartbeat | {"to": finish.outcome_fact_id, "concluded_at": step.created_at}
    with pytest.raises(ValueError, match=message):
        validate_execute_heartbeat_response(
            heartbeat | mutation, _execute_heartbeat_headers(identity),
            step_id=step.id, worker=step.worker, identity=identity,
        )
    with pytest.raises(ValueError, match=message):
        validate_finish_step_response(finished | mutation, step_id=step.id, finish=finish)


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

    with pytest.raises(ValueError, match="ProjectDetail"):
        validate_scheduling_project_response(
            detail.model_dump(mode="json", by_alias=True),
            headers | {
                "X-Rabbit-Scheduling-Step-Generations": '{"s001":0}',
                "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
            },
            project_id="proj_001",
        )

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


def test_marked_complete_generation_map_rejects_missing_or_ordinary_only_shape() -> None:
    quarantined = make_step("s001")
    quarantined.abandoned = True
    ordinary = make_step("s002")
    ordinary.worker = None
    detail = make_project(steps=[quarantined, ordinary])
    body = detail.model_dump(mode="json", by_alias=True)
    base = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": '["s001"]',
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations-Format": "complete-v1",
    }

    with pytest.raises(ValueError, match="contradictory"):
        validate_scheduling_project_response(body, base, project_id="proj_001")
    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            body,
            base | {"X-Rabbit-Scheduling-Step-Generations": '{"s002":3}'},
            project_id="proj_001",
        )


def test_claimable_v2_map_can_exclude_unexposed_stale_step_pointer() -> None:
    stale_public_shape = make_step("s001")
    stale_public_shape.worker = None
    claimable = make_step("s002")
    claimable.worker = None
    detail = make_project(steps=[stale_public_shape, claimable])
    body = detail.model_dump(mode="json", by_alias=True)
    headers = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "1",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "event",
        "X-Rabbit-Scheduling-Step-Generations": '{"s002":4}',
        "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
    }

    scheduling = validate_scheduling_project_response(
        body, headers, project_id="proj_001",
    )
    assert scheduling.unclaimed_step_count == 1
    assert scheduling.authoritative_ordinary_step_generations == {"s002": 4}
    assert scheduling.decision_trigger == "event"

    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            body,
            headers | {"X-Rabbit-Scheduling-Step-Generations": "{}"},
            project_id="proj_001",
        )


def test_claimable_v2_pagination_metadata_is_strict_and_client_echoes_fence() -> None:
    steps = [
        make_step(f"s{index:03d}").model_copy(update={
            "worker": None,
            "priority": 66 - index,
            "created_at": "2026-01-01T00:00:00Z",
        })
        for index in range(1, 66)
    ]
    detail = make_project(steps=steps)
    body = detail.model_dump(mode="json", by_alias=True)
    base = {
        "X-Rabbit-Scheduling-Unclaimed-Step-Count": "65",
        "X-Rabbit-Scheduling-Reconciliation-Required-Count": "0",
        "X-Rabbit-Scheduling-Reconciliation-Required-Step-Ids": "[]",
        "X-Rabbit-Scheduling-Decision-Trigger": "none",
        "X-Rabbit-Scheduling-Step-Generations-Format": "claimable-v2",
        "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq": "7",
        "X-Rabbit-Scheduling-Claim-Receipt-Replay": "route-v1",
    }
    first_headers = base | {
        "X-Rabbit-Scheduling-Step-Generations": json.dumps(
            {step.id: 3 for step in steps[:64]}, separators=(",", ":"),
        ),
        "X-Rabbit-Scheduling-Step-Page-Offset": "0",
        "X-Rabbit-Scheduling-Step-Next-Offset": "64",
    }
    second_headers = base | {
        "X-Rabbit-Scheduling-Step-Generations": '{"s065":3}',
        "X-Rabbit-Scheduling-Step-Page-Offset": "64",
    }

    first = validate_scheduling_project_response(
        body, first_headers, project_id="proj_001",
    )
    second = validate_scheduling_project_response(
        body,
        second_headers,
        project_id="proj_001",
        expected_page_offset=64,
        expected_snapshot_event_seq=7,
    )
    assert first.pagination_supported
    assert first.claim_receipt_replay_supported
    assert first.next_ordinary_step_offset == 64
    assert second.ordinary_step_page_offset == 64
    assert second.claim_receipt_replay_supported
    assert second.authoritative_ordinary_step_generations == {"s065": 3}

    legacy_headers = {
        key: value for key, value in first_headers.items()
        if key not in {
            "X-Rabbit-Scheduling-Step-Page-Offset",
            "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq",
            "X-Rabbit-Scheduling-Step-Next-Offset",
        }
    } | {"X-Rabbit-Scheduling-Step-Generations-Format": "complete-v1"}
    legacy_bounded = validate_scheduling_project_response(
        body,
        legacy_headers,
        project_id="proj_001",
    )
    assert legacy_bounded.generation_map_complete
    assert len(legacy_bounded.authoritative_ordinary_step_generations) == 64
    assert not legacy_bounded.ordinary_admission_complete
    assert len(legacy_bounded.step_generations) == 64
    with pytest.raises(ValueError, match="ProjectDetail"):
        validate_scheduling_project_response(
            body | {"reconciliation_required_step_ids": ["s065"]},
            legacy_headers,
            project_id="proj_001",
        )

    malformed = [
        {key: value for key, value in first_headers.items()
         if key != "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq"},
        {
            key: value for key, value in first_headers.items()
            if key not in {
                "X-Rabbit-Scheduling-Step-Page-Offset",
                "X-Rabbit-Scheduling-Step-Snapshot-Event-Seq",
                "X-Rabbit-Scheduling-Step-Next-Offset",
            }
        },
        first_headers | {"X-Rabbit-Scheduling-Step-Page-Offset": "00"},
        first_headers | {"X-Rabbit-Scheduling-Step-Next-Offset": "63"},
        first_headers | {
            "X-Rabbit-Scheduling-Claim-Receipt-Replay": "future-v2",
        },
        first_headers | {
            "X-Rabbit-Scheduling-Step-Generations": json.dumps(
                {step.id: 3 for step in steps[:63]}, separators=(",", ":"),
            ),
        },
        first_headers | {
            "X-Rabbit-Scheduling-Step-Generations": json.dumps(
                {step.id: 3 for step in [steps[1], steps[0], *steps[2:64]]},
                separators=(",", ":"),
            ),
        },
        first_headers | {
            "X-Rabbit-Scheduling-Step-Generations": (
                "[" * 2_000 + "0" + "]" * 2_000
            ),
        },
    ]
    for headers in malformed:
        with pytest.raises(ValueError, match="malformed"):
            validate_scheduling_project_response(
                body, headers, project_id="proj_001",
            )
    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            body, second_headers, project_id="proj_001",
        )
    with pytest.raises(ValueError, match="ProjectDetail"):
        validate_scheduling_project_response(
            body | {"reconciliation_required_step_ids": ["s065"]},
            second_headers,
            project_id="proj_001",
            expected_page_offset=64,
            expected_snapshot_event_seq=7,
        )
    with pytest.raises(ValueError, match="malformed"):
        validate_scheduling_project_response(
            body,
            second_headers,
            project_id="proj_001",
            expected_page_offset=64,
            expected_snapshot_event_seq=8,
        )

    calls: list[dict | None] = []

    class Response:
        status_code = 200
        headers = second_headers

        @staticmethod
        def json():
            return body

        @staticmethod
        def raise_for_status():
            return None

    class Session:
        @staticmethod
        def get(*_args, **kwargs):
            calls.append(kwargs.get("params"))
            return Response()

    client = CairnClient("http://server")
    client._local.session = Session()
    page = client.get_project_scheduling_page(
        "proj_001", offset=64, event_seq=7,
    )
    assert page.authoritative_ordinary_step_generations == {"s065": 3}
    assert calls == [{
        "scheduling_step_offset": "64",
        "scheduling_step_event_seq": "7",
    }]

    class RecursiveResponse(Response):
        @staticmethod
        def json():
            raise RecursionError("nested scheduling body")

    class RecursiveSession:
        @staticmethod
        def get(*_args, **_kwargs):
            return RecursiveResponse()

    client._local.session = RecursiveSession()
    with pytest.raises(ValueError, match="recursively malformed"):
        client.get_project_scheduling_page(
            "proj_001", offset=64, event_seq=7,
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
            self.urls = []

        def request(self, *_args, **kwargs):
            self.calls.append(kwargs)
            self.urls.append(_args[1])
            if len(self.calls) == 1:
                raise requests.ConnectionError("response lost")
            return Response()

    client = CairnClient("http://server/")
    session = Session()
    client._local.session = session

    result = client.claim_step("proj_001", "s001", "worker", "stable-key", expected_project_epoch=0)
    response_headers["X-Rabbit-Generation"] = "99"
    identity = ExecuteIdentity.from_headers(result.headers)

    assert result.ok
    assert len(session.calls) == 2
    expected_headers = {"Idempotency-Key": "stable-key", "X-Rabbit-Expected-Project-Epoch": "0"}
    assert all(call["headers"] == expected_headers for call in session.calls)
    assert identity.generation == 3

    session.calls.clear()
    replay = client.replay_step_claim_receipt(
        "proj_001", "s001", "worker", "stable-key", expected_project_epoch=0,
    )
    assert replay.ok
    assert len(session.calls) == 2
    assert all(call["headers"] == expected_headers for call in session.calls)
    assert all(url.endswith("/claim/receipt") for url in session.urls[-2:])
    assert all(call["allow_redirects"] is False for call in session.calls)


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


class _RuntimeRedirectAdapter(requests.adapters.BaseAdapter):
    def __init__(
        self,
        status_code: int,
        payload: object,
        location: str = "http://attacker.invalid/capture",
    ) -> None:
        self.status_code = status_code
        self.payload = payload
        self.location = location
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request, **_kwargs):
        self.requests.append(request)
        response = requests.Response()
        response.status_code = self.status_code
        response.url = request.url
        response.request = request
        response.headers["Location"] = self.location
        if self.payload is None:
            response._content = b""
        else:
            response.headers["Content-Type"] = "application/json"
            response._content = json.dumps(self.payload, separators=(",", ":")).encode()
        response._content_consumed = True
        return response

    def close(self):
        pass


@pytest.mark.parametrize(
    ("status_code", "payload"),
    [
        (409, {"detail": "ordinary conflict"}),
        (409, {"detail": "CLEANUP_EXECUTION_ACTIVE"}),
        (307, None),
    ],
)
def test_runtime_event_single_attempt_real_adapter_preserves_location_classification(
    status_code: int, payload: object,
) -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=3,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    client = CairnClient("http://server/")
    session = client._session()
    adapter = _RuntimeRedirectAdapter(status_code, payload)
    session.mount("http://", adapter)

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
        single_attempt=True,
    )

    assert result.status_code == status_code
    assert result.uncertain is False
    assert result.data == payload
    assert len(adapter.requests) == 1
    assert adapter.requests[0].method == "POST"
    assert adapter.requests[0].url.endswith(
        "/projects/proj_001/executions/00000000-0000-4000-8000-000000000001/events"
    )


def test_decision_heartbeat_redirect_does_not_quarantine_authority(tmp_path) -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    client = CairnClient("http://server/")
    session = client._session()
    gateway = _RuntimeRedirectAdapter(307, None, location="http://gateway.invalid/auth")
    auth = _RuntimeRedirectAdapter(403, {"detail": "forbidden"})
    session.mount("http://server/", gateway)
    session.mount("http://gateway.invalid/", auth)
    store = DecisionRecoveryStore(tmp_path / "decisions")
    project = make_project().project
    worker = make_config().workers[0]
    record = store.new_record(project, worker, "initial", "worker-id")
    record.update(status="snapshot_pending", **{
        "execution_id": identity.execution_id,
        "lease_expires_at": identity.lease_expires_at,
        **identity.basis(),
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
    })

    try:
        result = client.heartbeat_decision(project.id, worker.name, identity, "heartbeat-key")
    finally:
        client.close()
    persist_decision_admission_failure(
        store, record, reason=f"authority_heartbeat_unresolved:{result.status_code}", heartbeat=result,
    )

    saved = store.load(project.id)
    assert saved["status"] == "snapshot_pending", saved["reason"]
    assert saved["reason"] == "authority_heartbeat_unresolved:307"
    assert saved["authority_attempts"] == 1 and saved["retry_after"] > time.time()
    assert len(gateway.requests) == 1 and gateway.requests[0].method == "POST"
    assert auth.requests == []


def test_decision_state_get_real_adapter_does_not_follow_redirect() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    client = CairnClient("http://server/")
    session = client._session()
    adapter = _RuntimeRedirectAdapter(307, None)
    session.mount("http://", adapter)

    result = client.get_decision_state("proj_001", identity)

    assert result.status_code == 307
    assert result.uncertain is False
    assert len(adapter.requests) == 1
    assert adapter.requests[0].method == "GET"
    assert adapter.requests[0].url.endswith(
        f"/projects/proj_001/decisions/{identity.execution_id}/state"
    )


def test_decision_state_get_converts_malformed_307_location_without_parsing_it() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    client = CairnClient("http://server/")
    session = client._session()
    adapter = _RuntimeRedirectAdapter(307, None, location="http://[")
    session.mount("http://", adapter)

    result = client.get_decision_state("proj_001", identity)

    assert result.status_code == 307
    assert result.uncertain is False
    assert len(adapter.requests) == 1
    assert adapter.requests[0].method == "GET"


def test_decision_state_get_treats_non_redirect_location_as_ordinary_response() -> None:
    identity = DecisionIdentity.from_headers(_decision_headers())
    client = CairnClient("http://server/")
    session = client._session()
    payload = {"detail": "ordinary conflict"}
    adapter = _RuntimeRedirectAdapter(409, payload, location="http://[")
    session.mount("http://", adapter)

    result = client.get_decision_state("proj_001", identity)

    assert result.status_code == 409
    assert result.data == payload
    assert result.uncertain is False
    assert len(adapter.requests) == 1


_CLEANUP_EXECUTION_ID = "11111111-1111-4111-8111-111111111111"
_CLEANUP_ATTEMPT_ID = "2" * 32


def _cleanup_owner_parts(kind: str) -> list:
    if kind == "execute":
        return [
            "execute", "project", "project-created", "step", "step-created",
            _CLEANUP_EXECUTION_ID, 1, 1, "execute",
        ]
    return [
        "decide", "project", ["project-created"], _CLEANUP_EXECUTION_ID,
        1, 1, "5" * 64, "decide",
    ]


def _pending_cleanup_observation(kind: str) -> dict:
    parts = _cleanup_owner_parts(kind)
    owner = str(cleanup_owner_digest(*parts))
    return {
        "version": 2,
        "attempts": [{
            "attempt_id": _CLEANUP_ATTEMPT_ID,
            "owner_digest": owner,
            "owner_parts": parts,
            "state": "pending",
            "supervisor_id": None,
            "processes_remaining": None,
            "reaped": False,
            "pipes_drained": True,
            "evidence_sha256": None,
        }],
        "process_count": 1,
        "confirmed_count": 0,
        "confirmed_empty": False,
        "pipes_drained": True,
        "supervisor_id": None,
    }


def _cleanup_sender_record(kind: str) -> dict:
    observation = _pending_cleanup_observation(kind)
    if kind == "execute":
        return {
            "execution_id": _CLEANUP_EXECUTION_ID,
            "project_id": "project",
            "step_id": "step",
            "instance": ["project-created", "step-created"],
            "status": "done",
            "commit_key": "commit-key",
            "project_epoch": 1,
            "generation": 1,
            "lease_expires_at": "2099-01-01T00:00:00Z",
            "runtime_terminal_recorded": True,
            "runtime_seq": 1,
            "runtime_terminal_key": "terminal-key",
            "runtime_event": {
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {
                    "outcome": "settled", "exit_code": None, "reason": None,
                },
            },
            "cleanup_event_key": "stable-cleanup-key",
            "cleanup_observation": observation,
            "retry_after": 0,
        }
    return {
        "execution_id": _CLEANUP_EXECUTION_ID,
        "project_id": "project",
        "project_instance": ["project-created"],
        "version": 2,
        "status": "done",
        "worker": "decision-worker",
        "worker_identity": "worker-identity",
        "trigger": "trigger",
        "claim_key": "claim-key",
        "commit_key": "commit-key",
        "release_key": "release-key",
        "claim_attempts": 1,
        "commit_attempts": 1,
        "release_attempts": 0,
        "failure_accounted": False,
        "retry_after": 0,
        "created_at": 1.0,
        "project_epoch": 1,
        "generation": 1,
        "lease_expires_at": "2099-01-01T00:00:00Z",
        "knowledge_revision": 2,
        "planning_revision": 3,
        "event_seq": 4,
        "snapshot_sha256": "5" * 64,
        "cleanup_event_key": "decision-cleanup-key",
        "cleanup_observation": observation,
        "cleanup_retry_after": 0,
    }


def _complete_local_reap(record: dict, attempt: CleanupAttempt) -> None:
    from cairn.dispatcher.runtime.process import ProcessResult

    record_cleanup_observation(
        record,
        ProcessResult(0, "", "", reaped=True, processes_remaining=0,
                      cleanup_supervisor_id=DISPATCHER_LOCAL_REAP_SUPERVISOR),
        attempt=attempt,
    )


@pytest.mark.parametrize("first_attempt_pending", [True, False])
def test_local_reap_sweep_does_not_use_aggregate_exit_for_unresolved_attempt(
    tmp_path, first_attempt_pending,
) -> None:
    record = _cleanup_sender_record("decide")
    first = record["cleanup_observation"]["attempts"][0]
    if not first_attempt_pending:
        _complete_local_reap(record, CleanupAttempt(first["attempt_id"], first["owner_digest"], None))
    second = begin_cleanup_observation(record, owner_digest=cleanup_owner_digest(*first["owner_parts"]))
    _complete_local_reap(record, second)
    step_store = StepRecoveryStore(tmp_path / "steps")
    decision_store = DecisionRecoveryStore(tmp_path / "decisions")
    decision_store.save(record)
    candidate = DispatcherLocalReapCandidate(
        project_id=record["project_id"], execution_id=record["execution_id"], kind="decide",
        project_epoch=1, generation=1, lease_expires_at=record["lease_expires_at"],
        runtime_seq=1, exit_observed=True,
    )
    posted = []
    client = SimpleNamespace(
        list_dispatcher_local_reap_candidates=lambda: [candidate],
        record_runtime_event=lambda *args, **kwargs: posted.append((args, kwargs)) or SimpleNamespace(ok=True),
    )
    reconcile_dispatcher_local_cleanup(
        client=client, step_store=step_store, decision_store=decision_store,
        active_execution_ids=frozenset(), shutting_down=lambda: False,
    )
    if first_attempt_pending:
        assert posted == []
    else:
        [(args, kwargs)] = posted
        assert args[1].execution_id == candidate.execution_id
        assert args[2:4] == (1, "cleanup_confirmed")
        assert kwargs == {"single_attempt": True}


@pytest.mark.parametrize("kind", ["decide", "execute"])
@pytest.mark.parametrize("event_pending", [False, True])
def test_local_reap_cleanup_proof_must_bind_to_receiving_execution(tmp_path, kind, event_pending) -> None:
    record = _cleanup_sender_record(kind)
    attempt = record["cleanup_observation"]["attempts"][0]
    _complete_local_reap(record, CleanupAttempt(attempt["attempt_id"], attempt["owner_digest"], None))
    payload = record["cleanup_payload"] = cleanup_payload(record["cleanup_observation"])
    if event_pending:
        record.update(
            status="cleanup_event_pending", cleanup_post_event_status="done", cleanup_confirmed=False,
            cleanup_event={"runtime_seq": 2 if kind == "execute" else 1,
                           "type": "cleanup_confirmed", "payload": payload},
        )
    assert verified_cleanup_payload(record, kind, None, payload) == payload

    # The imported ledger is consistent on its own, but belongs to execution A, not B.
    record["execution_id"] = "33333333-3333-4333-8333-333333333333"
    assert verified_cleanup_payload(record, kind, None, payload) is None
    if event_pending:
        if kind == "execute":
            store = StepRecoveryStore(tmp_path / "steps")
            key = (record["project_id"], record["step_id"])
        else:
            store = DecisionRecoveryStore(tmp_path / "decisions")
            key = (record["project_id"],)
        assert not store._path(*key).exists()
        store._path(*key).write_text(json.dumps({"version": 1, **record}), encoding="utf-8")
        assert store.load(*key)["reason"] == "checkpoint_unreadable"


@pytest.mark.parametrize("variant", ["valid", "redirect", "duplicate-member"])
def test_local_reap_candidates_require_direct_200_and_unique_members(monkeypatch, variant) -> None:
    candidate = {
        "project_id": "project", "execution_id": _CLEANUP_EXECUTION_ID, "kind": "decide",
        "project_epoch": 1, "generation": 1, "lease_expires_at": None, "runtime_seq": 1, "exit_observed": True,
    }
    client = CairnClient("http://server/", dispatcher_local_reap=True)
    response = requests.Response()
    response.status_code = 302 if variant == "redirect" else 200
    response.headers["Content-Type"] = "application/json"
    body = json.dumps(candidate)
    if variant == "duplicate-member":
        body = body[:-1] + ', "exit_observed": false}'
    response._content = f"[{body}]".encode()

    def get(url, *, timeout, allow_redirects):
        assert url == "http://server/dispatcher/local-reap-candidates"
        assert not allow_redirects
        return response

    monkeypatch.setattr(client._session(), "get", get)
    try:
        if variant == "valid":
            assert client.list_dispatcher_local_reap_candidates() == [DispatcherLocalReapCandidate(**candidate)]
        else:
            with pytest.raises(requests.HTTPError):
                client.list_dispatcher_local_reap_candidates()
    finally:
        client.close()


def _write_cleanup_helper(linux: LinuxSupervisorStore, record: dict) -> None:
    attempt = record["cleanup_observation"]["attempts"][0]
    helper = {
        "version": 1,
        "attempt_id": _CLEANUP_ATTEMPT_ID,
        "owner_digest": attempt["owner_digest"],
        "supervisor_id": "linux-subreaper-v1",
        "state": "complete",
        "boot_id": "11111111-1111-4111-8111-111111111111",
        "helper_pid": 10,
        "helper_start_ticks": 20,
        "target_started": True,
        "target_pid": 11,
        "target_start_ticks": 21,
        "target_returncode": 0,
        "shutdown_reason": "normal_exit",
        "root_reaped": True,
        "adopted_reaped": 0,
        "processes_remaining": 0,
        "completed_at_unix_ns": 1,
        "failure": None,
    }
    encoded = json.dumps(
        helper, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    spec = linux.spec(_CLEANUP_ATTEMPT_ID, attempt["owner_digest"], 1)
    spec.record_path.write_bytes(encoded)
    Path(str(spec.record_path) + ".durable").write_text(
        hashlib.sha256(encoded).hexdigest(), encoding="ascii",
    )


def _cleanup_sender_stores(tmp_path: Path) -> dict:
    return {
        "step_store": StepRecoveryStore(tmp_path / "steps"),
        "decision_store": DecisionRecoveryStore(tmp_path / "decisions"),
        "linux_store": LinuxSupervisorStore(tmp_path / "linux"),
        "cleanup_delivery_store": CleanupDeliveryStore(tmp_path / "delivery"),
    }


def _freeze_cleanup_sender_record(record: dict, kind: str, linux: LinuxSupervisorStore) -> None:
    assert reconcile_linux_cleanup_observation(record["cleanup_observation"], linux)
    payload = cleanup_payload(record["cleanup_observation"])
    record.update(
        status="cleanup_event_pending",
        cleanup_payload=payload,
        cleanup_confirmed=False,
        cleanup_post_event_status="done",
        retry_after=0,
        cleanup_event={
            "runtime_seq": 2 if kind == "execute" else 1,
            "type": "cleanup_confirmed",
            "payload": payload,
        },
    )


def _seed_canonical_cleanup_sender(tmp_path: Path, kind: str) -> tuple[dict, dict, object]:
    stores = _cleanup_sender_stores(tmp_path)
    record = _cleanup_sender_record(kind)
    linux = stores["linux_store"]
    _write_cleanup_helper(linux, record)
    _freeze_cleanup_sender_record(record, kind, linux)
    store = stores["step_store"] if kind == "execute" else stores["decision_store"]
    key = ("project", "step") if kind == "execute" else ("project",)
    store.save(record)
    scan = reconcile_current_linux_cleanup(**stores)
    return stores, {"store": store, "key": key}, scan.canonical_authorized[
        _CLEANUP_EXECUTION_ID
    ]


def _seed_archive_cleanup_sender(tmp_path: Path, kind: str) -> tuple[dict, object]:
    stores = _cleanup_sender_stores(tmp_path)
    record = _cleanup_sender_record(kind)
    _write_cleanup_helper(stores["linux_store"], record)
    archive_store = stores["step_store"] if kind == "execute" else stores["decision_store"]
    (archive_store.root / "archived-cleanup.json").write_text(
        json.dumps(record), encoding="utf-8",
    )
    imported = reconcile_current_linux_cleanup(**stores)
    assert not imported.authorized
    scan = reconcile_current_linux_cleanup(**stores)
    return stores, scan.authorized[_CLEANUP_EXECUTION_ID]


class _CleanupSenderAdapter(requests.adapters.BaseAdapter):
    def __init__(
        self,
        post_status: int,
        post_payload: object,
        *,
        malformed_state_redirect: bool = False,
    ) -> None:
        self.post_status = post_status
        self.post_payload = post_payload
        self.malformed_state_redirect = malformed_state_redirect
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request, **_kwargs):
        self.requests.append(request)
        response = requests.Response()
        response.url = request.url
        response.request = request
        if request.method == "GET" and self.malformed_state_redirect:
            response.status_code = 307
            response.headers["Location"] = "http://["
            response._content = b""
        elif request.method == "GET":
            response.status_code = 200
            response.headers["Content-Type"] = "application/json"
            response._content = json.dumps({
                "project_id": "project",
                "execution_id": _CLEANUP_EXECUTION_ID,
                "owner_actor": "service:dispatcher",
                "project_epoch": 1,
                "generation": 1,
                "status": "succeeded",
                "reason": None,
                "lease_expires_at": None,
                "current": False,
                "project_status": "stopped",
            }, separators=(",", ":")).encode()
        else:
            response.status_code = self.post_status
            response.headers["Location"] = "http://attacker.invalid/capture"
            if self.post_payload is None:
                response._content = b""
            else:
                response.headers["Content-Type"] = "application/json"
                response._content = json.dumps(
                    self.post_payload, separators=(",", ":"),
                ).encode()
        response._content_consumed = True
        return response

    def close(self):
        pass


def _run_real_cleanup_sender(
    sender: str, client: CairnClient, stores: dict, lane: dict | None, capability,
) -> str:
    if sender == "canonical-execute":
        return run_runtime_event_task(
            client,
            "project",
            "step",
            stores["step_store"],
            linux_store=stores["linux_store"],
            cleanup_grant=capability,
        )
    if sender == "canonical-decision":
        return run_decision_receipt_recovery(
            client,
            stores["decision_store"],
            stores["decision_store"].load("project"),
            linux_store=stores["linux_store"],
            cleanup_grant=capability,
        )
    return deliver_cleanup_record(
        client,
        stores["cleanup_delivery_store"],
        _CLEANUP_EXECUTION_ID,
        capability=capability,
    )


@pytest.mark.parametrize(
    ("post_status", "post_payload"),
    [
        (409, {"detail": "ordinary conflict"}),
        (307, None),
        (409, {"detail": "CLEANUP_EXECUTION_ACTIVE"}),
        (409, {"detail": "Runtime lifecycle event conflict"}),
    ],
)
@pytest.mark.parametrize(
    ("sender", "kind"),
    [
        ("canonical-execute", "execute"),
        ("canonical-decision", "decide"),
        ("archive", "execute"),
    ],
)
def test_real_adapter_cleanup_senders_durably_classify_redirects_and_active_defer(
    tmp_path: Path,
    sender: str,
    kind: str,
    post_status: int,
    post_payload: object,
) -> None:
    if sender == "archive":
        stores, capability = _seed_archive_cleanup_sender(tmp_path, kind)
        lane = None
        before = stores["cleanup_delivery_store"].load(_CLEANUP_EXECUTION_ID)
    else:
        stores, lane, capability = _seed_canonical_cleanup_sender(tmp_path, kind)
        before = lane["store"].load(*lane["key"])
    frozen_event = json.loads(json.dumps(before["cleanup_event"]))
    frozen_key = before["cleanup_event_key"]
    frozen_fence = tuple(before[name] for name in (
        "execution_id", "project_epoch", "generation", "lease_expires_at",
    ))
    adapter = _CleanupSenderAdapter(post_status, post_payload)
    client = CairnClient("http://server/")
    client._session().mount("http://", adapter)
    started = time.time()

    result = _run_real_cleanup_sender(sender, client, stores, lane, capability)

    kept = (
        stores["cleanup_delivery_store"].load(_CLEANUP_EXECUTION_ID)
        if sender == "archive"
        else lane["store"].load(*lane["key"])
    )
    assert [request.method for request in adapter.requests] == (
        ["GET", "POST"] if sender == "canonical-decision" else ["POST"]
    )
    posted = adapter.requests[-1]
    assert json.loads(posted.body) == frozen_event
    assert posted.headers["Idempotency-Key"] == frozen_key
    assert posted.headers["X-Rabbit-Execution-Id"] == frozen_fence[0]
    assert posted.headers["X-Rabbit-Project-Epoch"] == str(frozen_fence[1])
    assert posted.headers["X-Rabbit-Generation"] == str(frozen_fence[2])
    assert kept["cleanup_event"] == frozen_event
    assert kept["cleanup_event_key"] == frozen_key
    assert tuple(kept[name] for name in (
        "execution_id", "project_epoch", "generation", "lease_expires_at",
    )) == frozen_fence
    if post_payload in (
        {"detail": "CLEANUP_EXECUTION_ACTIVE"},
        {"detail": "Runtime lifecycle event conflict"},
    ):
        assert result in {"pending", "cleanup_pending"}
        expected_status = "pending" if sender == "archive" else "cleanup_event_pending"
        assert kept["status"] == expected_status
        deadline = kept[
            "cleanup_retry_after" if sender == "canonical-decision" else "retry_after"
        ]
        assert deadline >= started + 4
    else:
        assert result == "needs_attention"
        assert kept["status"] == "needs_attention"
        if sender != "archive":
            assert kept["cleanup_delivery_blocked"] is True
        fresh = reconcile_current_linux_cleanup(**stores)
        assert _CLEANUP_EXECUTION_ID not in fresh.authorized
        assert _CLEANUP_EXECUTION_ID not in fresh.canonical_authorized


@pytest.mark.parametrize("sender", ["canonical-execute", "archive"])
def test_legacy_generic_cleanup_conflict_retries_same_frozen_request(
    tmp_path: Path, sender: str,
) -> None:
    if sender == "archive":
        stores, capability = _seed_archive_cleanup_sender(tmp_path, "execute")
        lane = None
        before = stores["cleanup_delivery_store"].load(_CLEANUP_EXECUTION_ID)
    else:
        stores, lane, capability = _seed_canonical_cleanup_sender(tmp_path, "execute")
        before = lane["store"].load(*lane["key"])
    frozen_event = json.loads(json.dumps(before["cleanup_event"]))
    frozen_key = before["cleanup_event_key"]
    first_adapter = _CleanupSenderAdapter(
        409, {"detail": "Runtime lifecycle event conflict"},
    )
    first_client = CairnClient("http://server/")
    first_client._session().mount("http://", first_adapter)

    assert _run_real_cleanup_sender(
        sender, first_client, stores, lane, capability,
    ) == "pending"
    if sender == "archive":
        pending = stores["cleanup_delivery_store"].load(_CLEANUP_EXECUTION_ID)
        pending["retry_after"] = 0
        stores["cleanup_delivery_store"].save(pending)
    else:
        pending = lane["store"].load(*lane["key"])
        pending["retry_after"] = 0
        lane["store"].save(pending)

    fresh = reconcile_current_linux_cleanup(**stores)
    for _ in range(3):
        grants = (
            fresh.authorized if sender == "archive" else fresh.canonical_authorized
        )
        if _CLEANUP_EXECUTION_ID in grants:
            break
        fresh = reconcile_current_linux_cleanup(**stores)
    capability = grants[_CLEANUP_EXECUTION_ID]
    success_adapter = _CleanupSenderAdapter(200, {
        "execution_id": _CLEANUP_EXECUTION_ID,
        "runtime_seq": 2,
        "type": "cleanup_confirmed",
        "event_seq": 2,
        "cleanup_confirmed": True,
    })
    success_client = CairnClient("http://server/")
    success_client._session().mount("http://", success_adapter)

    assert _run_real_cleanup_sender(
        sender, success_client, stores, lane, capability,
    ) == "delivered"
    retried = success_adapter.requests[-1]
    assert retried.headers["Idempotency-Key"] == frozen_key
    assert json.loads(retried.body) == frozen_event
    assert len(first_adapter.requests) == len(success_adapter.requests) == 1


def test_real_adapter_malformed_decision_redirect_blocks_canonical_and_archive_lanes(
    tmp_path: Path,
) -> None:
    for lane_name in ("canonical", "archive"):
        lane_root = tmp_path / lane_name
        if lane_name == "canonical":
            stores, lane, capability = _seed_canonical_cleanup_sender(lane_root, "decide")
        else:
            stores, capability = _seed_archive_cleanup_sender(lane_root, "decide")
            lane = None
        adapter = _CleanupSenderAdapter(
            200, {}, malformed_state_redirect=True,
        )
        client = CairnClient("http://server/")
        client._session().mount("http://", adapter)

        assert _run_real_cleanup_sender(
            "canonical-decision" if lane_name == "canonical" else "archive",
            client,
            stores,
            lane,
            capability,
        ) == "needs_attention"
        kept = (
            lane["store"].load(*lane["key"])
            if lane_name == "canonical"
            else stores["cleanup_delivery_store"].load(_CLEANUP_EXECUTION_ID)
        )
        assert kept["status"] == "needs_attention"
        assert kept["reason"] == "cleanup_authority_rejected:redirect"
        if lane_name == "canonical":
            assert kept["cleanup_delivery_blocked"] is True
        assert [request.method for request in adapter.requests] == ["GET"]

        fresh = reconcile_current_linux_cleanup(**stores)
        assert _CLEANUP_EXECUTION_ID not in fresh.authorized
        assert _CLEANUP_EXECUTION_ID not in fresh.canonical_authorized
        if lane_name == "canonical":
            assert run_decision_receipt_recovery(
                client,
                stores["decision_store"],
                stores["decision_store"].load("project"),
                linux_store=stores["linux_store"],
                cleanup_grant=None,
            ) == "needs_attention"
        else:
            assert deliver_cleanup_record(
                client,
                stores["cleanup_delivery_store"],
                _CLEANUP_EXECUTION_ID,
                capability=None,
            ) == "needs_attention"
        assert [request.method for request in adapter.requests] == ["GET"]


def test_execute_exact_state_rejects_non_authoritative_203() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=3,
        lease_expires_at="2099-01-01T00:00:00Z",
    )
    response = requests.Response()
    response.status_code = 203
    response.headers.update({
        "Content-Type": "application/json",
        "X-Rabbit-Execution-Id": identity.execution_id,
        "X-Rabbit-Project-Epoch": "2",
        "X-Rabbit-Generation": "3",
    })
    response._content = json.dumps({
        "project_id": "project",
        "step_id": "step",
        "execution_id": identity.execution_id,
        "owner_actor": "service:dispatcher",
        "project_epoch": 2,
        "generation": 3,
        "status": "succeeded",
        "current": False,
        "project_status": "stopped",
    }).encode()
    response._content_consumed = True

    class Session:
        @staticmethod
        def get(*_args, **_kwargs):
            return response

    client = CairnClient("http://server/")
    client._local.session = Session()
    result = client.get_execute_execution_state("project", "step", identity)

    assert result.status_code == 203
    assert result.uncertain is True
    assert not result.ok


def test_guarded_runtime_response_has_absolute_trickle_deadline() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=3,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Handler(BaseHTTPRequestHandler):
        calls = 0
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args):
            pass

        def do_POST(self):
            type(self).calls += 1
            length = int(self.headers.get("Content-Length", "0"))
            self.rfile.read(length)
            body = b'{"execution_id":"' + identity.execution_id.encode() + b'"}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            for byte in body:
                try:
                    self.wfile.write(bytes([byte]))
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    break
                time.sleep(0.05)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = CairnClient(
            f"http://127.0.0.1:{server.server_address[1]}", timeout=0.2,
        )
        started = time.monotonic()
        result = client.record_runtime_event(
            "project", identity, 2, "cleanup_confirmed",
            {
                "supervisor_id": "linux-subreaper-v1",
                "processes_remaining": 0,
                "reaped": True,
                "pipes_drained": True,
                "note": "bounded cleanup",
            },
            "stable-cleanup-key",
            single_attempt=True,
        )
        elapsed = time.monotonic() - started
    finally:
        server.shutdown()
        server.server_close()
        thread.join(2)

    assert result.uncertain is True
    assert not result.ok
    assert Handler.calls == 1
    assert elapsed < 0.75


def test_guarded_runtime_response_size_cap_is_uncertain_and_single_attempt() -> None:
    identity = ExecuteIdentity(
        execution_id="00000000-0000-4000-8000-000000000001",
        project_epoch=2,
        generation=3,
        lease_expires_at="2099-01-01T00:00:00Z",
    )

    class Adapter(requests.adapters.BaseAdapter):
        def __init__(self):
            self.calls = 0

        def send(self, request, **_kwargs):
            self.calls += 1
            response = requests.Response()
            response.status_code = 200
            response.request = request
            response.url = request.url
            response.headers.update({
                "Content-Type": "application/json",
                "Content-Length": str(64 * 1024 + 1),
            })
            response._content = b"{}"
            response._content_consumed = True
            return response

        def close(self):
            pass

    adapter = Adapter()
    client = CairnClient("http://server/")
    client._session().mount("http://", adapter)
    result = client.record_runtime_event(
        "project", identity, 2, "cleanup_confirmed",
        {
            "supervisor_id": "linux-subreaper-v1",
            "processes_remaining": 0,
            "reaped": True,
            "pipes_drained": True,
            "note": "bounded cleanup",
        },
        "stable-cleanup-key",
        single_attempt=True,
    )

    assert result.uncertain is True
    assert not result.ok
    assert adapter.calls == 1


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
