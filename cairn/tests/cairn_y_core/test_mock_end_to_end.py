from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FutureTimeoutError, wait
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import threading
import time
import tempfile
from typing import Any, Callable, Literal
import uuid

from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator
import pytest
import requests

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import (
    ApiResult, CairnClient, DecisionClaim, DecisionIdentity, ExecuteIdentity, SchedulingProjectDetail,
    validate_decision_project_response, validate_decision_state_response,
    validate_execute_execution_state_response, validate_plan_commit_response,
    validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.cleanup_delivery import CleanupDeliveryStore
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.heartbeat import HeartbeatLease
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore
from cairn.dispatcher.runtime.process import ProcessResult, ProcessStartRejected
from cairn.dispatcher.runtime.runtime_terminal import (
    WINDOWS_JOB_CLEANUP_SUPERVISOR, begin_cleanup_observation, cleanup_owner_digest, cleanup_payload,
    runtime_terminal_checkpoint, terminal_payload,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks.decide import run_decide_task, run_decision_receipt_recovery
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.server import app as server_app_module
from cairn.server import automation, cleanup_recovery, db, executions, report_agent_service, services
from cairn.server.app import app
from cairn.server.models import DecisionState, DispatcherLocalReapCandidate, Fact, PlanDeltaRequest, ProjectDetail, ProjectMeta, ProjectSummary, Settings, Step
from cairn.server.services import utcnow
from conftest import configure_authenticated_test_client
from test_decision_automation import seed_historical_execute_decision_overlap


class InProcessClient:
    def __init__(self, http: TestClient):
        self.http = http
        self._summaries = TypeAdapter(list[ProjectSummary])

    def close(self) -> None:
        return None

    def list_projects(self) -> list[ProjectSummary]:
        response = self.http.get("/projects")
        response.raise_for_status()
        return self._summaries.validate_python(response.json())

    def get_project(self, project_id: str) -> ProjectDetail:
        response = self.http.get(f"/projects/{project_id}")
        response.raise_for_status()
        return ProjectDetail.model_validate(response.json())

    def get_project_without_evidence(self, project_id: str) -> ProjectDetail:
        response = self.http.get(f"/projects/{project_id}?include_evidence=false")
        response.raise_for_status()
        project = ProjectDetail.model_validate(response.json(), strict=True)
        assert project.evidence is None
        return project

    def get_project_for_scheduling(self, project_id: str) -> SchedulingProjectDetail:
        response = self.http.get(f"/projects/{project_id}")
        response.raise_for_status()
        return validate_scheduling_project_response(
            response.json(), response.headers, project_id=project_id,
        )

    def get_execute_execution_state(
        self, project_id: str, step_id: str, identity: ExecuteIdentity,
    ) -> ApiResult:
        response = self.http.get(
            f"/projects/{project_id}/executions/{identity.execution_id}/state",
            headers=identity.request_headers(),
        )
        data = response.json() if response.headers.get("content-type", "").startswith(
            "application/json"
        ) else None
        result = ApiResult(
            response.status_code, data, response.text, response.headers.copy(),
        )
        if result.status_code == 200:
            result.data = validate_execute_execution_state_response(
                result.data, result.headers, project_id=project_id, step_id=step_id,
                identity=identity,
            )
        return result

    def get_settings(self) -> Settings:
        response = self.http.get("/settings")
        response.raise_for_status()
        return Settings.model_validate(response.json())

    def export_project(self, project_id: str) -> str:
        response = self.http.get(f"/projects/{project_id}/export?format=yaml")
        response.raise_for_status()
        return response.text

    # ── Steps ──────────────────────────────────────────────────────────

    def claim_step(
        self, project_id: str, step_id: str, worker: str, idempotency_key: str, *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        headers = {"Idempotency-Key": idempotency_key}
        if expected_project_epoch is not None:
            headers["X-Rabbit-Expected-Project-Epoch"] = str(expected_project_epoch)
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            {"worker": worker}, headers=headers,
        )

    def replay_step_claim_receipt(
        self, project_id: str, step_id: str, worker: str, idempotency_key: str, *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        headers = {"Idempotency-Key": idempotency_key}
        if expected_project_epoch is not None:
            headers["X-Rabbit-Expected-Project-Epoch"] = str(expected_project_epoch)
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/claim/receipt",
            {"worker": worker}, headers=headers,
        )

    def step_heartbeat(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
    ) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            {"worker": worker},
            headers=identity.request_headers() | {"Idempotency-Key": uuid.uuid4().hex},
        )

    heartbeat = step_heartbeat  # backward compat

    def release_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/release",
            {"worker": worker},
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )

    release = release_step

    def conclude_step(
        self, project_id: str, step_id: str, worker: str, description: str,
        identity: ExecuteIdentity, idempotency_key: str, finding=None,
    ) -> ApiResult:
        body = {"worker": worker, "description": description}
        if finding is not None:
            body["finding"] = finding
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/conclude",
            body,
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )

    conclude = conclude_step

    def publish_fact(
        self, project_id: str, step_id: str, description: str, kind: str,
        source_fact_ids: list[str], artifact_ids: list[str], identity: ExecuteIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        result = self._post(
            f"/projects/{project_id}/steps/{step_id}/facts",
            {
                "description": description,
                "kind": kind,
                "source_fact_ids": source_fact_ids,
                "artifact_ids": artifact_ids,
            },
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )
        if result.ok:
            fact = Fact.model_validate(result.data, strict=True)
            assert fact.producer_step_id == step_id
            assert fact.producer_execution_id == identity.execution_id
            assert fact.source_fact_ids == sorted(source_fact_ids)
            assert fact.artifact_ids == sorted(artifact_ids)
            result.data = fact
        return result

    def finish_step(
        self, project_id: str, step_id: str, outcome_fact_id: str,
        identity: ExecuteIdentity, idempotency_key: str,
    ) -> ApiResult:
        result = self._post(
            f"/projects/{project_id}/steps/{step_id}/finish",
            {"outcome_fact_id": outcome_fact_id},
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )
        if result.ok:
            step = Step.model_validate(result.data, strict=True)
            assert step.id == step_id and step.to == outcome_fact_id
            result.data = step
        return result

    def record_runtime_event(
        self,
        project_id: str,
        identity: ExecuteIdentity,
        runtime_seq: int,
        type: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/executions/{identity.execution_id}/events",
            {"runtime_seq": runtime_seq, "type": type, "payload": payload},
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )

    def create_step(self, project_id: str, from_ids: list[str], description: str, creator: str,
                    goal_id=None, priority=0) -> ApiResult:
        body: dict = {"from": from_ids, "description": description, "creator": creator, "worker": None}
        if goal_id is not None:
            body["goal_id"] = goal_id
        return self._post(f"/projects/{project_id}/steps", body)

    create_intent = create_step

    def update_step(self, project_id: str, step_id: str, priority=None, goal_id=None, abandoned=None) -> ApiResult:
        body: dict = {}
        if priority is not None:
            body["priority"] = priority
        if abandoned is not None:
            body["abandoned"] = abandoned
        return self._post(f"/projects/{project_id}/steps/{step_id}", body, method="PATCH")

    # ── Automated Decision ─────────────────────────────────────────────

    def claim_decision(
        self, project_id: str, worker: str, trigger: str, idempotency_key: str,
    ) -> ApiResult:
        result = self._post(
            f"/projects/{project_id}/decisions/claim",
            {"worker": worker, "trigger": trigger},
            headers={"Idempotency-Key": idempotency_key},
        )
        if result.ok:
            project, identity = validate_decision_project_response(
                result.data,
                result.headers,
                project_id=project_id,
                worker=worker,
                trigger=trigger,
                require_display=True,
            )
            result.data = DecisionClaim(project=project, identity=identity)
        return result

    def get_decision_snapshot(self, project_id: str, identity: DecisionIdentity) -> bytes:
        response = self.http.get(
            f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot",
            headers=identity.request_headers(),
        )
        response.raise_for_status()
        assert hashlib.sha256(response.content).hexdigest() == identity.snapshot_sha256
        snapshot = ProjectDetail.model_validate_json(response.content, strict=True)
        assert snapshot.project.id == project_id
        assert snapshot.project.project_epoch == identity.project_epoch
        return response.content

    def get_decision_state(self, project_id: str, identity: DecisionIdentity) -> ApiResult:
        response = self.http.get(
            f"/projects/{project_id}/decisions/{identity.execution_id}/state",
            headers=identity.request_headers(),
        )
        data = response.json() if response.headers.get("content-type", "").startswith("application/json") else None
        result = ApiResult(response.status_code, data, response.text, response.headers.copy())
        if result.ok:
            try:
                result.data = validate_decision_state_response(
                    result.data, project_id=project_id, identity=identity,
                )
            except ValueError:
                result.uncertain = True
        return result

    def heartbeat_decision(
        self, project_id: str, worker: str, identity: DecisionIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        key = idempotency_key or uuid.uuid4().hex
        for _attempt in range(2):
            result = self._post(
                f"/projects/{project_id}/decisions/{identity.execution_id}/heartbeat",
                {"worker": worker},
                headers=identity.request_headers() | {"Idempotency-Key": key},
            )
            if result.ok:
                try:
                    result.data, _returned = validate_decision_project_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        expected=identity,
                        worker=worker,
                        require_display=True,
                    )
                except ValueError:
                    result.uncertain = True
            if not result.uncertain:
                return result
        return result

    report_decision_capacity = CairnClient.report_decision_capacity

    def _post_without_redirects(self, path, *, json, headers) -> ApiResult:
        response = self.http.post(path, json=json, headers=headers, follow_redirects=False)
        return CairnClient._response_json(response)

    def release_decision(
        self, project_id: str, worker: str, identity: DecisionIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        for _attempt in range(2):
            result = self._post(
                f"/projects/{project_id}/decisions/{identity.execution_id}/release",
                {"worker": worker},
                headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
            )
            if result.ok:
                try:
                    result.data, _returned = validate_decision_project_response(
                        result.data,
                        result.headers,
                        project_id=project_id,
                        expected=identity,
                        worker=worker,
                        require_display=False,
                    )
                except ValueError:
                    result.uncertain = True
            if not result.uncertain:
                return result
        return result

    def apply_plan(self, project_id: str, identity: DecisionIdentity, delta, idempotency_key: str) -> ApiResult:
        result = self._post(
            f"/projects/{project_id}/decisions/{identity.execution_id}/apply",
            delta.model_dump(mode="json", by_alias=True),
            headers=identity.request_headers() | {"Idempotency-Key": idempotency_key},
        )
        if result.ok:
            try:
                commit, _returned = validate_plan_commit_response(
                    result.data,
                    result.headers,
                    project_id=project_id,
                    identity=identity,
                    delta=delta,
                )
                result.data = commit
            except ValueError:
                result.uncertain = True
        return result

    # ── Compatibility Decide ───────────────────────────────────────────

    def claim_decide(self, project_id: str, worker: str, trigger: str) -> ApiResult:
        return self._post(f"/projects/{project_id}/decide/claim", {"worker": worker, "trigger": trigger})

    claim_reason = claim_decide

    def decide_heartbeat(self, project_id: str, worker: str) -> ApiResult:
        return self._post(f"/projects/{project_id}/decide/heartbeat", {"worker": worker})

    reason_heartbeat = decide_heartbeat

    def release_decide(self, project_id: str, worker: str) -> ApiResult:
        return self._post(f"/projects/{project_id}/decide/release", {"worker": worker})

    release_reason = release_decide

    # ── Goals ──────────────────────────────────────────────────────────

    def create_goal(self, project_id: str, description: str, creator: str,
                    parent_goal_id=None, priority=0) -> ApiResult:
        body: dict = {"description": description, "creator": creator, "priority": priority}
        if parent_goal_id is not None:
            body["parent_goal_id"] = parent_goal_id
        return self._post(f"/projects/{project_id}/goals", body)

    def delete_goal(self, project_id: str, goal_id: str) -> ApiResult:
        return self._post(f"/projects/{project_id}/goals/{goal_id}", {}, method="DELETE")

    def complete_goal(self, project_id: str, goal_id: str, from_ids: list[str],
                      description: str, worker: str) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/goals/{goal_id}/complete",
            {"from": from_ids, "description": description, "worker": worker},
        )

    def complete(self, project_id: str, from_ids: list[str], description: str, worker: str) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/complete",
            {"from": from_ids, "description": description, "worker": worker},
        )

    def _post(
        self,
        path: str,
        payload: dict[str, Any],
        method: str = "POST",
        headers: dict[str, str] | None = None,
    ) -> ApiResult:
        if method == "PATCH":
            response = self.http.patch(path, json=payload, headers=headers)
        elif method == "DELETE":
            response = self.http.delete(path, headers=headers)
        else:
            response = self.http.post(path, json=payload, headers=headers)
        data = response.json() if response.headers.get("content-type", "").startswith("application/json") else None
        return ApiResult(response.status_code, data, response.text, response.headers.copy())


class LocalProcess:
    def __init__(self, command: list[str], env: dict[str, str]):
        self.command = command
        self.env = env
        self._process: subprocess.Popen[str] | None = None
        self._cancel_reason: str | None = None
        self._lock = threading.Lock()

    def start(self, admission=None) -> None:
        if admission is not None and not admission():
            raise ProcessStartRejected("worker process admission rejected")
        with self._lock:
            self._process = subprocess.Popen(
                self.command,
                env={**os.environ, **self.env},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

    def communicate(self, timeout: float | None) -> ProcessResult:
        assert self._process is not None
        timed_out = False
        try:
            stdout, stderr = self._process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            self.kill()
            stdout, stderr = self._process.communicate()
        return ProcessResult(
            returncode=self._process.returncode,
            stdout=stdout,
            stderr=stderr,
            timed_out=timed_out,
            cancelled=self._cancel_reason is not None,
            cancel_reason=self._cancel_reason,
        )

    def kill(self) -> None:
        with self._lock:
            process = self._process
        if process is not None and process.poll() is None:
            process.kill()

    def cancel(self, reason: str) -> None:
        if self._cancel_reason is None:
            self._cancel_reason = reason
        self.kill()


class LocalContainerManager:
    def __init__(self) -> None:
        self.writes: list[tuple[str, str, str]] = []

    def close(self) -> None:
        return None

    def container_name(self, project_id: str) -> str:
        return f"local-{project_id}"

    def ensure_running(self, project_id: str) -> str:
        return self.container_name(project_id)

    def build_exec_process(
        self,
        _container_name: str,
        env: dict[str, str],
        command: list[str],
        timeout_seconds: int | None = None,
        kill_after_seconds: int = 5,
    ) -> LocalProcess:
        assert timeout_seconds is not None
        assert kill_after_seconds == 5
        return LocalProcess(command, env)

    def write_text_file(self, container_name: str, path: str, content: str) -> None:
        self.writes.append((container_name, path, content))

    def needs_completed_cleanup(self, _project_id: str) -> bool:
        return False

    def needs_stopped_cleanup(self, _project_id: str) -> bool:
        return False

    def managed_container_names(self) -> list[str]:
        return []


@pytest.fixture
def http_client(tmp_path, monkeypatch) -> TestClient:
    monkeypatch.setattr(db, "_db_path", None)
    db.migrate(tmp_path / "cairn.db")
    headers = configure_authenticated_test_client(monkeypatch)
    with TestClient(app, headers=headers) as client:
        yield client


# Allowed outcomes per phase (must match config.py MOCK_ALLOWED_OUTCOMES)
_DECIDE_OUTCOMES = ["complete", "steps", "noop", "rejected", "invalid_json", "invalid_payload", "command_fail"]
_EXECUTE_OUTCOMES = ["fact", "fact_with_finding", "rejected", "invalid_json", "invalid_payload", "command_fail"]
_EXECUTE_CONCLUDE_OUTCOMES = ["fact", "rejected", "invalid_json", "invalid_payload", "command_fail"]

def _phase(
    outcome: str,
    *,
    rules: list[dict[str, Any]] | None = None,
    zero_outcomes: list[str] | None = None,
    all_outcomes: list[str] | None = None,
) -> str:
    """Create a mock phase config. If all_outcomes is provided, all unspecified outcomes default to 0."""
    if all_outcomes is not None:
        outcomes = {name: 0.0 for name in all_outcomes}
        outcomes[outcome] = 1.0
    else:
        outcomes = {name: 0 for name in zero_outcomes or []}
        outcomes[outcome] = 1
    payload: dict[str, Any] = {"delay": [0, 0], "outcomes": outcomes}
    if rules is not None:
        payload["rules"] = rules
    return json.dumps(payload)


def _config(
    *,
    decide: str,
    execute: str,
    task_types: list[str] | None = None,
    worker_healthcheck: str = "startup_only",
    healthcheck: str | None = None,
    max_workers: int = 1,
) -> DispatchConfig:
    return DispatchConfig.model_validate(
        {
            "server": "in-process",
            "runtime": {
                "interval": 1,
                "max_workers": max_workers,
                "max_running_projects": 1,
                "max_project_workers": max_workers,
                "healthcheck_timeout": 2,
                "worker_healthcheck": worker_healthcheck,
                "prompt_group": "mock",
            },
            "tasks": {
                "decide": {"timeout": 2, "max_steps": 1},
                "execute": {"timeout": 2, "conclude_timeout": 2},
            },
            "container": {
                "image": "unused",
                "network_mode": "host",
                "completed_action": "stop",
            },
            "workers": [
                {
                    "name": "mock-worker",
                    "type": "mock",
                    "task_types": task_types or ["decide", "execute"],
                    "max_running": 1,
                    "priority": 0,
                    "env": {
                        "MOCK_HEALTHCHECK": healthcheck or _phase("ok"),
                        "MOCK_DECIDE": decide,
                        "MOCK_EXECUTE": execute,
                        "MOCK_EXECUTE_CONCLUDE": _phase("fact"),
                    },
                }
            ],
        }
    )


def _loop(config: DispatchConfig, client: InProcessClient, containers: LocalContainerManager) -> DispatcherLoop:
    loop = DispatcherLoop.__new__(DispatcherLoop)
    loop.config = config
    loop.client = client
    loop.container_manager = containers
    loop.executor = ThreadPoolExecutor(max_workers=config.runtime.max_workers)
    loop.cleanup_executor = ThreadPoolExecutor(max_workers=1)
    loop.futures = {}
    loop.cleanup_futures = {}
    loop.decision_recovery = DecisionRecoveryStore(Path(tempfile.mkdtemp()) / "decisions")
    loop.runtime_project_ids = set()
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.worker_failure_counts = {}
    loop._log_state = {}
    loop._cleanup_pending = set()
    loop._inactive_cleanup_done = {}
    loop.project_cursor = 0
    loop._settings_checked = False
    loop._startup_healthchecks_checked = False
    return loop


class _DispatchWaitTimeout(Exception):
    pass


def _wait_for_futures(
    futures: list[Future[str]],
    *,
    deadline: float | None = None,
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    timeout = 5.0 if deadline is None else max(0.0, deadline - monotonic())
    _done, pending = wait(futures, timeout=timeout)
    if pending:
        raise _DispatchWaitTimeout
    # Retrieve results only after wait classified the whole set. A task-raised
    # TimeoutError remains an execution error rather than a wait timeout.
    for future in futures:
        future.result()


def _dispatch_and_wait(
    loop: DispatcherLoop,
    *,
    deadline: float | None = None,
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    loop._reap_futures()
    summaries = loop.client.list_projects()
    loop._refresh_runtime_projects(summaries)
    loop._cancel_inactive_tasks(summaries)
    loop._queue_container_cleanups(summaries)
    loop._dispatch_available(summaries)
    if loop.futures:
        _wait_for_futures(
            list(loop.futures), deadline=deadline, monotonic=monotonic,
        )
        loop._reap_futures()


def _create_project(http: TestClient) -> str:
    response = http.post(
        "/projects",
        headers={"Idempotency-Key": "mock-e2e-create-project"},
        json={"title": "integration", "origin": "start", "goal": "finish"},
    )
    assert response.status_code == 201
    return response.json()["project"]["id"]


def _get_goal_id(http: TestClient, project_id: str) -> str:
    return http.get(f"/projects/{project_id}").json()["goals"][0]["id"]


_OFFLINE_ORACLE_EXPECTATIONS = {
    "accepts-scripted-evidence": "mock fact for s002",
    "rejects-scripted-evidence": "fixture-only proof not produced by the chain",
}


def _offline_public_fixture() -> dict[str, Any]:
    """Return the public workload used to configure and seed every S0 sample."""
    config = _config(
        decide=_phase(
            "steps",
            all_outcomes=_DECIDE_OUTCOMES,
            rules=[{"fact_ids_gte": 3, "force": "complete"}],
        ),
        execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
    )
    return {
        "schema_version": "rabbit-offline-public-fixture/v1",
        "fixture_id": "mock-decide-execute-decide",
        "sample_seed": 1729,
        "project": {"title": "integration", "origin": "start", "goal": "finish"},
        "seed_step": {
            "from": ["origin"],
            "description": "seed step",
            "creator": "seed-worker",
            "fact": "seed fact",
        },
        "backend": "mock",
        "profile": "mock",
        "dispatch_config": config.model_dump(mode="json"),
    }


def _offline_fixture_digest(public_fixture: dict[str, Any]) -> str:
    canonical = json.dumps(
        public_fixture, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode()
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _offline_source_revision() -> str:
    return subprocess.check_output(
        ["git", "rev-parse", "HEAD"],
        cwd=Path(__file__).resolve().parents[3],
        text=True,
    ).strip()


class OfflineScriptedSampleManifest(BaseModel):
    """Resolved, secret-free identity for one test-only scripted workload."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)

    schema_version: Literal["rabbit-offline-scripted-sample/v1"]
    sample_kind: Literal["offline_scripted"]
    fixture_id: Literal["mock-decide-execute-decide"]
    fixture_digest: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    backend: Literal["mock"]
    seed: int = Field(ge=0)
    source_revision_label: str = Field(pattern=r"^[0-9a-f]{40}$")
    wall_cap_seconds: float = Field(gt=0)
    cutoff_semantics: Literal["between_dispatch_rounds"]


class OfflineScriptedSampleResult(BaseModel):
    """Externally judged result; unavailable runtime telemetry must stay null."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True, allow_inf_nan=False)

    schema_version: Literal["rabbit-offline-scripted-result/v1"]
    sample_id: str = Field(pattern=r"^offline-[0-9a-f]{32}$")
    manifest_digest: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    project_status: Literal["active", "completed"]
    external_verdict: Literal["accepted", "rejected", "censored"]
    solved: bool
    milestone_id: Literal["exact-scripted-evidence"]
    milestone_weight: float = Field(gt=0)
    weighted_milestone_achieved: float = Field(ge=0)
    timeout: bool
    cutoff_semantics: Literal["between_dispatch_rounds"]
    elapsed_monotonic_seconds: float = Field(ge=0)
    first_observed_valid_monotonic_seconds: float | None = Field(default=None, ge=0)
    provider_input_tokens: None
    provider_cache_input_tokens: None
    provider_output_tokens: None
    provider_cost_usd: None
    tool_call_count: None
    unavailable_tool_count: None

    @model_validator(mode="after")
    def _validate_external_verdict(self) -> "OfflineScriptedSampleResult":
        accepted = self.external_verdict == "accepted"
        if self.timeout != (self.external_verdict == "censored"):
            raise ValueError("timeout results must be censored and only timeout results are censored")
        if self.solved != accepted:
            raise ValueError("solved must come from a non-timeout accepted verdict")
        if accepted != (self.first_observed_valid_monotonic_seconds is not None):
            raise ValueError("only an accepted verdict has a first valid observation")
        if self.weighted_milestone_achieved != (self.milestone_weight if accepted else 0.0):
            raise ValueError("weighted milestone must follow the external verdict")
        if (
            self.first_observed_valid_monotonic_seconds is not None
            and self.first_observed_valid_monotonic_seconds > self.elapsed_monotonic_seconds
        ):
            raise ValueError("first valid observation cannot follow sample completion")
        return self


def _offline_manifest(
    public_fixture: dict[str, Any],
    *,
    wall_cap_seconds: float = 30.0,
) -> OfflineScriptedSampleManifest:
    return OfflineScriptedSampleManifest(
        schema_version="rabbit-offline-scripted-sample/v1",
        sample_kind="offline_scripted",
        fixture_id=public_fixture["fixture_id"],
        fixture_digest=_offline_fixture_digest(public_fixture),
        backend="mock",
        seed=public_fixture["sample_seed"],
        source_revision_label=_offline_source_revision(),
        wall_cap_seconds=wall_cap_seconds,
        cutoff_semantics="between_dispatch_rounds",
    )


def _offline_manifest_digest(manifest: OfflineScriptedSampleManifest) -> str:
    canonical = json.dumps(
        manifest.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
    ).encode()
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _offline_oracle(oracle_case: str, project: ProjectDetail) -> bool:
    expected = _OFFLINE_ORACLE_EXPECTATIONS[oracle_case]
    return any(fact.description == expected for fact in project.facts)


def _stop_and_join_report_agent() -> None:
    report_agent_service.stop_report_agent()
    thread = report_agent_service._thread
    if thread is not None:
        thread.join(timeout=2.0)
        assert not thread.is_alive(), "report agent did not stop before isolated S0 sample"


def _run_offline_scripted_sample(
    root: Path,
    monkeypatch: pytest.MonkeyPatch,
    manifest: OfflineScriptedSampleManifest,
    oracle_case: Literal["accepts-scripted-evidence", "rejects-scripted-evidence"],
    *,
    public_fixture: dict[str, Any] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
) -> OfflineScriptedSampleResult:
    public_fixture = public_fixture or _offline_public_fixture()
    assert manifest.fixture_digest == _offline_fixture_digest(public_fixture)
    assert manifest.fixture_id == public_fixture["fixture_id"]
    assert manifest.backend == public_fixture["backend"] == "mock"
    assert manifest.seed == public_fixture["sample_seed"]
    assert public_fixture["profile"] == public_fixture["dispatch_config"]["runtime"]["prompt_group"]
    sample_id = f"offline-{uuid.uuid4().hex}"
    sample_root = root / sample_id
    sample_root.mkdir()
    manifest_path = sample_root / "manifest.json"
    manifest_path.write_text(manifest.model_dump_json(indent=2) + "\n", encoding="utf-8")
    resolved = OfflineScriptedSampleManifest.model_validate_json(
        manifest_path.read_text(encoding="utf-8")
    )
    manifest_digest = _offline_manifest_digest(manifest)
    assert _offline_manifest_digest(resolved) == manifest_digest

    _stop_and_join_report_agent()
    with monkeypatch.context() as sample_patch:
        sample_patch.setattr(server_app_module, "start_report_agent", lambda: None)
        sample_patch.setattr(server_app_module, "stop_report_agent", lambda: None)
        sample_patch.setattr(db, "_db_path", None)
        db.migrate(sample_root / "cairn.db")
        headers = configure_authenticated_test_client(sample_patch)
        started = monotonic()
        deadline = started + manifest.wall_cap_seconds
        measurement_ended = started
        first_observed_valid: float | None = None
        timed_out = False

        with TestClient(app, headers=headers) as http:
            client = InProcessClient(http)
            loop = _loop(
                DispatchConfig.model_validate(public_fixture["dispatch_config"]),
                client,
                LocalContainerManager(),
            )
            project_definition = public_fixture["project"]
            response = http.post(
                "/projects",
                headers={"Idempotency-Key": "mock-e2e-create-project"},
                json=project_definition,
            )
            assert response.status_code == 201
            project_id = response.json()["project"]["id"]
            goal_id = _get_goal_id(http, project_id)
            seed_definition = public_fixture["seed_step"]
            seed = client.create_step(
                project_id,
                seed_definition["from"],
                seed_definition["description"],
                seed_definition["creator"],
                goal_id=goal_id,
            )
            assert seed.ok and seed.data
            claim = client.claim_step(
                project_id, seed.data["id"], seed_definition["creator"], "seed-claim"
            )
            assert claim.ok
            identity = ExecuteIdentity.from_headers(claim.headers)
            assert client.conclude_step(
                project_id,
                seed.data["id"],
                seed_definition["creator"],
                seed_definition["fact"],
                identity,
                "seed-commit",
            ).ok
            # The oracle's exact expected value is not part of the Objective or initial graph.
            assert (
                _OFFLINE_ORACLE_EXPECTATIONS[oracle_case]
                not in client.export_project(project_id)
            )

            try:
                project = client.get_project(project_id)
                oracle_accepted = _offline_oracle(oracle_case, project)
                for _round in range(3):
                    before_round = monotonic()
                    if before_round >= deadline:
                        timed_out = True
                        measurement_ended = before_round
                        break
                    try:
                        _dispatch_and_wait(
                            loop, deadline=deadline, monotonic=monotonic,
                        )
                    except _DispatchWaitTimeout:
                        timed_out = True
                        # Capture the measurement boundary before any best-effort
                        # status read or cleanup performed after the cutoff.
                        measurement_ended = monotonic()
                        try:
                            project = client.get_project(project_id)
                        except Exception:
                            pass
                        oracle_accepted = False
                        break
                    project = client.get_project(project_id)
                    measurement_ended = monotonic()
                    oracle_accepted = _offline_oracle(oracle_case, project)
                    if first_observed_valid is None and oracle_accepted:
                        first_observed_valid = measurement_ended - started
                    if measurement_ended >= deadline:
                        timed_out = True
                    if project.project.status == "completed" or timed_out:
                        break
            finally:
                loop.close()

    elapsed = measurement_ended - started
    accepted = not timed_out and oracle_accepted
    verdict = "censored" if timed_out else ("accepted" if oracle_accepted else "rejected")
    result = OfflineScriptedSampleResult(
        schema_version="rabbit-offline-scripted-result/v1",
        sample_id=sample_id,
        manifest_digest=manifest_digest,
        project_status=project.project.status,
        external_verdict=verdict,
        solved=accepted,
        milestone_id="exact-scripted-evidence",
        milestone_weight=1.0,
        weighted_milestone_achieved=1.0 if accepted else 0.0,
        timeout=timed_out,
        cutoff_semantics=manifest.cutoff_semantics,
        elapsed_monotonic_seconds=elapsed,
        first_observed_valid_monotonic_seconds=first_observed_valid if accepted else None,
        provider_input_tokens=None,
        provider_cache_input_tokens=None,
        provider_output_tokens=None,
        provider_cost_usd=None,
        tool_call_count=None,
        unavailable_tool_count=None,
    )
    result_path = sample_root / "result.json"
    result_path.write_text(result.model_dump_json(indent=2) + "\n", encoding="utf-8")
    loaded = OfflineScriptedSampleResult.model_validate_json(
        result_path.read_text(encoding="utf-8")
    )

    public_pair = manifest_path.read_text() + result_path.read_text()
    assert all(expected not in public_pair for expected in _OFFLINE_ORACLE_EXPECTATIONS.values())
    assert all(label not in public_pair for label in _OFFLINE_ORACLE_EXPECTATIONS)
    assert "secret" not in public_pair.lower()
    return loaded


# ══════════════════════════════════════════════════════════════════════════════
# Tests
# ══════════════════════════════════════════════════════════════════════════════


def test_offline_scripted_samples_use_external_verdict_not_project_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """This measures scripted false solves, not model solve rate or production latency."""
    public_fixture = _offline_public_fixture()
    oracle_cases = list(_OFFLINE_ORACLE_EXPECTATIONS)
    manifests = [_offline_manifest(public_fixture) for _oracle_case in oracle_cases]
    results = [
        _run_offline_scripted_sample(
            tmp_path,
            monkeypatch,
            manifest,
            oracle_case,
            public_fixture=public_fixture,
        )
        for manifest, oracle_case in zip(manifests, oracle_cases, strict=True)
    ]

    assert [result.project_status for result in results] == ["completed", "completed"]
    assert [result.external_verdict for result in results] == ["accepted", "rejected"]
    assert [result.solved for result in results] == [True, False]
    assert [result.weighted_milestone_achieved for result in results] == [1.0, 0.0]
    assert all(not result.timeout for result in results)
    assert all(result.cutoff_semantics == "between_dispatch_rounds" for result in results)
    assert results[0].first_observed_valid_monotonic_seconds is not None
    assert (
        results[0].first_observed_valid_monotonic_seconds
        <= results[0].elapsed_monotonic_seconds
    )
    assert results[1].first_observed_valid_monotonic_seconds is None
    assert all(
        value is None
        for result in results
        for value in (
            result.provider_input_tokens,
            result.provider_cache_input_tokens,
            result.provider_output_tokens,
            result.provider_cost_usd,
            result.tool_call_count,
            result.unavailable_tool_count,
        )
    )
    assert manifests[0].fixture_digest == manifests[1].fixture_digest
    assert results[0].sample_id != results[1].sample_id
    assert results[0].manifest_digest == results[1].manifest_digest
    assert {
        (tmp_path / result.sample_id / "cairn.db").resolve() for result in results
    } == {path.resolve() for path in tmp_path.glob("offline-*/cairn.db")}
    assert server_app_module.start_report_agent is report_agent_service.start_report_agent
    assert server_app_module.stop_report_agent is report_agent_service.stop_report_agent


def test_offline_public_fixture_digest_is_stable_and_covers_rules_and_seed() -> None:
    first = _offline_public_fixture()
    identical = _offline_public_fixture()
    changed_seed = json.loads(json.dumps(first))
    changed_seed["sample_seed"] = 1730
    changed_seed_fact = json.loads(json.dumps(first))
    changed_seed_fact["seed_step"]["fact"] = "different public seed fact"
    changed_rule = json.loads(json.dumps(first))
    decide = json.loads(changed_rule["dispatch_config"]["workers"][0]["env"]["MOCK_DECIDE"])
    decide["rules"][0]["fact_ids_gte"] = 4
    changed_rule["dispatch_config"]["workers"][0]["env"]["MOCK_DECIDE"] = json.dumps(decide)

    digest = _offline_fixture_digest(first)
    assert _offline_fixture_digest(identical) == digest
    assert _offline_fixture_digest(changed_seed) != digest
    assert _offline_fixture_digest(changed_seed_fact) != digest
    assert _offline_fixture_digest(changed_rule) != digest
    assert all(
        expected not in json.dumps(first)
        for expected in _OFFLINE_ORACLE_EXPECTATIONS.values()
    )


def test_offline_completed_after_deadline_is_serialized_as_censored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeClock:
        now = 100.0

        def __call__(self) -> float:
            return self.now

        def advance(self, seconds: float) -> None:
            self.now += seconds

    public_fixture = _offline_public_fixture()
    manifest = _offline_manifest(public_fixture, wall_cap_seconds=3.0)
    clock = FakeClock()
    dispatch = _dispatch_and_wait
    rounds = 0

    def dispatch_and_advance(
        loop: DispatcherLoop,
        *,
        deadline: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        nonlocal rounds
        dispatch(loop, deadline=deadline, monotonic=monotonic)
        rounds += 1
        clock.advance(2.0 if rounds == 3 else 1.0)

    monkeypatch.setitem(globals(), "_dispatch_and_wait", dispatch_and_advance)
    result = _run_offline_scripted_sample(
        tmp_path,
        monkeypatch,
        manifest,
        "accepts-scripted-evidence",
        public_fixture=public_fixture,
        monotonic=clock,
    )

    assert rounds == 3
    assert result.project_status == "completed"
    assert result.external_verdict == "censored"
    assert result.timeout is True
    assert result.solved is False
    assert result.weighted_milestone_achieved == 0.0
    assert result.first_observed_valid_monotonic_seconds is None
    assert result.elapsed_monotonic_seconds == 4.0
    assert OfflineScriptedSampleResult.model_validate_json(
        (tmp_path / result.sample_id / "result.json").read_text()
    ) == result


def test_wait_for_futures_uses_absolute_deadline_and_preserves_error_type(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeClock:
        now = 10.0

        def __call__(self) -> float:
            return self.now

    clock = FakeClock()
    completed: Future[str] = Future()
    completed.set_result("done")
    observed_timeouts: list[float] = []
    original_wait = wait

    def capture_wait(futures, *, timeout):
        observed_timeouts.append(timeout)
        return set(futures), set()

    monkeypatch.setitem(globals(), "wait", capture_wait)
    clock.now = 12.0  # Work before the wait consumed two seconds of the budget.
    _wait_for_futures([completed], deadline=15.0, monotonic=clock)
    assert observed_timeouts == [3.0]

    raced: Future[str] = Future()

    def finish_after_wait_snapshot(futures, *, timeout):
        raced.set_result("late")
        return set(), set(futures)

    monkeypatch.setitem(globals(), "wait", finish_after_wait_snapshot)
    with pytest.raises(_DispatchWaitTimeout):
        _wait_for_futures([raced], deadline=15.0, monotonic=clock)

    monkeypatch.setitem(globals(), "wait", original_wait)
    task_timeout: Future[str] = Future()
    task_timeout.set_exception(FutureTimeoutError())
    with pytest.raises(FutureTimeoutError):
        _wait_for_futures([task_timeout])


def test_offline_future_timeout_still_serializes_censored_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeClock:
        now = 10.0

        def __call__(self) -> float:
            return self.now

        def advance(self, seconds: float) -> None:
            self.now += seconds

    public_fixture = _offline_public_fixture()
    manifest = _offline_manifest(public_fixture, wall_cap_seconds=30.0)
    clock = FakeClock()

    def time_out(
        _loop: DispatcherLoop,
        *,
        deadline: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        assert deadline == 40.0
        assert monotonic is clock
        clock.advance(3.0)
        raise _DispatchWaitTimeout

    original_get_project = InProcessClient.get_project
    project_reads = 0

    def slow_timeout_status_read(self: InProcessClient, project_id: str) -> ProjectDetail:
        nonlocal project_reads
        project = original_get_project(self, project_id)
        project_reads += 1
        if project_reads == 2:  # Best-effort read after the timeout boundary.
            clock.advance(20.0)
        return project

    monkeypatch.setitem(globals(), "_dispatch_and_wait", time_out)
    monkeypatch.setattr(InProcessClient, "get_project", slow_timeout_status_read)
    result = _run_offline_scripted_sample(
        tmp_path,
        monkeypatch,
        manifest,
        "accepts-scripted-evidence",
        public_fixture=public_fixture,
        monotonic=clock,
    )

    assert result.project_status == "active"
    assert result.external_verdict == "censored"
    assert result.timeout is True
    assert result.solved is False
    assert result.elapsed_monotonic_seconds == 3.0
    assert clock.now == 33.0
    assert (tmp_path / result.sample_id / "result.json").is_file()

    def execution_error(
        _loop: DispatcherLoop,
        *,
        deadline: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        raise RuntimeError("execution failed")

    monkeypatch.setitem(globals(), "_dispatch_and_wait", execution_error)
    with pytest.raises(RuntimeError, match="execution failed"):
        _run_offline_scripted_sample(
            tmp_path,
            monkeypatch,
            manifest,
            "accepts-scripted-evidence",
            public_fixture=public_fixture,
            monotonic=clock,
        )


def test_offline_schemas_reject_non_finite_timing() -> None:
    public_fixture = _offline_public_fixture()
    manifest_data = _offline_manifest(public_fixture).model_dump()
    for value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError):
            OfflineScriptedSampleManifest.model_validate(
                manifest_data | {"wall_cap_seconds": value}
            )

    result_data = {
        "schema_version": "rabbit-offline-scripted-result/v1",
        "sample_id": "offline-" + "0" * 32,
        "manifest_digest": "sha256:" + "0" * 64,
        "project_status": "completed",
        "external_verdict": "accepted",
        "solved": True,
        "milestone_id": "exact-scripted-evidence",
        "milestone_weight": 1.0,
        "weighted_milestone_achieved": 1.0,
        "timeout": False,
        "cutoff_semantics": "between_dispatch_rounds",
        "elapsed_monotonic_seconds": 1.0,
        "first_observed_valid_monotonic_seconds": 1.0,
        "provider_input_tokens": None,
        "provider_cache_input_tokens": None,
        "provider_output_tokens": None,
        "provider_cost_usd": None,
        "tool_call_count": None,
        "unavailable_tool_count": None,
    }
    for field in (
        "elapsed_monotonic_seconds",
        "first_observed_valid_monotonic_seconds",
    ):
        for value in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValueError):
                OfflineScriptedSampleResult.model_validate(result_data | {field: value})


def test_mock_scheduler_decide_completes_project_end_to_end(http_client: TestClient) -> None:
    """Decide sees the initial project, determines the goal is already met, completes it."""
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
        ),
        client,
        containers,
    )
    project_id = _create_project(http_client)

    try:
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
    finally:
        loop.close()

    assert project.project.status == "completed"
    # Goal satisfaction is linked directly to evidence Facts; it is not a
    # synthetic Step because Steps must represent Fact-producing execution.
    assert project.steps == []
    assert [g.status for g in project.goals] == ["completed"]
    assert project.goals[0].from_ == ["origin"]


def test_mock_scheduler_runs_decide_execute_decide_complete_chain(http_client: TestClient) -> None:
    """Decide proposes a step, Execute runs it, Decide sees new fact and completes."""
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(
        _config(
            decide=_phase("steps", all_outcomes=_DECIDE_OUTCOMES, rules=[{"fact_ids_gte": 3, "force": "complete"}]),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
        ),
        client,
        containers,
    )
    project_id = _create_project(http_client)
    goal_id = _get_goal_id(http_client, project_id)

    # Seed a fact so the project has something to work with
    seed = client.create_step(project_id, ["origin"], "seed step", "seed-worker", goal_id=goal_id)
    assert seed.ok
    sid = seed.data["id"] if seed.data else "s001"
    claim = client.claim_step(project_id, sid, "seed-worker", "seed-claim")
    assert claim.ok
    identity = ExecuteIdentity.from_headers(claim.headers)
    client.conclude_step(project_id, sid, "seed-worker", "seed fact", identity, "seed-commit")

    try:
        # Round 1: Decide → steps (fact_count=2, will propose 1 step)
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
        assert len(project.facts) >= 2  # origin + seed fact

        # Round 2: Execute the step → produces a new fact
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
        assert len(project.facts) >= 3  # now 3 facts, rule triggers "complete"

        # Round 3: Decide → complete (fact_ids_gte=3 rule fires)
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
        archived_decisions = list(
            loop.decision_recovery.root.glob("archived-*.json"),
        )
    finally:
        loop.close()

    assert project.project.status == "completed"
    assert archived_decisions
    assert [g.status for g in project.goals] == ["completed"]
    with db.get_conn() as conn:
        runtime_terminal_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'runtime_terminal'",
            (project_id,),
        ).fetchone()[0]
        cleanup_event_count = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'cleanup_confirmed'",
            (project_id,),
        ).fetchone()[0]
        cleanup_confirmed_count = conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND cleanup_confirmed = 1",
            (project_id,),
        ).fetchone()[0]
    assert runtime_terminal_count == 1
    assert cleanup_event_count == cleanup_confirmed_count == 0


def test_execute_completion_precedes_fresh_decision_snapshot_and_unrelated_apply(
    http_client: TestClient,
) -> None:
    client = InProcessClient(http_client)
    project_id = _create_project(http_client)
    created = client.create_step(project_id, ["origin"], "Count fixture rows", "operator")
    assert created.ok, created.text
    step_id = created.data["id"]
    execute = client.claim_step(project_id, step_id, "counter", "claim-count")
    assert execute.ok, execute.text
    execute_identity = ExecuteIdentity.from_headers(execute.headers)
    [before] = client.list_projects()

    def assert_decision_waits() -> None:
        deferred = client.claim_decision(project_id, "planner", "initial", "claim-plan")
        assert deferred.status_code == 409, deferred.text
        assert deferred.data["detail"]["code"] == "EXECUTIONS_ACTIVE"
        [waiting] = client.list_projects()
        assert waiting.decide_generation == before.decide_generation

    assert_decision_waits()  # Claimed, but the worker has not started yet.
    heartbeat = client.step_heartbeat(project_id, step_id, "counter", execute_identity)
    assert heartbeat.ok, heartbeat.text
    assert_decision_waits()  # Running; existing Execute authority still works.
    concluded = client.conclude_step(
        project_id, step_id, "counter", "Counted two rows", execute_identity, "commit-count",
    )
    assert concluded.ok, concluded.text
    [ready] = client.list_projects()
    assert ready.planning_revision > before.planning_revision

    decision = client.claim_decision(project_id, "planner", "initial", "claim-plan")
    assert decision.ok and isinstance(decision.data, DecisionClaim), decision.text
    frozen = decision.data.identity
    assert frozen.planning_revision == ready.planning_revision
    snapshot = ProjectDetail.model_validate_json(client.get_decision_snapshot(project_id, frozen))
    [finished_step] = snapshot.steps
    assert finished_step.id == step_id and finished_step.to is not None
    # The proposed Step only references the origin, not the new Fact.
    plan = PlanDeltaRequest.model_validate({
        "basis": frozen.basis(),
        "steps": [{"client_key": "sum", "from": ["origin"], "description": "Sum fixture rows"}],
    })
    applied = client.apply_plan(project_id, frozen, plan, "apply-plan")
    assert applied.ok, applied.text
    assert set(applied.data.created_steps) == {"sum"}


def test_quarantined_duplicate_plan_is_incomplete_without_retriggering_decision(http_client: TestClient) -> None:
    client = InProcessClient(http_client)
    project_id = _create_project(http_client)
    created = client.create_step(project_id, ["origin"], "Count fixture rows", "operator")
    assert created.ok, created.text
    step_id = created.data["id"]
    execute = client.claim_step(project_id, step_id, "counter", "claim-count")
    assert execute.ok, execute.text
    released = client.release_step(
        project_id, step_id, "counter", ExecuteIdentity.from_headers(execute.headers), "release-count",
    )
    assert released.ok, released.text
    # A quarantined Step is not runnable, but still open for deduplication.
    assert client.get_project(project_id).reconciliation_required_step_ids == [step_id]

    decision = client.claim_decision(project_id, "planner", "initial", "claim-plan")
    assert decision.ok and isinstance(decision.data, DecisionClaim), decision.text
    frozen = decision.data.identity
    plan = PlanDeltaRequest.model_validate({
        "basis": frozen.basis(),
        "steps": [{"client_key": "retry-count", "from": ["origin"], "description": "Count fixture rows"}],
    })
    applied = client.apply_plan(project_id, frozen, plan, "apply-plan")
    assert applied.ok, applied.text
    assert applied.data.outcome == "incomplete"
    assert applied.data.created_steps == {}
    assert applied.data.skipped_duplicate_step_keys == ["retry-count"]
    assert applied.data.planning_revision == frozen.planning_revision
    replay = client.apply_plan(project_id, frozen, plan, "apply-plan")
    assert replay.ok and replay.data == applied.data, replay.text
    assert replay.headers["X-Rabbit-Receipt-Replayed"] == "true"

    loop = _loop(
        _config(decide=_phase("steps"), execute=_phase("fact")), client, LocalContainerManager(),
    )
    try:
        for _ in range(2):
            _dispatch_and_wait(loop)
            [summary] = client.list_projects()
            assert summary.decide_generation == frozen.generation
            assert not summary.decision_event_pending
        assert [step.id for step in client.get_project(project_id).steps] == [step_id]
    finally:
        loop.close()


def test_mock_scheduler_defers_knowledge_decide_until_ready_queue_needs_top_up(
    http_client: TestClient,
) -> None:
    client = InProcessClient(http_client)
    loop = _loop(
        _config(
            decide=_phase("steps", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
        ),
        client,
        LocalContainerManager(),
    )
    project_id = _create_project(http_client)

    try:
        _dispatch_and_wait(loop)  # Initial Decide adds one Step.
        for description in ("Count fixture rows", "Summarize fixture columns"):
            created = client.create_step(project_id, ["origin"], description, "operator")
            assert created.ok, created.text

        _dispatch_and_wait(loop)  # First Execute creates the pending knowledge.
        [covered] = client.list_projects()
        assert covered.decide_generation == 1
        assert covered.knowledge_revision > covered.acknowledged_knowledge_revision
        assert covered.unclaimed_step_count == 2  # One Execute slot + one spare.

        _dispatch_and_wait(loop)  # At the threshold, choose Execute, not Decide.
        [low] = client.list_projects()
        assert low.decide_generation == covered.decide_generation
        assert low.knowledge_revision > covered.knowledge_revision
        assert low.unclaimed_step_count == 1

        _dispatch_and_wait(loop)  # Below the threshold, plan a replacement Step.
        [replenished] = client.list_projects()
        assert replenished.decide_generation == low.decide_generation + 1
        assert replenished.acknowledged_knowledge_revision == low.knowledge_revision
        assert replenished.unclaimed_step_count == 2
    finally:
        loop.close()


def test_config_rejects_missing_decide_activity_worker() -> None:
    """A Cairn-Y runtime must be able to perform both core activities."""
    with pytest.raises(ValueError, match="worker must support decide"):
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
            task_types=["execute"],
        )


def test_task_healthcheck_healthy_worker_completes_end_to_end(http_client: TestClient) -> None:
    """With startup_and_task healthcheck, a healthy worker completes the project."""
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
            worker_healthcheck="startup_and_task",
        ),
        client,
        containers,
    )
    project_id = _create_project(http_client)

    try:
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
    finally:
        loop.close()

    assert project.project.status == "completed"


def test_task_healthcheck_failure_aborts_task_and_cools_down_worker(http_client: TestClient) -> None:
    """Unhealthy worker → task aborted, worker put on cooldown."""
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
            worker_healthcheck="startup_and_task",
            healthcheck=_phase("fail", all_outcomes=["ok", "fail"]),
        ),
        client,
        containers,
    )
    project_id = _create_project(http_client)

    try:
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
    finally:
        loop.close()

    assert project.project.status == "active"
    assert "mock-worker" in loop.worker_unhealthy_until


def test_failed_task_uses_project_worker_backoff(http_client: TestClient) -> None:
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
        ),
        client,
        containers,
    )
    future: Future[str] = Future()
    future.set_result("failed")
    loop.futures[future] = RunningTask(
        "proj_001", "decide", "mock-worker", TaskCancellation(),
        execution_identity=DecisionIdentity(
            execution_id="00000000-0000-4000-8000-000000000002",
            project_epoch=0, generation=1,
            lease_expires_at="2099-01-01T00:00:00Z",
            knowledge_revision=0, planning_revision=0, event_seq=0,
            snapshot_sha256="0" * 64,
        ),
        release_key="release-key",
    )

    try:
        loop._reap_futures()
        key = ("proj_001", "decide", "mock-worker")
        assert loop.worker_failure_counts[key] == 1
        assert loop.worker_failed_until[key] > 0
        selection = loop._select_worker("proj_001", "decide")
    finally:
        loop.close()

    assert selection.worker is None
    assert selection.blocked_failed


def _failover_config() -> DispatchConfig:
    def worker(name: str, priority: int, healthcheck: str) -> dict:
        return {
            "name": name,
            "type": "mock",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": priority,
            "env": {
                "MOCK_HEALTHCHECK": healthcheck,
                "MOCK_DECIDE": _phase("complete", all_outcomes=_DECIDE_OUTCOMES),
                "MOCK_EXECUTE": _phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
                "MOCK_EXECUTE_CONCLUDE": _phase("fact", all_outcomes=_EXECUTE_CONCLUDE_OUTCOMES),
            },
        }

    return DispatchConfig.model_validate(
        {
            "server": "in-process",
            "runtime": {
                "interval": 1,
                "max_workers": 1,
                "max_running_projects": 1,
                "max_project_workers": 1,
                "healthcheck_timeout": 2,
                "worker_healthcheck": "startup_and_task",
                "prompt_group": "mock",
            },
            "tasks": {
                "decide": {"timeout": 2, "max_steps": 1},
                "execute": {"timeout": 2, "conclude_timeout": 2},
            },
            "container": {"image": "unused", "network_mode": "host", "completed_action": "stop"},
            "workers": [
                worker("bad", 0, _phase("fail", all_outcomes=["ok", "fail"])),
                worker("good", 1, _phase("ok")),
            ],
        }
    )


def test_unhealthy_worker_fails_over_to_healthy_worker(http_client: TestClient) -> None:
    """Bad worker fails health check, good worker takes over and completes."""
    client = InProcessClient(http_client)
    containers = LocalContainerManager()
    loop = _loop(_failover_config(), client, containers)
    project_id = _create_project(http_client)

    try:
        # Round 1: 'bad' (priority 0) chosen first, health check fails → cooldown
        _dispatch_and_wait(loop)
        assert "bad" in loop.worker_unhealthy_until
        assert client.get_project(project_id).project.status == "active"

        # Round 2: 'bad' still cooling down → 'good' takes over and completes
        _dispatch_and_wait(loop)
        project = client.get_project(project_id)
    finally:
        loop.close()

    assert project.project.status == "completed"
    assert project.goals[0].completed_by == "good"


class CaptureExecutor:
    def __init__(self, *, fail: bool = False):
        self.fail = fail
        self.calls: list[tuple[tuple, dict]] = []

    def submit(self, *args, **kwargs):
        if self.fail:
            raise RuntimeError("injected submit failure")
        self.calls.append((args, kwargs))
        return Future()


class HeaderlessSchedulingClient:
    def __init__(self, delegate: InProcessClient):
        self.delegate = delegate

    def __getattr__(self, name):
        return getattr(self.delegate, name)

    def get_project_for_scheduling(self, project_id: str) -> SchedulingProjectDetail:
        project = self.delegate.get_project(project_id)
        return validate_scheduling_project_response(
            project.model_dump(mode="json", by_alias=True), {}, project_id=project_id,
        )


class UncertainClaimClient:
    def __init__(self, delegate: InProcessClient, mode: str):
        self.delegate = delegate
        self.mode = mode
        self.claim_keys: list[str] = []
        self.receipt_keys: list[str] = []
        self.first = True

    def __getattr__(self, name):
        return getattr(self.delegate, name)

    def claim_step(
        self, project_id: str, step_id: str, worker: str, key: str, *,
        expected_project_epoch: int,
    ) -> ApiResult:
        self.claim_keys.append(key)
        committed = self.delegate.claim_step(
            project_id, step_id, worker, key, expected_project_epoch=expected_project_epoch,
        )
        if self.first:
            self.first = False
            if self.mode == "stripped":
                return ApiResult(committed.status_code, committed.data, committed.text, headers={})
            return ApiResult(committed.status_code, None, "{broken", committed.headers, uncertain=True)
        return committed

    def replay_step_claim_receipt(
        self, project_id: str, step_id: str, worker: str, key: str, *,
        expected_project_epoch: int | None = None,
    ) -> ApiResult:
        self.receipt_keys.append(key)
        return self.delegate.replay_step_claim_receipt(
            project_id, step_id, worker, key, expected_project_epoch=expected_project_epoch,
        )


def _seed_open_execute_step(client: InProcessClient, http: TestClient) -> tuple[str, str]:
    project_id = _create_project(http)
    created = client.create_step(project_id, ["origin"], "execute me", "decider")
    assert created.ok
    assert isinstance(created.data, dict)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = knowledge_revision, "
            "acknowledged_decision_event_seq = event_seq WHERE id = ?",
            (project_id,),
        )
    return project_id, created.data["id"]


def _prepare_execute_loop(client, recovery_root) -> DispatcherLoop:
    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
        ),
        client,
        LocalContainerManager(),
    )
    loop.executor.shutdown(wait=True)
    loop.executor = CaptureExecutor()
    loop.step_recovery = StepRecoveryStore(recovery_root)
    return loop


def _set_clock_past_lease(monkeypatch, lease_expires_at: str) -> None:
    elapsed = datetime.fromisoformat(lease_expires_at) + timedelta(seconds=1)

    class ExpiredClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return elapsed.astimezone(tz) if tz else elapsed.replace(tzinfo=None)

    for module in (automation, executions):
        monkeypatch.setattr(module, "datetime", ExpiredClock)
    for module in (automation, services):
        monkeypatch.setattr(module, "utcnow", lambda: elapsed.strftime("%Y-%m-%dT%H:%M:%SZ"))


def _pinned_decision_record(client, store, project, worker, identity):
    snapshot = client.get_decision_snapshot(project.id, identity)
    pin = derive_decision_context_pin(
        snapshot, identity, project_id=project.id, project_created_at=project.created_at,
    )
    record = store.new_record(project, worker, "initial", worker_identity(worker))
    record.update(
        status="running",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
        snapshot_json=snapshot.decode(),
        context_policy=pin.policy,
        context_sha256=pin.sha256,
    )
    return record


def _begin_prior_decision_attempt(record):
    begin_cleanup_observation(record, owner_digest=cleanup_owner_digest(
        "decide", record["project_id"], record["project_instance"], record["execution_id"],
        record["project_epoch"], record["generation"], record["snapshot_sha256"], "decide",
    ))


@pytest.mark.parametrize("task_kind", ["decide", "execute"])
def test_restart_after_shutdown_at_final_claim_gate_launches_same_execution_with_cleanup(
    http_client: TestClient, tmp_path, monkeypatch, task_kind: str,
) -> None:
    first = _prepare_execute_loop(InProcessClient(http_client), tmp_path / "steps")
    first.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")

    class Client(InProcessClient):
        claim_keys = []
        receipt_keys = []

        def claim_decision(self, project_id, worker, trigger, key):
            result = super().claim_decision(project_id, worker, trigger, key)
            self.claim_keys.append(key)
            first.request_shutdown()
            return result

        def claim_step(self, project_id, step_id, worker, key, *, expected_project_epoch):
            result = super().claim_step(
                project_id, step_id, worker, key, expected_project_epoch=expected_project_epoch,
            )
            self.claim_keys.append(key)
            first.request_shutdown()
            return result

        def replay_step_claim_receipt(self, project_id, step_id, worker, key, *, expected_project_epoch):
            self.receipt_keys.append(key)
            return super().replay_step_claim_receipt(
                project_id, step_id, worker, key, expected_project_epoch=expected_project_epoch,
            )

    client = first.client = Client(http_client)
    if task_kind == "decide":
        project_id = _create_project(http_client)
        step_id = None
    else:
        project_id, step_id = _seed_open_execute_step(client, http_client)

    assert first._try_dispatch_project(client.list_projects()[0]) is False
    assert first.executor.calls == []
    saved = (
        first.decision_recovery.load(project_id) if step_id is None
        else first.step_recovery.load(project_id, step_id)
    )
    assert saved["status"] == ("running" if step_id is None else "submit_pending")
    claim_key = saved["claim_key" if step_id is None else "submission_key"]
    execution_id = saved["execution_id"]
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (execution_id,),
        ).fetchone()
    assert tuple(execution) == ("running" if step_id is None else "claimed", 0)

    launches = []
    start = LocalProcess.start
    communicate = LocalProcess.communicate

    def start_worker(process, admission=None):
        if step_id is not None:
            # The worker, not submission, crosses the durable launch boundary.
            assert first.step_recovery.load(project_id, step_id)["status"] == "running"
        start(process, admission)
        launches.append(process)

    def observed_cleanup(process, timeout):
        result = communicate(process, timeout)
        # Model the platform-specific supervisor report after the mock CLI exits.
        return replace(result, reaped=True, pipes_drained=True, processes_remaining=0,
                       cleanup_supervisor_id=WINDOWS_JOB_CLEANUP_SUPERVISOR)

    monkeypatch.setattr(LocalProcess, "start", start_worker)
    monkeypatch.setattr(LocalProcess, "communicate", observed_cleanup)
    restarted = _loop(first.config, client, LocalContainerManager())
    restarted.step_recovery = StepRecoveryStore(first.step_recovery.root)
    restarted.decision_recovery = DecisionRecoveryStore(first.decision_recovery.root)
    try:
        assert restarted._try_dispatch_project(client.list_projects()[0]) is True
        [(future, task)] = restarted.futures.items()
        assert task.task_type == task_kind
        assert task.execution_identity.execution_id == execution_id
        assert not task.cancellation.is_cancelled
        assert future.result(timeout=5) == "success"
    finally:
        restarted.close()

    assert len(launches) == 1
    assert client.claim_keys == [claim_key]
    assert client.receipt_keys == ([claim_key] if step_id is not None else [])
    with db.get_conn() as conn:
        executions_for_project = conn.execute(
            "SELECT execution_id, status, cleanup_confirmed FROM executions WHERE project_id = ?",
            (project_id,),
        ).fetchall()
        runtime_events = conn.execute(
            "SELECT type FROM events WHERE execution_id = ? "
            "AND type IN ('runtime_terminal', 'cleanup_confirmed') ORDER BY event_seq",
            (execution_id,),
        ).fetchall()
    assert [tuple(row) for row in executions_for_project] == [(execution_id, "succeeded", 1)]
    assert [row["type"] for row in runtime_events] == (
        ["cleanup_confirmed"] if step_id is None else ["runtime_terminal", "cleanup_confirmed"]
    )
    assert http_client.get(f"/projects/{project_id}/lifecycle").json()["resume_blockers"] == []


@pytest.mark.parametrize("blocked_by", ["key", "identity", "expired", "terminal", "running"])
def test_execute_submit_pending_recovery_requires_current_matching_claim(
    http_client: TestClient, tmp_path, monkeypatch, blocked_by: str,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    assert loop._try_dispatch_project(client.list_projects()[0]) is True
    record = loop.step_recovery.load(project_id, step_id)
    assert record["status"] == "submit_pending"
    [(args, _kwargs)] = loop.executor.calls
    identity = args[8]
    if blocked_by == "key":
        loop.step_recovery.save({**record, "submission_key": "not-the-claim-key"})
    elif blocked_by == "identity":
        loop.step_recovery.save({**record, "generation": identity.generation + 1})
    elif blocked_by == "expired":
        _set_clock_past_lease(monkeypatch, identity.lease_expires_at)
        # Call the recovery lane before a scheduler read materializes expiry:
        # the receipt itself must refuse the elapsed, still-pointed-to claim.
        assert loop._dispatch_execute(args[4], args[5], args[6], fresh_claim_allowed=False) is False
    elif blocked_by == "terminal":
        assert client.release_step(project_id, step_id, record["worker"], identity, "release").ok
    else:
        loop.step_recovery.save({**record, "status": "running"})

    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    assert restarted._try_dispatch_project(client.list_projects()[0]) is False
    assert restarted.executor.calls == []
    with db.get_conn() as conn:
        executions_for_project = conn.execute(
            "SELECT execution_id, status FROM executions WHERE project_id = ?", (project_id,),
        ).fetchall()
    assert [tuple(row) for row in executions_for_project] == [
        (identity.execution_id, {"expired": "expired", "terminal": "cancelled"}.get(blocked_by, "claimed")),
    ]


@pytest.mark.parametrize(("field", "invalid_value"), [
    ("cleanup_delivery_blocked", True), ("cleanup_retry_after", 1), ("last_cleanup_event_status", 409),
    *((key, "x" * 129) for key in ("commit_key", "release_key", "submission_key", "runtime_terminal_key", "cleanup_event_key")),
    pytest.param("commit_key", "valid\ninvalid", id="embedded-newline"),
    pytest.param("cleanup_event_key", None, id="collides-with-commit-key"),
    (None, None),
])
def test_submit_pending_requires_pristine_delivery_and_distinct_wire_bounded_keys(http_client, tmp_path, field, invalid_value):
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    assert loop._try_dispatch_project(client.list_projects()[0])
    pending = loop.step_recovery.load(project_id, step_id)
    if field is None:
        pending.update(commit_key="x" * 128, cleanup_event_key="y" * 128)
    elif invalid_value is None:
        pending[field] = pending["commit_key"]
    else:
        pending[field] = invalid_value
    loop.step_recovery.save(pending)
    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    if field is not None:
        assert restarted.step_recovery.load(project_id, step_id)["reason"] == "checkpoint_unreadable"
        assert not restarted._try_dispatch_project(client.list_projects()[0])
        assert not restarted.executor.calls
    else:
        assert restarted.step_recovery.load(project_id, step_id) == pending
        assert restarted._try_dispatch_project(client.list_projects()[0])
        [(args, kwargs)] = restarted.executor.calls
        assert args[0](*args[1:], **kwargs) == "success"


def test_queued_execute_preserves_commit_checkpoint_for_recreated_instance(http_client, tmp_path):
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    original = loop.step_recovery.load(project_id, step_id)
    replacement = {
        **original, "status": "commit_pending", "execution_id": str(uuid.uuid4()),
        "instance": ["2098-01-01T00:00:00Z", "2098-01-01T00:00:01Z"],
        "payload": {"description": "Replacement result"}, "commit_attempts": 1,
    }
    loop.step_recovery.save(replacement)
    saved = loop.step_recovery.load_with_digest(project_id, step_id)
    assert saved[0] == replacement

    assert args[0](*args[1:], **kwargs) == "needs_attention"
    assert loop.step_recovery.load_with_digest(project_id, step_id) == saved
    assert not list(loop.step_recovery.root.glob("archived-*.json"))


@pytest.mark.parametrize("exhaust", [False, True], ids=["recovers", "exhausts"])
def test_pristine_execute_backs_off_initial_heartbeat_on_same_claim(http_client, tmp_path, monkeypatch, exhaust):
    class Client(InProcessClient):
        failures_remaining = 2 if exhaust else 1
        claim_keys = []
        receipt_keys = []
        releases = []

        def claim_step(self, pid, sid, worker, key, **kwargs):
            self.claim_keys.append(key)
            return super().claim_step(pid, sid, worker, key, **kwargs)

        def replay_step_claim_receipt(self, pid, sid, worker, key, **kwargs):
            self.receipt_keys.append(key)
            return super().replay_step_claim_receipt(pid, sid, worker, key, **kwargs)

        def step_heartbeat(self, *args):
            if self.failures_remaining:
                self.failures_remaining -= 1
                return ApiResult(503)
            return super().step_heartbeat(*args)

        def release_step(self, *args):
            self.releases.append(args)
            return super().release_step(*args)

    client = Client(http_client)
    pid, sid = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.config.tasks.execute.recovery_attempts = 2
    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    pristine = loop.step_recovery.load(pid, sid)
    key = pristine["submission_key"]
    identity = args[8]

    def forbid_setup(*_args):
        pytest.fail("initial heartbeat failure must stop before backend setup")

    monkeypatch.setattr(loop.container_manager, "ensure_running", forbid_setup)
    assert args[0](*args[1:], **kwargs) == "submit_pending"
    waiting = loop.step_recovery.load(pid, sid)
    assert waiting["status"] == "submit_pending" and waiting["retry_after"] > time.time()
    assert waiting["submission_key"] == key and waiting["execution_id"] == identity.execution_id
    assert waiting.get("cleanup_observation") is None and client.releases == []
    with db.get_conn() as conn:
        assert tuple(conn.execute(
            "SELECT status, started_at FROM executions WHERE execution_id = ?", (identity.execution_id,),
        ).fetchone()) == ("claimed", None)

    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    restarted.config.tasks.execute.recovery_attempts = 2
    assert not restarted._try_dispatch_project(client.list_projects()[0])
    assert client.receipt_keys == []
    monkeypatch.setattr(time, "time", lambda: waiting["retry_after"])
    assert restarted._try_dispatch_project(client.list_projects()[0])
    [(args, kwargs)] = restarted.executor.calls
    assert args[8] == identity
    if exhaust:
        monkeypatch.setattr(restarted.container_manager, "ensure_running", forbid_setup)
        assert args[0](*args[1:], **kwargs) == "failed"
        assert restarted.step_recovery.load(pid, sid)["status"] == "needs_attention"
        assert len(client.releases) == 1 and client.releases[0][-2:] == (identity, pristine["release_key"])
        restarted.futures.clear()
        assert not restarted._try_dispatch_project(client.list_projects()[0])
    else:
        assert args[0](*args[1:], **kwargs) == "success"
        assert client.releases == []
    assert client.claim_keys == client.receipt_keys == [key]
    with db.get_conn() as conn:
        rows = conn.execute("SELECT execution_id, status FROM executions WHERE project_id = ?", (pid,)).fetchall()
    assert [tuple(row) for row in rows] == [(identity.execution_id, "cancelled" if exhaust else "succeeded")]


def test_exhausted_submit_admission_freezes_runtime_terminal_before_release(http_client, tmp_path) -> None:
    class CrashAfterRelease(BaseException):
        pass

    class Client(InProcessClient):
        def step_heartbeat(self, *_args):
            return ApiResult(503)

        def release_step(self, *args):
            assert super().release_step(*args).ok
            raise CrashAfterRelease

    client = Client(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.config.tasks.execute.recovery_attempts = 1
    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    with pytest.raises(CrashAfterRelease):
        args[0](*args[1:], **kwargs)

    restarted = StepRecoveryStore(loop.step_recovery.root)
    saved = restarted.load(project_id, step_id)
    assert saved["status"] == "runtime_event_pending"
    assert saved["post_event_status"] == "needs_attention"
    assert saved["runtime_event"] == {
        "runtime_seq": 1, "type": "runtime_terminal",
        "payload": {"outcome": "failed", "exit_code": None, "reason": "submit_admission_attempts_exhausted"},
    }
    assert saved.get("cleanup_observation") is None
    assert run_runtime_event_task(client, project_id, step_id, restarted) == "delivered"
    assert restarted.load(project_id, step_id)["runtime_terminal_recorded"] is True


def test_execute_submit_pending_cannot_launch_if_running_checkpoint_save_fails(
    http_client: TestClient, tmp_path, monkeypatch,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    assert loop._try_dispatch_project(client.list_projects()[0]) is True
    [(args, kwargs)] = loop.executor.calls
    pending = loop.step_recovery.load(project_id, step_id)
    assert pending["status"] == "submit_pending"
    save = loop.step_recovery.save

    def fail_running_save(record):
        if record["status"] == "running":
            raise OSError("running checkpoint not committed")
        save(record)

    def forbid_setup(*_args):
        pytest.fail("uncommitted running checkpoint must not start backend or heartbeat")

    with monkeypatch.context() as patch:
        patch.setattr(loop.step_recovery, "save", fail_running_save)
        patch.setattr(loop.container_manager, "ensure_running", forbid_setup)
        patch.setattr(HeartbeatLease, "for_step", forbid_setup)
        assert args[0](*args[1:], **kwargs) == "needs_attention"

    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    assert restarted.step_recovery.load(project_id, step_id) == pending
    assert restarted._try_dispatch_project(client.list_projects()[0]) is True
    [(recovered_args, _kwargs)] = restarted.executor.calls
    assert recovered_args[8] == args[8]


@pytest.mark.parametrize("lease_loss", ["before-cas", "before-launch", "none"])
def test_execute_submit_pending_rechecks_claim_after_cas_and_at_process_admission(
    http_client: TestClient, tmp_path, monkeypatch, lease_loss: str,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    first = _prepare_execute_loop(client, tmp_path / "steps")
    assert first._try_dispatch_project(client.list_projects()[0]) is True
    pending = first.step_recovery.load(project_id, step_id)
    assert pending["status"] == "submit_pending"

    restarted = _prepare_execute_loop(client, first.step_recovery.root)
    restarted.config.runtime.interval = 60
    assert restarted._try_dispatch_project(client.list_projects()[0]) is True
    [(args, kwargs)] = restarted.executor.calls
    identity = args[8]
    assert identity.execution_id == pending["execution_id"]

    heartbeat_codes, release_codes, launches = [], [], []
    heartbeat = client.step_heartbeat
    release = client.release_step
    save_if_digest = restarted.step_recovery.save_if_digest
    ensure_running = restarted.container_manager.ensure_running
    start = LocalProcess.start

    def save_running(record, digest):
        assert record["status"] == "running"
        if lease_loss == "before-cas":
            _set_clock_past_lease(monkeypatch, identity.lease_expires_at)
        return save_if_digest(record, digest)

    def check_claim(pid, sid, worker, admitted_identity):
        assert (pid, sid, worker, admitted_identity) == (project_id, step_id, pending["worker"], identity)
        assert restarted.step_recovery.load(project_id, step_id)["status"] == "running"
        response = heartbeat(pid, sid, worker, admitted_identity)
        heartbeat_codes.append(response.status_code)
        return response

    def observe_release(*release_args):
        result = release(*release_args)
        release_codes.append(result.status_code)
        return result

    def ensure_admitted_backend(pid):
        assert heartbeat_codes == [200], "backend setup must follow the post-CAS heartbeat"
        return ensure_running(pid)

    def start_worker(process, admission=None):
        if lease_loss == "before-launch":
            with db.get_conn() as conn:
                lease_expires_at = conn.execute(
                    "SELECT lease_expires_at FROM executions WHERE execution_id = ?",
                    (identity.execution_id,),
                ).fetchone()["lease_expires_at"]
            _set_clock_past_lease(monkeypatch, lease_expires_at)
        start(process, admission)
        launches.append(process)

    monkeypatch.setattr(restarted.step_recovery, "save_if_digest", save_running)
    monkeypatch.setattr(restarted.container_manager, "ensure_running", ensure_admitted_backend)
    monkeypatch.setattr(client, "step_heartbeat", check_claim)
    monkeypatch.setattr(client, "release_step", observe_release)
    monkeypatch.setattr(LocalProcess, "start", start_worker)

    outcome = args[0](*args[1:], **kwargs)

    if lease_loss == "none":
        assert outcome == "success"
        assert heartbeat_codes == [200, 200]
        assert len(launches) == 1 and release_codes == []
    else:
        assert outcome == "failed"
        assert heartbeat_codes == ([409] if lease_loss == "before-cas" else [200, 409])
        assert launches == [] and release_codes == [409]
        assert restarted.step_recovery.load(project_id, step_id) is None
        [archive] = restarted.step_recovery.root.glob("archived-*.json")
        archived = json.loads(archive.read_text())
        assert archived["status"] == "running"
        assert archived["runtime_terminal_recorded"] is False

    client.list_projects()  # Materialize lease expiry through the normal poll.
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason FROM executions WHERE execution_id = ?", (identity.execution_id,),
        ).fetchone()
    assert tuple(execution) == (("succeeded", None) if lease_loss == "none" else ("expired", "lease_expired"))


@pytest.mark.parametrize("damage", [
    "missing-fence", "wrong-fence", "expired", "step", "worker", "html", "missing-field", "extra-field", "heartbeat-time", None,
])
def test_execute_final_heartbeat_requires_current_bound_response(http_client, tmp_path, monkeypatch, damage):
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.config.runtime.interval = 60
    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    heartbeat = client.step_heartbeat
    start = LocalProcess.start
    launches = []
    responses = []

    def final_heartbeat(*authority):
        result = heartbeat(*authority)
        assert result.status_code == 200
        responses.append(result)
        if len(responses) == 2:
            if damage == "missing-fence":
                del result.headers["X-Rabbit-Execution-Id"]
            elif damage == "wrong-fence":
                result.headers["X-Rabbit-Generation"] = str(args[8].generation + 1)
            elif damage == "expired":
                # A well-formed renewal that was current when written, not when delivered.
                result.data.update(created_at="1999-01-01T00:00:00Z", last_heartbeat_at="2000-01-01T00:00:00Z")
                result.headers["X-Rabbit-Lease-Expires-At"] = "2000-01-01T00:01:00Z"
            elif damage in {"step", "worker"}:
                result.data["id" if damage == "step" else "worker"] = "not-the-claim"
            elif damage == "html":
                return ApiResult(200, text="<html>OK</html>", headers={"Content-Type": "text/html"})
            elif damage == "missing-field":
                del result.data["abandoned"]
            elif damage == "extra-field":
                result.data["project_id"] = "another-project"
            elif damage == "heartbeat-time":
                result.data["last_heartbeat_at"] = "not-a-timestamp"
        return result

    def observe_launch(process, admission):
        start(process, admission)
        launches.append(process)

    monkeypatch.setattr(client, "step_heartbeat", final_heartbeat)
    monkeypatch.setattr(LocalProcess, "start", observe_launch)
    outcome = args[0](*args[1:], **kwargs)
    assert len(responses) == 2
    assert len(launches) == (1 if damage is None else 0)
    assert outcome == ("success" if damage is None else "failed")


@pytest.mark.parametrize("command", ["fenced-receipt", "headerless-receipt", "heartbeat"])
def test_redirected_authority_post_never_reaches_fresh_claim(http_client, command):
    project_id, step_id = _seed_open_execute_step(InProcessClient(http_client), http_client)
    path = f"/projects/{project_id}/steps/{step_id}/claim"
    calls = []

    class Adapter(requests.adapters.BaseAdapter):
        def send(self, request, **_kwargs):
            calls.append(request.path_url)
            response = requests.Response()
            response.url = request.url
            response.request = request
            if request.path_url == path:
                created = http_client.post(path, json=json.loads(request.body), headers=dict(request.headers))
                response.status_code = created.status_code
                response._content = created.content
                response.headers.update(created.headers)
            else:
                response.status_code = 307
                response._content = b""
                response.headers["Location"] = path
            response._content_consumed = True
            return response

        def close(self):
            pass

    protocol = CairnClient("http://testserver")
    protocol._session().mount("http://", Adapter())
    try:
        if command == "heartbeat":
            identity = ExecuteIdentity(str(uuid.uuid4()), 0, 1, "2099-01-01T00:00:00Z")
            result = protocol.step_heartbeat(project_id, step_id, "worker", identity)
        else:
            result = protocol.replay_step_claim_receipt(
                project_id, step_id, "worker", "same-key",
                expected_project_epoch=0 if command == "fenced-receipt" else None,
            )
    finally:
        protocol.close()
    assert not result.ok and result.status_code == 307
    assert calls == [path.removesuffix("claim") + "heartbeat" if command == "heartbeat" else path + "/receipt"]
    with db.get_conn() as conn:
        assert conn.execute("SELECT COUNT(*) FROM executions WHERE project_id=?", (project_id,)).fetchone()[0] == 0


@pytest.mark.parametrize(("late_status", "legacy"), [(503, False), (403, True)])
def test_delayed_claim_receipt_failure_preserves_running_launch_fence(
    http_client, tmp_path, monkeypatch, late_status, legacy,
):
    client = InProcessClient(http_client)
    pid, sid = _seed_open_execute_step(client, http_client)
    first = _prepare_execute_loop(client, tmp_path / "steps")
    assert first._try_dispatch_project(client.list_projects()[0])
    pending = first.step_recovery.load(pid, sid)
    replacement = {**pending, "status": "running"}
    calls = []

    def replay(*args, expected_project_epoch=None):
        calls.append(expected_project_epoch)
        assert args == (pid, sid, pending["worker"], pending["submission_key"])
        if legacy and expected_project_epoch is not None:
            return ApiResult(409, {"detail": {"code": "IDEMPOTENCY_CONFLICT"}})
        StepRecoveryStore(first.step_recovery.root).save(replacement)
        return ApiResult(late_status)

    monkeypatch.setattr(client, "replay_step_claim_receipt", replay)
    monkeypatch.setattr(client, "claim_step", lambda *a, **k: pytest.fail("recovery must not claim"))
    restarted = _prepare_execute_loop(client, first.step_recovery.root)
    assert not restarted._try_dispatch_project(client.list_projects()[0])
    assert calls == ([0, None] if legacy else [0])
    assert restarted.step_recovery.load(pid, sid) == replacement
    assert restarted.executor.calls == []


@pytest.mark.parametrize("receipt_format", ["legacy", "fenced"])
@pytest.mark.parametrize("receipt_damage", [None, "epoch", "identity", "step", "worker", "unreadable", "503", "transport", "uncertain", "429", "forbidden", "redirect"])
def test_execute_submit_pending_validates_claim_only_through_receipt_endpoint(
    http_client: TestClient, tmp_path, receipt_format: str, receipt_damage: str | None,
) -> None:
    class UnfencedServer(InProcessClient):
        def claim_step(self, project_id, step_id, worker, key, *, expected_project_epoch):
            assert expected_project_epoch == 0
            # Before the upgrade the request hash did not include the epoch.
            return super().claim_step(project_id, step_id, worker, key)

    original = (UnfencedServer if receipt_format == "legacy" else InProcessClient)(http_client)
    project_id, step_id = _seed_open_execute_step(original, http_client)
    first = _prepare_execute_loop(original, tmp_path / "steps")
    assert first._try_dispatch_project(original.list_projects()[0]) is True
    pending = first.step_recovery.load(project_id, step_id)
    assert pending["status"] == "submit_pending"

    claim_requests = []
    claim_path = f"/projects/{project_id}/steps/{step_id}/claim"

    class Client(InProcessClient):
        def _post(self, path, payload, method="POST", headers=None):
            if not path.startswith(claim_path):
                return super()._post(path, payload, method, headers)
            assert path == f"{claim_path}/receipt", "replay must never make a fresh claim"
            assert headers["Idempotency-Key"] == pending["submission_key"]
            result = super()._post(path, payload, method, headers)
            epoch = headers.get("X-Rabbit-Expected-Project-Epoch")
            claim_requests.append((epoch, result.status_code))
            if receipt_format == "legacy" and epoch is not None:
                assert result.data["detail"]["code"] == "IDEMPOTENCY_CONFLICT"
            elif receipt_damage == "epoch":
                result.headers["X-Rabbit-Project-Epoch"] = "1"
            elif receipt_damage == "identity":
                result.headers["X-Rabbit-Execution-Id"] = str(uuid.uuid4())
            elif receipt_damage in {"step", "worker"}:
                result.data["id" if receipt_damage == "step" else "worker"] = "not-the-claim"
            elif receipt_damage == "unreadable":
                del result.headers["X-Rabbit-Generation"]
            elif receipt_damage in {"503", "429", "forbidden", "redirect"}:
                return ApiResult({"503": 503, "429": 429, "forbidden": 403, "redirect": 307}[receipt_damage])
            elif receipt_damage == "transport":
                raise requests.ConnectionError("receipt unavailable")
            elif receipt_damage == "uncertain":
                result.uncertain = True
            return result

    client = Client(http_client)
    restarted = _prepare_execute_loop(client, first.step_recovery.root)
    admitted = restarted._try_dispatch_project(client.list_projects()[0])

    receipt_requests = [("0", 409), (None, 200)] if receipt_format == "legacy" else [("0", 200)]
    assert claim_requests == receipt_requests
    if receipt_damage in {"503", "transport", "uncertain", "unreadable", "429", "redirect"}:
        assert admitted is False and restarted.executor.calls == []
        saved = restarted.step_recovery.load(project_id, step_id)
        assert saved["retry_after"] > time.time()
        assert saved == {**pending, "retry_after": saved["retry_after"]}
        assert not restarted._try_dispatch_project(client.list_projects()[0])
        assert claim_requests == receipt_requests
        restarted.step_recovery.save({**saved, "retry_after": 0})
        receipt_damage = None
        admitted = restarted._try_dispatch_project(client.list_projects()[0])
        assert claim_requests == receipt_requests * 2
    if receipt_damage is None:
        assert admitted is True
        [(args, kwargs)] = restarted.executor.calls
        assert args[8] == first.executor.calls[0][0][8]
        assert args[0](*args[1:], **kwargs) == "success"
    else:
        assert admitted is False and restarted.executor.calls == []
        saved = restarted.step_recovery.load(project_id, step_id)
        reason = "legacy_claim_receipt_mismatch" if receipt_format == "legacy" else "claim_receipt_mismatch"
        assert saved == {**pending, "status": "needs_attention", "reason": reason}
    with db.get_conn() as conn:
        executions_for_project = conn.execute(
            "SELECT execution_id FROM executions WHERE project_id = ?", (project_id,),
        ).fetchall()
    assert [row["execution_id"] for row in executions_for_project] == [pending["execution_id"]]


def test_fresh_execute_claim_rechecks_project_epoch_after_stop_resume(
    http_client: TestClient, tmp_path,
) -> None:
    claim_results = []
    projected_epochs = []

    class Client(InProcessClient):
        def get_project_for_scheduling(self, project_id):
            view = super().get_project_for_scheduling(project_id)
            projected_epochs.append(view.project.project.project_epoch)
            return view

        def claim_step(self, project_id, step_id, worker, key, *, expected_project_epoch):
            if not claim_results:
                for epoch, status in enumerate(("stopped", "active")):
                    transition = self.http.put(f"/projects/{project_id}/status", headers={
                        "Idempotency-Key": f"epoch-fence-{status}",
                        "X-Rabbit-Expected-Project-Epoch": str(epoch),
                    }, json={"status": status})
                    assert transition.status_code == 200, transition.text
            claim = super().claim_step(
                project_id, step_id, worker, key, expected_project_epoch=expected_project_epoch,
            )
            claim_results.append((expected_project_epoch, key, claim))
            return claim

    client = Client(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")

    assert loop._try_dispatch_project(client.list_projects()[0]) is False
    assert loop.executor.calls == []
    [(requested_epoch, rejected_key, rejected)] = claim_results
    assert projected_epochs == [requested_epoch] == [0]
    assert rejected.status_code == 409 and rejected.data["detail"]["code"] == "PROJECT_EPOCH_CONFLICT"
    pending = loop.step_recovery.load(project_id, step_id)
    assert pending["status"] == "claim_pending" and pending["reason"] == "stale_project_epoch"
    assert pending["claim_project_epoch"] == 0 and pending["submission_key"] == rejected_key
    assert not {"execution_id", "project_epoch", "generation", "lease_expires_at"} & pending.keys()
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ?", (project_id,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM receipts WHERE submission_key = ?", (rejected_key,),
        ).fetchone()[0] == 0

    assert loop._try_dispatch_project(client.list_projects()[0]) is True
    assert projected_epochs == [0, 2]
    epoch, new_key, accepted = claim_results[1]
    assert epoch == 2 and new_key != rejected_key and accepted.ok
    saved = loop.step_recovery.load(project_id, step_id)
    assert saved["status"] == "submit_pending"
    assert saved["claim_project_epoch"] == saved["project_epoch"] == 2
    [(args, _kwargs)] = loop.executor.calls
    assert args[8] == ExecuteIdentity.from_headers(accepted.headers)


def test_decision_admission_backs_off_heartbeat_receipt_storage_conflict(http_client, tmp_path, monkeypatch) -> None:
    client = InProcessClient(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    worker = loop.config.workers[0]
    pid = _create_project(http_client)
    claim = client.claim_decision(pid, worker.name, "initial", "claim")
    assert claim.ok
    project, identity = claim.data.project, claim.data.identity
    store = loop.decision_recovery
    store.save(_pinned_decision_record(client, store, project, worker, identity))
    record_receipt = automation.record_receipt

    def fail_heartbeat_receipt(*args, **kwargs):
        if kwargs["path"].endswith("/heartbeat"):
            raise sqlite3.OperationalError("injected heartbeat receipt I/O failure")
        return record_receipt(*args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(automation, "record_receipt", fail_heartbeat_receipt)
        response = client.heartbeat_decision(pid, worker.name, identity)
        assert response.status_code == 409 and response.data == {"detail": "Decision heartbeat receipt is invalid"}
        assert not loop._try_dispatch_project(client.list_projects()[0])

    saved = store.load(pid)
    assert saved["status"] == "running"
    assert saved["authority_attempts"] == 1
    assert saved["reason"] == "authority_heartbeat_unresolved:409"
    assert saved["retry_after"] > time.time()
    assert loop.executor.calls == []
    monkeypatch.setattr(time, "time", lambda: saved["retry_after"])
    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, _)] = loop.executor.calls
    assert args[6].execution_id == identity.execution_id


@pytest.mark.parametrize("change", ["planning", "title", "lease-expiry"])
def test_decision_context_budget_block_outlives_release_until_context_inputs_change(
    http_client, tmp_path, monkeypatch, change,
):
    from cairn.dispatcher import decision_context_selection

    monkeypatch.setattr(decision_context_selection, "MAX_DECISION_CONTEXT_UTF8_BYTES", 3000)
    client = InProcessClient(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    pid = _create_project(http_client)
    steps = []
    for index in range(6 if change == "planning" else 1):
        result = client.create_step(pid, ["origin"], f"Step {index}: " + "x" * 500, "operator")
        assert result.ok, result.text
        steps.append(result.data["id"])
    title_path = f"/projects/{pid}/title"
    execution = None
    if change == "title":
        assert http_client.put(title_path, json={"title": "x" * 3000}).status_code == 200
    elif change == "lease-expiry":
        claimed = client.claim_step(pid, steps[0], "x" * 3000, "execute-claim")
        assert claimed.ok, claimed.text
        execution = ExecuteIdentity.from_headers(claimed.headers)
    with monkeypatch.context() as patch, (
        seed_historical_execute_decision_overlap(execution.execution_id) if execution else nullcontext()
    ):
        if execution:
            # V4 counted the full worker name. Recover that historical refusal on the live default.
            from cairn.dispatcher.scheduler import loop as scheduler_loop

            patch.setattr(scheduler_loop, "SELECTED_DECISION_CONTEXT_POLICY",
                          decision_context_selection.FINDING_SUMMARY_DECISION_CONTEXT_POLICY)
        [before_release] = client.list_projects()
        assert not loop._try_dispatch_project(before_release)
    oversized = loop.decision_recovery.load(pid)
    assert oversized["status"] == "release_pending"
    assert oversized["context_budget_failure"].startswith("required Decide ")
    assert loop.executor.calls == []
    assert loop._try_dispatch_decision_receipt(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    args[0](*args[1:], **kwargs)
    released = loop.decision_recovery.load(pid)
    [after_release] = client.list_projects()
    assert after_release.event_seq > before_release.event_seq
    assert (after_release.knowledge_revision, after_release.planning_revision) == (
        before_release.knowledge_revision, before_release.planning_revision,
    )
    assert after_release.decide is None and released["status"] in {"done", "needs_attention"}

    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    restarted.decision_recovery = DecisionRecoveryStore(loop.decision_recovery.root)
    for _ in range(3):
        assert not restarted._try_dispatch_project(client.list_projects()[0])
        assert restarted.decision_recovery.load(pid) == released
    assert restarted.executor.calls == []

    if change == "planning":
        for sid in steps:
            assert client.update_step(pid, sid, abandoned=True).ok
    elif change == "title":
        assert http_client.put(title_path, json={"title": "short title"}).status_code == 200
    else:
        assert execution is not None
        _set_clock_past_lease(monkeypatch, execution.lease_expires_at)
    [amended] = client.list_projects()
    if change == "planning":
        assert amended.planning_revision > after_release.planning_revision
    else:
        assert (amended.knowledge_revision, amended.planning_revision) == (
            after_release.knowledge_revision, after_release.planning_revision,
        )
    assert restarted._try_dispatch_project(amended)
    [(args, _kwargs)] = restarted.executor.calls
    assert args[0] is run_decide_task and args[6].execution_id != oversized["execution_id"]
    [archive] = restarted.decision_recovery.root.glob("archived-*.json")
    archived = json.loads(archive.read_text())
    assert archived == released
    assert archived["context_budget_failure"] == oversized["context_budget_failure"]
    with db.get_conn() as conn:
        decisions = conn.execute(
            "SELECT status FROM executions WHERE project_id = ? AND kind = 'decide' ORDER BY generation", (pid,),
        ).fetchall()
    assert [row["status"] for row in decisions] == ["cancelled", "running"]


@pytest.mark.parametrize("size", [26_213, 26_214])
def test_dispatcher_logs_selected_context_warning_at_exact_required_prefix_boundary(http_client, tmp_path, caplog, size):
    from cairn.dispatcher import decision_context_selection as selection
    from test_project_review_capacity import _seed_steps

    client = InProcessClient(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    worker = loop.config.workers[0].name
    pid = _create_project(http_client)
    _seed_steps(pid, 1)
    with db.get_conn() as conn:
        conn.execute("INSERT INTO facts (project_id, id, description) VALUES (?, 'optional', 'Extra observation')", (pid,))
    calibration = client.claim_decision(pid, worker, "initial", "warning-calibration")
    assert calibration.ok, calibration.text
    identity = calibration.data.identity
    initial = derive_decision_context_pin(
        client.get_decision_snapshot(pid, identity), identity, project_id=pid,
        project_created_at=calibration.data.project.created_at, policy=selection.SELECTED_DECISION_CONTEXT_POLICY,
    )
    base_size = selection.measure_selected_decision_required_prefix(initial.frozen).utf8_bytes
    assert client.release_decision(pid, worker, identity, "release-calibration").ok
    with db.get_conn() as conn:
        tokens, tail = divmod(size - base_size, 13)  # UTF-8 plus JSON escapes, not character count.
        conn.execute("UPDATE facts SET description = description || ? WHERE project_id = ? AND id = 'origin'",
                     ('한🙂"\\\n' * tokens + 'x' * tail, pid))

    assert loop._try_dispatch_project(client.list_projects()[0])
    [(args, _kwargs)] = loop.executor.calls
    assert args[0] is run_decide_task  # Captured, never called.
    record = loop.decision_recovery.load(pid)
    pin = derive_decision_context_pin(
        record["snapshot_json"].encode("utf-8"), args[6], project_id=pid,
        project_created_at=record["project_instance"][0], policy=record["context_policy"],
    )
    assert pin.sha256 == record["context_sha256"]
    assert selection.measure_selected_decision_required_prefix(pin.frozen).utf8_bytes == size
    assert len(pin.model_package().context) > 26_214  # Optional rows do not trigger the advisory.
    warnings = [entry.message for entry in caplog.records if "Decision context capacity warning" in entry.message]
    if size == 26_214:
        [warning] = warnings
        assert "source=dispatcher" in warning and "required_utf8_bytes=26214 warning_utf8_bytes=26214" in warning
        assert "'origin_and_project_metadata': 1" in warning and "'top_level_goals': 1" in warning
        assert "'open_steps': 1" in warning and "'unresolved_failures': 0" in warning
    else:
        assert warnings == []
    assert "context_budget_failure" not in record and "context_capacity_report" not in record


@pytest.mark.parametrize("pre_p10_digest", [False, True], ids=["material-digest", "historical-digest"])
def test_dispatcher_rechecks_required_goal_changes_without_revision_advance(http_client, tmp_path, pre_p10_digest):
    from cairn.dispatcher import decision_context_selection as selection
    from test_project_review_capacity import _saved_capacity

    reports = []

    class RecordingClient(InProcessClient):
        def report_decision_capacity(self, project_id, identity, report):
            reports.append(identity.execution_id)
            response = super().report_decision_capacity(project_id, identity, report)
            assert response.status_code == 204, response.text  # Ungoverned: no enrollment or hold.
            return response

    client = RecordingClient(http_client)
    pid = _create_project(http_client)

    def new_loop():
        loop = _prepare_execute_loop(client, tmp_path / "steps")
        loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
        return loop

    def edit_goal(description):
        with db.get_conn() as conn:
            # An inert change that keeps the former hash and both revision gates unchanged.
            conn.execute("UPDATE goals SET description = ? WHERE project_id = ?", (description, pid))

    def deliver_receipt(loop):
        assert loop._try_dispatch_decision_receipt(client.list_projects()[0])
        [(args, kwargs)] = loop.executor.calls
        assert args[0] is run_decision_receipt_recovery
        args[0](*args[1:], **kwargs)
        released = loop.decision_recovery.load(pid)
        assert released["status"] == "done" and "context_capacity_report" not in released
        return released

    edit_goal("x" * 32_768)
    first = new_loop()
    [summary] = client.list_projects()
    revisions = (summary.knowledge_revision, summary.planning_revision)
    assert not first._try_dispatch_project(summary)
    refused = first.decision_recovery.load(pid)
    assert refused["context_capacity_report"]["measurement"]["component"] == "top_level_goals"
    assert first.executor.calls == []
    released = deliver_receipt(first)
    assert reports == [refused["execution_id"]]

    if pre_p10_digest:
        detail = client.get_project(pid)
        released["context_budget_inputs_sha256"] = hashlib.sha256(selection._json_bytes([
            detail.project.title, detail.project.status, len(detail.reconciliation_required_step_ids),
            [selection._step_row(step) for step in selection.decision_open_steps(detail)],
        ])).hexdigest()
        first.decision_recovery.save(released)
    fitting = new_loop()
    assert not fitting._try_dispatch_project(client.list_projects()[0])
    assert not fitting._try_dispatch_decision_receipt(client.list_projects()[0])
    assert fitting.executor.calls == [] and reports == [refused["execution_id"]]
    assert fitting.decision_recovery.load(pid) == released

    edit_goal("A fitting fixture Goal")
    [summary] = client.list_projects()
    assert (summary.knowledge_revision, summary.planning_revision) == revisions
    assert fitting._try_dispatch_project(summary)
    [(args, _kwargs)] = fitting.executor.calls
    assert args[0] is run_decide_task  # Capture only; no model invocation.
    fit = fitting.decision_recovery.load(pid)
    assert fit["execution_id"] != refused["execution_id"] and "context_budget_failure" not in fit
    fit.update(status="release_pending", release_outcome="cancelled")
    fitting.decision_recovery.save(fit)
    deliver_receipt(new_loop())

    edit_goal("y" * 32_768)
    overflowing = new_loop()
    [summary] = client.list_projects()
    assert (summary.knowledge_revision, summary.planning_revision) == revisions
    assert not overflowing._try_dispatch_project(summary)
    second_refusal = overflowing.decision_recovery.load(pid)
    assert second_refusal["context_capacity_report"]["measurement"]["component"] == "top_level_goals"
    assert overflowing.executor.calls == [] and second_refusal["execution_id"] != fit["execution_id"]
    deliver_receipt(overflowing)
    assert reports == [refused["execution_id"], second_refusal["execution_id"]]
    assert _saved_capacity(pid) is None


@pytest.mark.parametrize("delivery", ["confirmed", "response_lost", "stale"])
def test_dispatcher_delivers_selected_context_capacity_report_before_release_without_model_dispatch(
    http_client, tmp_path, monkeypatch, caplog, delivery,
):
    from cairn.server import project_review_admission
    from test_project_review_admission import _BEFORE, _enroll, _ledger
    from test_project_review_capacity import _seed_steps

    monkeypatch.setattr(project_review_admission, "utcnow", lambda: _BEFORE)
    pid = _create_project(http_client)
    with db.get_conn() as conn:
        conn.execute("BEGIN IMMEDIATE")
        _enroll(conn, pid)
    _seed_steps(pid, 65)
    calls = []

    class CapacityClient(InProcessClient):
        def report_decision_capacity(self, project_id, identity, report):
            calls.append("report")
            response = super().report_decision_capacity(project_id, identity, report)
            assert response.status_code == 409 and response.data["detail"]["retryable"] is False
            assert response.data["detail"]["hold_persisted"] is (delivery != "stale")
            if delivery == "response_lost" and calls == ["report"]:
                return ApiResult(status_code=0)
            return response

        def release_decision(self, *args):
            assert "context_capacity_exhausted" in _ledger(pid).hold_reasons
            calls.append("release")
            return super().release_decision(*args)

    client = CapacityClient(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    assert not loop._try_dispatch_project(client.list_projects()[0])
    record = loop.decision_recovery.load(pid)
    assert record["status"] == "release_pending" and record["context_budget_failure"]
    assert record["context_capacity_report"]["snapshot_sha256"] == record["snapshot_sha256"]
    assert record["context_capacity_report"]["measurement"]["policy"] == "rabbit:decision-context:selected-v8"
    assert any(
        "Decision context capacity refusal" in entry.message and "component=open_steps" in entry.message
        and "unit=utf8_bytes limit=32768 is_lower_bound=False item_count=65" in entry.message
        for entry in caplog.records
    )
    assert not loop.executor.calls and not calls
    if delivery == "stale":
        assert http_client.put(f"/projects/{pid}/title", json={"title": "Changed fixture"}).status_code == 200
    assert loop._try_dispatch_decision_receipt(client.list_projects()[0])
    [(args, kwargs)] = loop.executor.calls
    assert args[0] is run_decision_receipt_recovery
    args[0](*args[1:], **kwargs)
    after = loop.decision_recovery.load(pid)
    if delivery == "stale":
        assert calls == ["report"] and after["status"] == "needs_attention"
        assert after["context_capacity_report"] == record["context_capacity_report"]
        assert _ledger(pid).hold_reasons == frozenset()
        assert "status=409; release withheld" in caplog.text
    elif delivery == "response_lost":
        assert calls == ["report"] and after["status"] == "release_pending"
        restarted = _prepare_execute_loop(client, loop.step_recovery.root)
        restarted.decision_recovery = DecisionRecoveryStore(loop.decision_recovery.root)
        monkeypatch.setattr(time, "time", lambda: after["retry_after"] + 1)
        assert restarted._try_dispatch_decision_receipt(client.list_projects()[0])
        [(args, kwargs)] = restarted.executor.calls
        args[0](*args[1:], **kwargs)
        assert calls == ["report", "report", "release"]
    else:
        assert calls == ["report", "release"] and "context_capacity_report" not in after
    restarted = _prepare_execute_loop(client, loop.step_recovery.root)
    restarted.decision_recovery = DecisionRecoveryStore(loop.decision_recovery.root)
    assert not restarted._try_dispatch_project(client.list_projects()[0])
    assert not restarted.executor.calls


@pytest.mark.parametrize(("status", "container_state", "terminal_pending"), [
    ("stopped", "running", False), ("completed", "running", False), ("stopped", "exited", False),
    ("stopped", "paused", False), ("stopped", "running", True),
])
def test_docker_teardown_confirms_only_executions_in_verified_project(
    http_client, tmp_path, status, container_state, terminal_pending,
) -> None:
    class Client(InProcessClient):
        def list_cleanup_candidates(self):
            response = self.http.get("/dispatcher/local-reap-candidates")
            response.raise_for_status()
            return TypeAdapter(list[DispatcherLocalReapCandidate]).validate_python(response.json())

        def record_runtime_event(self, *args, single_attempt=False):
            assert single_attempt is (args[3] == "cleanup_confirmed")
            return super().record_runtime_event(*args)

    client = Client(http_client)
    target = _create_project(http_client)
    other = http_client.post(
        "/projects", headers={"Idempotency-Key": "other-project"},
        json={"title": "other", "origin": "start", "goal": "finish"},
    ).json()["project"]["id"]
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    worker = loop.config.workers[0].name
    for pid in (target, other):
        step = client.create_step(pid, ["origin"], "work", "operator")
        assert step.ok, step.text
        sid = step.data["id"]
        claim = client.claim_step(pid, sid, worker, "claim-step")
        assert claim.ok, claim.text
        identity = ExecuteIdentity.from_headers(claim.headers)
        assert client.conclude_step(pid, sid, worker, "done", identity, "conclude").ok
        if terminal_pending and pid == target:
            target_step_id = sid
            project = client.get_project(target)
            [target_step] = project.steps
            loop.step_recovery.save({
                "project_id": target, "step_id": sid, "worker": worker,
                "instance": [project.project.created_at, target_step.created_at],
                "execution_id": identity.execution_id, "project_epoch": identity.project_epoch,
                "generation": identity.generation, "lease_expires_at": identity.lease_expires_at,
                "commit_key": "conclude", "runtime_seq": 0, "runtime_terminal_recorded": False,
                "runtime_terminal_key": "execute-terminal",
                **runtime_terminal_checkpoint(0, terminal_payload("success"), "done", "success"),
            })
    claim = client.claim_decision(target, worker, "initial", "claim-decision")
    assert claim.ok, claim.text
    assert client.heartbeat_decision(target, worker, claim.data.identity).ok
    assert client.release_decision(target, worker, claim.data.identity, "release-decision").ok
    with db.get_conn() as conn:
        conn.execute("UPDATE projects SET status = ? WHERE id = ?", (status, target))

    assert http_client.delete(f"/projects/{target}").status_code == 409
    assert http_client.delete(f"/projects/{other}").status_code == 409
    manager = ContainerManager.__new__(ContainerManager)
    manager._config = loop.config.container
    target_container = manager.container_name(target)
    other_container = manager.container_name(other)
    states = {target_container: container_state, other_container: "running"}
    manager.inspect_state = states.get
    manager._require_container = lambda name: type("Container", (), {
        "stop": staticmethod(lambda timeout: states.__setitem__(name, "exited")),
    })()
    loop.container_manager = manager
    def cleanup_tick():
        loop._queue_container_cleanups(client.list_projects())
        _wait_for_futures(list(loop.cleanup_futures))
        loop._reap_cleanup_futures()

    try:
        cleanup_tick()
        if terminal_pending:
            assert http_client.delete(f"/projects/{target}").status_code == 409
            assert run_runtime_event_task(client, target, target_step_id, loop.step_recovery) == "delivered"
            cleanup_tick()
    finally:
        loop.cleanup_executor.shutdown(wait=True)

    if container_state == "paused":
        assert states[target_container] == "paused"
        assert http_client.delete(f"/projects/{target}").status_code == 409
        assert target not in loop._inactive_cleanup_done
        return
    assert states == {target_container: "exited", other_container: "running"}
    with db.get_conn() as conn:
        rows = conn.execute(
            "SELECT project_id, kind, cleanup_confirmed FROM executions ORDER BY project_id, kind",
        ).fetchall()
        events = conn.execute(
            "SELECT project_id, payload_json FROM events WHERE type = 'cleanup_confirmed'",
        ).fetchall()
    assert {tuple(row) for row in rows} == {
        (target, "execute", 1), (target, "decide", 1), (other, "execute", 0),
    }
    assert len(events) == 2
    for pid, payload_json in events:
        assert pid == target
        payload = json.loads(payload_json)["payload"]
        assert payload["supervisor_id"] == "docker-container-teardown-v1"
        assert payload["pipes_drained"] is False
        assert "container" in payload["note"].lower()
    assert http_client.delete(f"/projects/{target}").status_code == 204
    assert http_client.delete(f"/projects/{other}").status_code == 409


@pytest.mark.parametrize("variant", ["exact", "other-quarantine", "missing-local-proof", "delivery-unconfirmed", "wrong-state"])
def test_late_supervisor_cleanup_only_unblocks_exact_prior_decision_quarantine(
    http_client, tmp_path, monkeypatch, variant,
):
    class Client(InProcessClient):
        def record_runtime_event(self, *args, single_attempt=False):
            assert single_attempt
            return super().record_runtime_event(*args)

    client = Client(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.config.runtime.execution = "local"
    linux = loop.container_manager.linux_supervisor_store = LinuxSupervisorStore(tmp_path / "linux")
    store = loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    loop.cleanup_delivery = CleanupDeliveryStore(tmp_path / "delivery")
    pid = _create_project(http_client)
    worker = loop.config.workers[0]
    claim = client.claim_decision(pid, worker.name, "initial", "test-decision")
    assert claim.ok, claim.text
    identity = claim.data.identity
    record = _pinned_decision_record(client, store, claim.data.project, worker, identity)
    _begin_prior_decision_attempt(record)
    store.save(record)

    assert run_decide_task(
        loop.config, client, loop.container_manager, pid, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "needs_attention"
    parked = store.load(pid)
    assert parked["reason"] == "prior_decision_cleanup_unconfirmed"
    assert parked["cleanup_confirmed"] is False
    release = client.release_decision(pid, worker.name, identity, record["release_key"])
    assert release.ok, release.text
    if variant == "other-quarantine":
        store.save({**parked, "reason": "worker_identity_changed"})

    attempt = parked["cleanup_observation"]["attempts"][0]
    spec = linux.spec(attempt["attempt_id"], attempt["owner_digest"], 1)
    complete = {
        "version": 1, "attempt_id": attempt["attempt_id"], "owner_digest": attempt["owner_digest"],
        "supervisor_id": "linux-subreaper-v1", "state": "complete",
        "boot_id": "11111111-1111-4111-8111-111111111111", "helper_pid": 10, "helper_start_ticks": 20,
        "target_started": True, "target_pid": 11, "target_start_ticks": 21, "target_returncode": 0,
        "shutdown_reason": "normal_exit", "root_reaped": True, "adopted_reaped": 0,
        "processes_remaining": 0, "completed_at_unix_ns": 1, "failure": None,
    }
    encoded = json.dumps(complete, sort_keys=True, separators=(",", ":")).encode()
    spec.record_path.write_bytes(encoded)
    durable = Path(str(spec.record_path) + ".durable")
    durable.write_text(hashlib.sha256(encoded).hexdigest(), encoding="ascii")
    assert loop._reconcile_linux_cleanup()  # Import the helper's durable evidence.
    assert loop._reconcile_linux_cleanup()  # Freeze the cleanup event.
    assert loop._reconcile_linux_cleanup()  # Deliver with an exact scan grant.
    delivered = store.load(pid)
    assert delivered["cleanup_confirmed"] is True
    assert delivered["status"] == "needs_attention"
    state = client.get_decision_state(pid, identity)
    assert state.ok and state.data.cleanup_resolution == "trusted_supervisor"

    if variant == "missing-local-proof":
        durable.unlink()
    elif variant == "delivery-unconfirmed":
        store.save({**delivered, "cleanup_confirmed": False})
    elif variant == "wrong-state":
        monkeypatch.setattr(client, "get_decision_state", lambda *_args: ApiResult(
            200, state.data.model_copy(update={"generation": identity.generation + 1}),
        ))
    canonical = store.load_with_digest(pid)
    assert loop._try_dispatch_project(client.list_projects()[0]) is (variant == "exact")
    if variant == "exact":
        [(args, _kwargs)] = loop.executor.calls
        assert args[0] is run_decide_task and args[6].execution_id != identity.execution_id
        [archive] = store.root.glob("archived-*.json")
        assert json.loads(archive.read_text()) == delivered
    else:
        assert loop.executor.calls == []
        assert store.load_with_digest(pid) == canonical


@pytest.mark.parametrize("cleanup_state", ["attested", "tampered", "unresolved", "unavailable"])
@pytest.mark.parametrize("checkpoint", ["done", "prior-attempt", "unrelated"])
def test_decision_quarantine_and_done_require_exact_host_reboot_attestation(
    http_client: TestClient, tmp_path, monkeypatch, cleanup_state: str, checkpoint: str,
) -> None:
    client = InProcessClient(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    loop.config.runtime.execution = "local"
    loop.container_manager.linux_supervisor_store = LinuxSupervisorStore(tmp_path / "linux")
    loop.decision_recovery = DecisionRecoveryStore(tmp_path / "decisions")
    loop.cleanup_delivery = CleanupDeliveryStore(tmp_path / "delivery")
    project_id = _create_project(http_client)
    worker = loop.config.workers[0]
    claimed = client.claim_decision(project_id, worker.name, "initial", "previous-decision")
    assert claimed.ok, claimed.text
    identity = claimed.data.identity
    record = _pinned_decision_record(client, loop.decision_recovery, claimed.data.project, worker, identity)
    released = client.release_decision(project_id, worker.name, identity, record["release_key"])
    assert released.ok, released.text
    record.update(
        status="done", release_outcome="cancelled", reason="release_confirmed",
        cleanup_observation={
            "process_count": 1, "confirmed_count": 1, "confirmed_empty": False,
            "pipes_drained": True, "supervisor_id": None,
        },
    )
    if checkpoint != "done":
        record.pop("release_outcome")
        record.pop("cleanup_observation")
        _begin_prior_decision_attempt(record)
        record.update(status="running", reason="")
        loop.decision_recovery.save(record)
        # Task entry is what parks a restarted exact record, before any new launch.
        assert run_decide_task(
            loop.config, client, loop.container_manager, project_id, worker, identity,
            record["release_key"], record["commit_key"], TaskCancellation(), loop.decision_recovery,
        ) == "needs_attention"
        record = loop.decision_recovery.load(project_id)
        assert record["reason"] == "prior_decision_cleanup_unconfirmed"
        if checkpoint == "unrelated":
            record["reason"] = "worker_identity_changed"
    loop.decision_recovery.save(record)

    if cleanup_state in {"attested", "tampered"}:
        status_path = f"/projects/{project_id}/status"
        stopped = http_client.put(status_path, headers={
            "Idempotency-Key": "attestation-stop", "X-Rabbit-Expected-Project-Epoch": "0",
        }, json={"status": "stopped"})
        assert stopped.status_code == 200, stopped.text
        with db.get_conn() as conn:
            finished_at = conn.execute(
                "SELECT finished_at FROM executions WHERE execution_id = ?", (identity.execution_id,),
            ).fetchone()["finished_at"]
        booted_at = datetime.fromisoformat(finished_at) + timedelta(seconds=1)
        boot = cleanup_recovery.HostBoot(str(uuid.uuid4()), booted_at)
        monkeypatch.setattr(cleanup_recovery, "current_linux_boot", lambda: boot)
        monkeypatch.setattr(cleanup_recovery, "utcnow", lambda: booted_at.strftime("%Y-%m-%dT%H:%M:%SZ"))
        attested = cleanup_recovery.attest_host_reboot(
            execution_id=identity.execution_id, expected_project_id=project_id,
            expected_boot_id=boot.boot_id, operator_id="operator:test", idempotency_key="test-reboot",
            note="Test host boundary", confirm_host_boundary=True,
        )
        assert attested["cleanup_resolution"] == "host_reboot_attestation"
        resumed = http_client.put(status_path, headers={
            "Idempotency-Key": "attestation-resume", "X-Rabbit-Expected-Project-Epoch": "1",
        }, json={"status": "active"})
        assert resumed.status_code == 200, resumed.text
        if cleanup_state == "tampered":
            with db.get_conn() as conn:
                conn.execute(
                    "UPDATE events SET payload_json = '{}' WHERE execution_id = ? "
                    "AND type = 'cleanup.recovery_attested'",
                    (identity.execution_id,),
                )
    elif cleanup_state == "unavailable":
        monkeypatch.setattr(client, "get_decision_state", lambda *_args: ApiResult(503))

    assert loop._reconcile_linux_cleanup()
    admitted = loop._try_dispatch_project(client.list_projects()[0])

    if cleanup_state == "attested" and checkpoint != "unrelated":
        assert admitted is True
        [(args, _kwargs)] = loop.executor.calls
        assert args[0] is run_decide_task and args[6].execution_id != identity.execution_id
        archive, = loop.decision_recovery.root.glob("archived-*.json")
        archived = json.loads(archive.read_text())
        assert archived["execution_id"] == identity.execution_id
        assert archived["cleanup_confirmed"] is False
        assert archived.get("cleanup_payload") is None
    else:
        assert admitted is False
        assert loop.executor.calls == []
        assert loop.decision_recovery.load(project_id) == record
    with db.get_conn() as conn:
        prior = conn.execute(
            "SELECT cleanup_confirmed FROM executions WHERE execution_id = ?", (identity.execution_id,),
        ).fetchone()
    assert prior["cleanup_confirmed"] == 0


@pytest.mark.parametrize("task_kind", ["decide", "decide-prior-attempt", "decide-prior-legacy", "decide-prior-cached", "execute"])
@pytest.mark.parametrize("expired", [False, True], ids=["unrenewed", "expired"])
def test_cancelled_task_releases_before_heartbeat_and_backend_setup(
    http_client: TestClient, tmp_path, monkeypatch, task_kind: str, expired: bool,
) -> None:
    release_codes = []
    durable_release_blocks = []
    heartbeat_calls = []
    backend_calls = []

    class Client(InProcessClient):
        def heartbeat_decision(self, *_args, **_kwargs):
            heartbeat_calls.append("decision")
            return ApiResult(503)

        def release_decision(self, *args):
            durable_release_blocks.append(loop.decision_recovery.load(args[0])["cleanup_delivery_blocked"])
            result = super().release_decision(*args)
            release_codes.append(result.status_code)
            return result

        def release_step(self, *args):
            result = super().release_step(*args)
            release_codes.append(result.status_code)
            return result

    client = Client(http_client)
    loop = _prepare_execute_loop(client, tmp_path / "steps")
    worker = loop.config.workers[0]
    if task_kind.startswith("decide"):
        project_id = _create_project(http_client)
        claimed = client.claim_decision(project_id, worker.name, "initial", "cancelled-decision")
        assert claimed.ok, claimed.text
        identity = claimed.data.identity
        record = _pinned_decision_record(client, loop.decision_recovery, claimed.data.project, worker, identity)
        if task_kind.startswith("decide-prior"):
            loop.config.runtime.execution = "local"
            loop.container_manager.linux_supervisor_store = LinuxSupervisorStore(tmp_path / "linux")
            if task_kind == "decide-prior-attempt":
                _begin_prior_decision_attempt(record)
            else:
                cached = task_kind == "decide-prior-cached"
                record["cleanup_observation"] = {
                    "process_count": 1, "confirmed_count": int(cached), "confirmed_empty": cached,
                    "pipes_drained": cached, "supervisor_id": WINDOWS_JOB_CLEANUP_SUPERVISOR if cached else None,
                }
                record["cleanup_payload"] = cleanup_payload(record["cleanup_observation"])
        loop.decision_recovery.save(record)
        cancellation = TaskCancellation()
        args = (
            run_decide_task, loop.config, client, loop.container_manager, project_id, worker,
            identity, record["release_key"], record["commit_key"], cancellation, loop.decision_recovery,
        )
        kwargs = {}
    else:
        project_id, step_id = _seed_open_execute_step(client, http_client)
        assert loop._try_dispatch_project(client.list_projects()[0]) is True
        [(args, kwargs)] = loop.executor.calls
        identity = args[8]
        cancellation = args[11]

    def unavailable_backend(project_id):
        backend_calls.append(project_id)
        raise RuntimeError("backend unavailable")

    for_step = HeartbeatLease.for_step

    def start_execute_lease(*args, **kwargs):
        heartbeat_calls.append("execute")
        return for_step(*args, **kwargs)

    monkeypatch.setattr(loop.container_manager, "ensure_running", unavailable_backend)
    monkeypatch.setattr(HeartbeatLease, "for_step", start_execute_lease)
    if expired:
        _set_clock_past_lease(monkeypatch, identity.lease_expires_at)
    cancellation.cancel("dispatcher_shutdown")

    assert args[0](*args[1:], **kwargs) == "cancelled"
    assert release_codes == [409 if expired else 200]
    assert heartbeat_calls == backend_calls == []
    # The normal authority read/scheduler poll resolves elapsed leases; a
    # release cannot supersede expiry and never renews the original claim.
    client.list_projects()
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, reason, started_at, cleanup_confirmed FROM executions WHERE execution_id = ?",
            (identity.execution_id,),
        ).fetchone()
    assert tuple(execution) == (
        "expired" if expired else "cancelled",
        "lease_expired" if expired else "dispatcher_release", None, 0,
    )
    if task_kind.startswith("decide"):
        saved = loop.decision_recovery.load(project_id)
        assert saved["status"] == "done"
        assert saved["reason"] == ("authority_terminal:expired" if expired else "release_confirmed")
        assert saved["release_outcome"] == "cancelled"
    else:
        saved = loop.step_recovery.load(project_id, step_id)
        assert saved["status"] == "needs_attention"
        assert saved["last_outcome"] == "cancelled" and saved["runtime_terminal_recorded"] is True
    if task_kind.startswith("decide-prior"):
        assert saved["cleanup_observation"] == record["cleanup_observation"]
        assert saved["cleanup_confirmed"] is False
        if task_kind == "decide-prior-cached":
            assert durable_release_blocks == [True]
            assert saved["cleanup_delivery_blocked"] is True
    else:
        assert saved.get("cleanup_observation") is None


@pytest.mark.parametrize("claim_kind", ["decide", "execute"])
def test_headerless_restart_does_not_create_lease_from_preclaim_journal(
    http_client: TestClient, tmp_path, claim_kind: str,
) -> None:
    client = InProcessClient(http_client)
    if claim_kind == "execute":
        project_id, step_id = _seed_open_execute_step(client, http_client)
    else:
        project_id = _create_project(http_client)
        step_id = None
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    project = client.get_project(project_id)
    worker = loop.config.workers[0]

    if claim_kind == "decide":
        record = loop.decision_recovery.new_record(
            project.project, worker, "initial", worker_identity(worker),
        )
        loop.decision_recovery.save(record)
    else:
        assert step_id is not None
        step = next(candidate for candidate in project.steps if candidate.id == step_id)
        record = {
            "project_id": project_id,
            "step_id": step_id,
            "status": "claim_pending",
            "instance": [project.project.created_at, step.created_at],
            "worker": worker.name,
            "worker_identity": worker_identity(worker),
            "submission_key": "crash-before-first-claim",
            "release_key": "crash-before-first-release",
            "commit_key": "crash-before-first-commit",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "crash-before-first-runtime-event",
            "claim_attempts": 0,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "retry_after": 0,
        }
        loop.step_recovery.save(record)

    loop.client = HeaderlessSchedulingClient(client)
    summary = next(item for item in client.list_projects() if item.id == project_id)

    assert loop._try_dispatch_project(summary) is False
    assert loop.executor.calls == []
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND kind = ?",
            (project_id, claim_kind),
        ).fetchone()[0] == 0
    saved = (
        loop.decision_recovery.load(project_id)
        if claim_kind == "decide"
        else loop.step_recovery.load(project_id, step_id)
    )
    assert saved is not None
    assert saved["status"] == "claim_pending"
    assert saved["claim_attempts"] == 0


def test_release_pending_crash_listing_expiry_recovery_allows_new_decision(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    config = _config(
        decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
        execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
    )
    worker = config.workers[0]
    project_id = _create_project(http_client)
    claim = client.claim_decision(project_id, worker.name, "initial", "old-decision")
    assert claim.ok and isinstance(claim.data, DecisionClaim)
    identity = claim.data.identity
    project = client.get_project(project_id)
    store = DecisionRecoveryStore(tmp_path / "decision-recovery")
    record = store.new_record(project.project, worker, "initial", worker_identity(worker))
    record.update(
        status="release_pending",
        release_outcome="runtime_exception",
        reason="crash_before_release",
        execution_id=identity.execution_id,
        project_epoch=identity.project_epoch,
        generation=identity.generation,
        lease_expires_at=identity.lease_expires_at,
        knowledge_revision=identity.knowledge_revision,
        planning_revision=identity.planning_revision,
        event_seq=identity.event_seq,
        snapshot_sha256=identity.snapshot_sha256,
    )
    store.save(record)
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE executions SET lease_expires_at = '2000-01-01T00:00:00Z' "
            "WHERE execution_id = ?",
            (identity.execution_id,),
        )

    summaries = client.list_projects()
    assert summaries[0].decide is None
    outcome = run_decision_receipt_recovery(
        client, store, store.load(project_id),
    )
    successor = client.claim_decision(project_id, worker.name, "event", "new-decision")

    assert outcome == "failed"
    assert store.load(project_id)["status"] == "done"
    assert successor.ok and isinstance(successor.data, DecisionClaim)
    assert successor.data.identity.execution_id != identity.execution_id


@pytest.mark.parametrize("mode", ["stripped", "malformed_json"])
def test_scheduler_recovers_committed_claim_with_same_durable_key_after_restart(
    http_client: TestClient, tmp_path, mode: str,
) -> None:
    delegate = InProcessClient(http_client)
    client = UncertainClaimClient(delegate, mode)
    project_id, _step_id = _seed_open_execute_step(delegate, http_client)
    root = tmp_path / "recovery"
    loop = _prepare_execute_loop(client, root)
    summaries = client.list_projects()

    assert loop._try_dispatch_project(summaries[0]) is False
    pending = loop.step_recovery.load(project_id, _step_id)
    assert pending is not None and pending["status"] == "claim_pending"
    first_key = pending["submission_key"]
    first_commit_key = pending["commit_key"]
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, _step_id),
        ).fetchone()[0] == 1

    # A fresh dispatcher store instance must recover the server receipt even
    # though the normal unclaimed-worker filter no longer matches this Step.
    loop.step_recovery = StepRecoveryStore(root)
    summaries = client.list_projects()
    assert summaries[0].working_step_count == 1
    assert loop._try_dispatch_project(summaries[0]) is True

    assert client.claim_keys == [first_key]
    assert client.receipt_keys == [first_key]
    assert len(loop.executor.calls) == 1
    recovered = loop.step_recovery.load(project_id, _step_id)
    assert recovered is not None and recovered["status"] == "submit_pending"
    assert recovered["submission_key"] == first_key
    assert recovered["commit_key"] == first_commit_key
    with db.get_conn() as conn:
        executions = conn.execute(
            "SELECT execution_id, status FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, _step_id),
        ).fetchall()
    assert len(executions) == 1
    assert executions[0]["execution_id"] == recovered["execution_id"]


def test_authoritative_quarantine_skips_stale_claim_journal_without_starving_next_step(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    project_id = _create_project(http_client)
    first = client.create_step(project_id, ["origin"], "blocked", "decider")
    second = client.create_step(project_id, ["origin"], "ready", "decider")
    assert first.ok and second.ok
    first_id = first.data["id"]
    second_id = second.data["id"]
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE steps SET priority = 10, reconciliation_required = 1 "
            "WHERE project_id = ? AND id = ?",
            (project_id, first_id),
        )
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = knowledge_revision, "
            "acknowledged_decision_event_seq = event_seq WHERE id = ?",
            (project_id,),
        )
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    project = client.get_project(project_id)
    blocked_step = next(step for step in project.steps if step.id == first_id)
    loop.step_recovery.save(
        {
            "project_id": project_id,
            "step_id": first_id,
            "status": "claim_pending",
            "instance": [project.project.created_at, blocked_step.created_at],
            "worker": "mock-worker",
            "worker_identity": worker_identity(loop.config.workers[0]),
            "submission_key": "permanent-rejection-claim",
            "release_key": "permanent-rejection-release",
            "commit_key": "permanent-rejection-commit",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "permanent-rejection-runtime-terminal",
            "claim_attempts": 0,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": time.time(),
            "retry_after": 0,
        }
    )
    summaries = client.list_projects()

    assert loop._try_dispatch_project(summaries[0]) is True
    skipped = loop.step_recovery.load(project_id, first_id)
    assert skipped is not None
    assert skipped["status"] == "claim_pending"
    assert skipped["claim_attempts"] == 0
    assert len(loop.executor.calls) == 1
    assert loop.executor.calls[0][0][6].id == second_id
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, first_id),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, second_id),
        ).fetchone()[0] == 1


def test_executor_submit_failure_exact_releases_and_quarantines_execution(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    loop.executor = CaptureExecutor(fail=True)
    summaries = client.list_projects()

    assert loop._try_dispatch_project(summaries[0]) is False

    record = loop.step_recovery.load(project_id, step_id)
    assert record is not None
    assert record["status"] == "needs_attention"
    assert record["reason"] == "executor_submit_failed"
    assert record["release_outcome"]["status_code"] == 200
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status, revoked_at, finished_at, cleanup_confirmed FROM executions "
            "WHERE execution_id = ?",
            (record["execution_id"],),
        ).fetchone()
        step = conn.execute(
            "SELECT generation, active_execution_id, worker, reconciliation_required "
            "FROM steps WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "cancelled"
    assert execution["revoked_at"] and execution["finished_at"]
    assert execution["cleanup_confirmed"] == 0
    assert tuple(step) == (2, None, None, 1)


@pytest.mark.parametrize("worker_state", ["removed", "disabled", "changed"])
def test_scheduler_recovers_concluded_inactive_runtime_event_without_worker(
    http_client: TestClient, tmp_path, worker_state: str,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    claim = client.claim_step(project_id, step_id, "mock-worker", "event-claim")
    identity = ExecuteIdentity.from_headers(claim.headers)
    assert client.conclude_step(
        project_id,
        step_id,
        "mock-worker",
        "domain committed",
        identity,
        "event-conclude",
    ).ok
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    project = client.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    loop.step_recovery.save(
        {
            "project_id": project_id,
            "step_id": step_id,
            "status": "runtime_event_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": identity.lease_expires_at,
            "worker": "mock-worker",
            "worker_identity": worker_identity(loop.config.workers[0]),
            "commit_key": "event-commit-key",
            "release_key": "event-release-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "event-runtime-terminal-key",
            "runtime_event": {
                "runtime_seq": 1,
                "type": "runtime_terminal",
                "payload": {
                    "outcome": "settled",
                    "exit_code": None,
                    "reason": None,
                },
            },
            "post_event_status": "done",
            "runtime_event_outcome": "success",
            "summary_attempts": 0,
            "commit_attempts": 1,
            "created_at": 1.0,
            "retry_after": 0,
        }
    )
    if worker_state == "removed":
        loop.config.workers.clear()
    elif worker_state == "disabled":
        loop.config.workers[0].enabled = False
    else:
        loop.config.workers[0].env["PI_MODEL"] = "changed-after-execution"
    loop.config.runtime.max_project_workers = 2
    occupied = http_client.post(
        "/projects",
        headers={"Idempotency-Key": f"occupied-{worker_state}"},
        json={"title": "occupied", "origin": "start", "goal": "finish"},
    )
    assert occupied.status_code == 201
    occupied_project_id = occupied.json()["project"]["id"]
    loop.runtime_project_ids = {occupied_project_id}
    assert http_client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "mock-end-to-end-stop",
            "X-Rabbit-Expected-Project-Epoch": "0",
        },
        json={"status": "stopped"},
    ).status_code == 200
    summaries = client.list_projects()
    event_summary = next(summary for summary in summaries if summary.id == project_id)
    assert event_summary.status == "stopped"
    assert next(
        summary for summary in summaries if summary.id == occupied_project_id
    ).status == "active"
    assert loop._running_project_count(summaries) == 1
    admitted_record, admitted_digest = loop.step_recovery.load_with_digest(
        project_id, step_id
    )
    assert admitted_record is not None and admitted_digest is not None

    loop._dispatch_available(summaries)

    assert len(loop.executor.calls) == 1
    args, kwargs = loop.executor.calls[0]
    assert args == (
        run_runtime_event_task,
        client,
        project_id,
        step_id,
        loop.step_recovery,
    )
    assert kwargs == {
        "expected_digest": admitted_digest,
        "admitted_due_at": admitted_record.get("retry_after", 0),
    }
    task = next(iter(loop.futures.values()))
    assert task.task_type == "runtime_event"
    assert task.worker_name is None
    assert task.release_key is None
    assert loop._worker_counts() == {}
    assert loop.runtime_project_ids == {occupied_project_id}
    assert loop._try_dispatch_runtime_event(event_summary) is False

    assert args[0](*args[1:], **kwargs) == "delivered"
    recovered = loop.step_recovery.load(project_id, step_id)
    assert recovered is not None
    assert recovered["status"] == "done"
    assert recovered["runtime_terminal_recorded"] is True
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'runtime_terminal'",
            (project_id,),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'cleanup_confirmed'",
            (project_id,),
        ).fetchone()[0] == 0


@pytest.mark.parametrize("worker_state", ["removed", "model", "provider", "backend"])
def test_scheduler_sdk_finish_marker_recovery_is_worker_independent(
    http_client: TestClient, tmp_path, worker_state: str,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    original_worker = WorkerConfig.model_validate(
        {
            "name": "pi-original",
            "type": "pi",
            "enabled": True,
            "task_types": ["execute"],
            "max_running": 1,
            "priority": 0,
            "pi_execute_backend": "sdk",
            "env": {
                "PI_PROVIDER": "openai",
                "PI_MODEL": "original-model",
                "PI_API_KEY": "test-key",
            },
        }
    )
    claim = client.claim_step(
        project_id, step_id, original_worker.name, "marker-claim",
    )
    identity = ExecuteIdentity.from_headers(claim.headers)
    assert client.conclude_step(
        project_id, step_id, original_worker.name, "domain committed", identity,
        "marker-conclude",
    ).ok
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    loop.config.runtime.execution = "local"
    decide_worker = WorkerConfig.model_validate({
        "name": "mock-decide", "type": "mock", "task_types": ["decide"],
        "max_running": 1, "priority": 0,
    })
    loop.config.workers = [original_worker, decide_worker]
    project = client.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    assert step.to is not None
    loop.step_recovery.save(
        {
            "project_id": project_id,
            "step_id": step_id,
            "status": "running",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": identity.lease_expires_at,
            "worker": original_worker.name,
            "worker_identity": worker_identity(original_worker),
            "commit_key": "marker-commit-key",
            "release_key": "marker-release-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "marker-runtime-key",
            "sdk_domain_finished": True,
            "sdk_outcome_fact_id": step.to,
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": 1.0,
            "retry_after": 0,
        }
    )
    if worker_state == "removed":
        loop.config.workers = [WorkerConfig.model_validate(
            {
                "name": "replacement",
                "type": "mock",
                "task_types": ["decide", "execute"],
                "max_running": 1,
                "priority": 0,
            }
        )]
    else:
        worker_payload = original_worker.model_dump()
        if worker_state == "model":
            worker_payload["env"]["PI_MODEL"] = "replacement-model"
        elif worker_state == "provider":
            worker_payload["env"]["PI_PROVIDER"] = "anthropic"
        else:
            worker_payload["pi_execute_backend"] = "cli"
            worker_payload["env"].update({
                "PI_BASE_URL": "https://provider.invalid",
                "PI_PROVIDER_API": "openai-completions",
            })
        loop.config.workers = [WorkerConfig.model_validate(worker_payload), decide_worker]
    DispatchConfig.model_validate(loop.config.model_dump())
    summary = next(item for item in client.list_projects() if item.id == project_id)
    with db.get_conn() as conn:
        before = tuple(conn.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM executions WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM facts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM artifacts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.finished')",
            (project_id, project_id, project_id, project_id),
        ).fetchone())

    admitted_record, admitted_digest = loop.step_recovery.load_with_digest(
        project_id, step_id
    )
    assert admitted_record is not None and admitted_digest is not None

    assert loop._try_dispatch_runtime_event(summary) is True
    args, kwargs = loop.executor.calls[0]
    assert args == (
        run_runtime_event_task,
        client,
        project_id,
        step_id,
        loop.step_recovery,
        project,
    )
    assert kwargs == {
        "expected_digest": admitted_digest,
        "admitted_due_at": admitted_record.get("retry_after", 0),
    }

    def refuse_action(*_args, **_kwargs):
        raise AssertionError("marker recovery must not claim, conclude, or release")

    client.claim_step = refuse_action  # type: ignore[method-assign]
    client.conclude_step = refuse_action  # type: ignore[method-assign]
    client.release_step = refuse_action  # type: ignore[method-assign]
    assert args[0](*args[1:], **kwargs) == "delivered"

    record = loop.step_recovery.load(project_id, step_id)
    assert record is not None and record["status"] == "done"
    assert record["runtime_terminal_recorded"] is True
    with db.get_conn() as conn:
        after = tuple(conn.execute(
            "SELECT "
            "(SELECT COUNT(*) FROM executions WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM facts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM artifacts WHERE project_id = ?), "
            "(SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'step.finished')",
            (project_id, project_id, project_id, project_id),
        ).fetchone())
        runtime_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'runtime_terminal'",
            (project_id,),
        ).fetchone()[0]
        cleanup_events = conn.execute(
            "SELECT COUNT(*) FROM events WHERE project_id = ? AND type = 'cleanup_confirmed'",
            (project_id,),
        ).fetchone()[0]
    assert after == before
    assert runtime_events == 1
    assert cleanup_events == 0


def test_claimed_execute_payload_attention_promotes_and_replays_real_result(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    assert loop._try_dispatch_project(client.list_projects()[0]) is True
    [(args, kwargs)] = loop.executor.calls

    class RejectFirstConclude:
        def __init__(self, delegate: InProcessClient):
            self.delegate = delegate
            self.rejected = False

        def __getattr__(self, name):
            return getattr(self.delegate, name)

        def conclude_step(self, *call_args, **call_kwargs):
            assert not self.rejected
            self.rejected = True
            return ApiResult(422, text="injected conclude rejection")

    rejecting_client = RejectFirstConclude(client)
    assert args[0](
        args[1], rejecting_client, *args[3:], **kwargs,
    ) == "needs_attention"
    assert rejecting_client.rejected
    attention = loop.step_recovery.load(project_id, step_id)
    assert attention is not None
    assert attention["status"] == "needs_attention"
    assert set(attention["payload"]) == {"description"}
    assert attention["payload"]["description"].startswith("mock fact for ")
    claimed = client.get_project(project_id)
    claimed_step = next(step for step in claimed.steps if step.id == step_id)
    assert claimed_step.worker == attention["worker"]
    state = client.get_execute_execution_state(
        project_id, step_id, ExecuteIdentity.from_headers({
            "X-Rabbit-Execution-Id": attention["execution_id"],
            "X-Rabbit-Project-Epoch": str(attention["project_epoch"]),
            "X-Rabbit-Generation": str(attention["generation"]),
            "X-Rabbit-Lease-Expires-At": attention["lease_expires_at"],
        }),
    )
    assert state.ok and state.data.current

    loop.futures.clear()
    loop.runtime_project_ids.clear()
    loop.executor.calls.clear()
    summary = client.list_projects()[0]
    assert loop._try_dispatch_project(summary) is False
    promoted = loop.step_recovery.load(project_id, step_id)
    assert promoted is not None and promoted["status"] == "commit_pending"

    assert loop._try_dispatch_execute_commit_replay(summary) is True
    [(replay_args, replay_kwargs)] = loop.executor.calls
    assert replay_args[0](*replay_args[1:], **replay_kwargs) == "success"
    recovered = client.get_project(project_id)
    recovered_step = next(step for step in recovered.steps if step.id == step_id)
    assert recovered_step.to is not None
    assert recovered_step.concluded_at is not None
    assert loop.step_recovery.load(project_id, step_id)["status"] == "done"


def test_scheduler_commit_recovery_submits_stored_identity_without_replacement_claim(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    loop = _prepare_execute_loop(client, tmp_path / "recovery")
    project = client.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    original_execution_id = "00000000-0000-4000-8000-000000000077"
    loop.step_recovery.save(
        {
            "project_id": project_id,
            "step_id": step_id,
            "status": "commit_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": original_execution_id,
            "project_epoch": 0,
            "generation": 7,
            "commit_key": "old-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "old-runtime-terminal-key",
            "release_key": "old-release-key",
            "lease_expires_at": "2099-01-01T00:00:00Z",
            "worker": "mock-worker",
            "worker_identity": worker_identity(loop.config.workers[0]),
            "payload": {"description": "old result"},
            "graph_yaml": "old graph",
            "summary_attempts": 0,
            "commit_attempts": 1,
            "created_at": 1.0,
            "retry_after": 0,
        }
    )
    summaries = client.list_projects()

    # commit_pending is owned exclusively by the scheduler-wide receipt lane;
    # ordinary active-project fallback must not handle or normalize it.
    assert loop._try_dispatch_project(summaries[0]) is False
    assert loop._try_dispatch_execute_commit_replay(summaries[0]) is True

    record = loop.step_recovery.load(project_id, step_id)
    assert record is not None
    assert record["status"] == "commit_pending"
    assert record["execution_id"] == original_execution_id
    assert len(loop.executor.calls) == 1
    args, kwargs = loop.executor.calls[0]
    task, _original_client, *captured_args = args
    requests = []

    class ReceiptClient:
        def conclude_step(self, *call_args, **call_kwargs):
            requests.append(("conclude", call_args, call_kwargs))
            return ApiResult(200, {"fact": {"id": "f002"}})

        def record_runtime_event(self, *call_args, **call_kwargs):
            requests.append(("event", call_args, call_kwargs))
            return ApiResult(200)

    assert task(ReceiptClient(), *captured_args, **kwargs) == "success"
    assert requests[0][0] == "conclude"
    assert requests[0][1][5] == "old-commit-key"
    assert requests[1][0] == "event"
    assert requests[1][1][5] == "old-runtime-terminal-key"
    assert all(request[0] in {"conclude", "event"} for request in requests)
    with db.get_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM executions WHERE project_id = ? AND step_id = ?",
            (project_id, step_id),
        ).fetchone()[0] == 0


def test_scheduler_holds_commit_replay_a_and_uses_second_slot_for_b(
    http_client: TestClient, tmp_path,
) -> None:
    client = InProcessClient(http_client)
    project_id = _create_project(http_client)
    step_ids = []
    for index in (1, 2):
        created = client.create_step(
            project_id, ["origin"], f"execute {index}", "decider",
        )
        assert created.ok and isinstance(created.data, dict)
        step_ids.append(created.data["id"])
    with db.get_conn() as conn:
        conn.execute(
            "UPDATE projects SET decide_generation = 1, "
            "acknowledged_knowledge_revision = knowledge_revision, "
            "acknowledged_decision_event_seq = event_seq WHERE id = ?",
            (project_id,),
        )

    frozen = []
    for index, step_id in enumerate(step_ids, start=1):
        key = f"held-commit-{index}"
        body = f"frozen receipt body {index}"
        claim = client.claim_step(project_id, step_id, "removed-worker", f"claim-{index}")
        assert claim.ok
        identity = ExecuteIdentity.from_headers(claim.headers)
        assert client.conclude_step(
            project_id, step_id, "removed-worker", body, identity, key,
        ).ok
        frozen.append((step_id, identity, key, body))

    # The project is stopped and the original worker/backend are unavailable;
    # exact receipt replay must remain scheduler-wide and worker-independent.
    assert http_client.put(
        f"/projects/{project_id}/status",
        headers={
            "Idempotency-Key": "stop-held-replays",
            "X-Rabbit-Expected-Project-Epoch": "0",
        },
        json={"status": "stopped"},
    ).status_code == 200

    loop = _loop(
        _config(
            decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
            execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
            max_workers=2,
        ),
        client,
        LocalContainerManager(),
    )
    loop.executor.shutdown(wait=True)
    loop.executor = CaptureExecutor()
    loop.step_recovery = StepRecoveryStore(tmp_path / "recovery")
    project = client.get_project(project_id)
    for step_id, identity, key, body in frozen:
        step = next(item for item in project.steps if item.id == step_id)
        loop.step_recovery.save({
            "project_id": project_id,
            "step_id": step_id,
            "status": "commit_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": identity.execution_id,
            "project_epoch": identity.project_epoch,
            "generation": identity.generation,
            "lease_expires_at": identity.lease_expires_at,
            "worker": "removed-worker",
            "worker_identity": "removed-worker-identity",
            "commit_key": key,
            "release_key": f"unused-release-{step_id}",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": f"runtime-{step_id}",
            "payload": {"description": body},
            "summary_attempts": 0,
            "commit_attempts": 0,
            "created_at": float(len(frozen)),
            "retry_after": 0,
        })

    class FatalBackend:
        linux_supervisor_store = None

        def __getattr__(self, name):
            raise AssertionError(f"commit receipt replay touched backend: {name}")

    loop.container_manager = FatalBackend()
    summaries = client.list_projects()
    loop._dispatch_available(summaries)

    # A remains held by the capture executor, is not resubmitted on the second
    # stable traversal, and B consumes slot two in the same full scheduler tick.
    assert len(loop.executor.calls) == 2
    submitted_step_ids = [call[0][3] for call in loop.executor.calls]
    assert submitted_step_ids == step_ids
    assert len(loop.futures) == 2
    assert len(set(submitted_step_ids)) == 2

    second_args, second_kwargs = loop.executor.calls[1]
    requests = []

    class ReceiptClient:
        def __getattr__(self, name):
            return getattr(client, name)

        def conclude_step(self, *args, **kwargs):
            requests.append((args, kwargs))
            return client.conclude_step(*args, **kwargs)

    assert second_args[0](
        ReceiptClient(), *second_args[2:], **second_kwargs,
    ) == "success"
    _step_id, identity, key, body = frozen[1]
    assert requests == [((
        project_id, step_ids[1], "removed-worker", body, identity, key,
    ), {"finding": None})]
    recovered = loop.step_recovery.load(project_id, step_ids[1])
    assert recovered is not None and recovered["status"] == "done"
    assert recovered["execution_id"] == identity.execution_id


def test_task_commit_recovery_mismatch_never_releases_current_execution(
    http_client: TestClient, tmp_path,
) -> None:
    from cairn.dispatcher.tasks.execute import run_execute_task

    client = InProcessClient(http_client)
    project_id, step_id = _seed_open_execute_step(client, http_client)
    config = _config(
        decide=_phase("complete", all_outcomes=_DECIDE_OUTCOMES),
        execute=_phase("fact", all_outcomes=_EXECUTE_OUTCOMES),
    )
    project = client.get_project(project_id)
    step = next(item for item in project.steps if item.id == step_id)
    claim = client.claim_step(project_id, step_id, "mock-worker", "task-mismatch-claim")
    identity = ExecuteIdentity.from_headers(claim.headers)
    store = StepRecoveryStore(tmp_path / "recovery")
    original_execution_id = "00000000-0000-4000-8000-000000000088"
    store.save(
        {
            "project_id": project_id,
            "step_id": step_id,
            "status": "commit_pending",
            "instance": [project.project.created_at, step.created_at],
            "execution_id": original_execution_id,
            "project_epoch": 0,
            "generation": 8,
            "commit_key": "old-commit-key",
            "runtime_seq": 0,
            "runtime_terminal_recorded": False,
            "runtime_terminal_key": "old-runtime-terminal-key",
            "release_key": "old-release-key",
            "lease_expires_at": "2099-01-01T00:00:00Z",
            "worker": "mock-worker",
            "worker_identity": worker_identity(config.workers[0]),
            "payload": {"description": "old result"},
            "graph_yaml": "old graph",
            "summary_attempts": 0,
            "commit_attempts": 1,
            "created_at": 1.0,
            "retry_after": 0,
        }
    )

    outcome = run_execute_task(
        config,
        client,
        LocalContainerManager(),
        project,
        "new graph",
        step,
        config.workers[0],
        identity,
        "task-mismatch-release",
        "old-commit-key",
        TaskCancellation(),
        recovery_store=store,
    )

    assert outcome == "needs_attention"
    record = store.load(project_id, step_id)
    assert record is not None
    assert record["execution_id"] == original_execution_id
    assert record["reason"] == "task_execution_identity_changed"
    with db.get_conn() as conn:
        execution = conn.execute(
            "SELECT status FROM executions WHERE execution_id = ?",
            (identity.execution_id,),
        ).fetchone()
        step_row = conn.execute(
            "SELECT active_execution_id, reconciliation_required FROM steps "
            "WHERE project_id = ? AND id = ?",
            (project_id, step_id),
        ).fetchone()
    assert execution["status"] == "claimed"
    assert tuple(step_row) == (identity.execution_id, 0)
