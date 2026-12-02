from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor, TimeoutError as FutureTimeoutError, wait
import hashlib
import json
import os
from pathlib import Path
import subprocess
import threading
import time
import tempfile
from typing import Any, Callable, Literal
import uuid

from fastapi.testclient import TestClient
from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, model_validator
import pytest

from cairn.dispatcher.config import DispatchConfig, WorkerConfig
from cairn.dispatcher.models import RunningTask
from cairn.dispatcher.protocol.client import (
    ApiResult, DecisionClaim, DecisionIdentity, ExecuteIdentity, SchedulingProjectDetail,
    validate_decision_project_response, validate_decision_state_response,
    validate_plan_commit_response, validate_scheduling_project_response,
)
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.dispatcher.tasks.decide import run_decision_receipt_recovery
from cairn.dispatcher.tasks.runtime_event import run_runtime_event_task
from cairn.server import app as server_app_module
from cairn.server import db, report_agent_service
from cairn.server.app import app
from cairn.server.models import DecisionState, Fact, ProjectDetail, ProjectMeta, ProjectSummary, Settings, Step
from cairn.server.services import utcnow
from conftest import configure_authenticated_test_client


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
        self, project_id: str, step_id: str, worker: str, idempotency_key: str,
    ) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/claim",
            {"worker": worker},
            headers={"Idempotency-Key": idempotency_key},
        )

    def replay_step_claim_receipt(
        self, project_id: str, step_id: str, worker: str, idempotency_key: str,
    ) -> ApiResult:
        return self._post(
            f"/projects/{project_id}/steps/{step_id}/claim/receipt",
            {"worker": worker},
            headers={"Idempotency-Key": idempotency_key},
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
            raise RuntimeError("worker process admission rejected")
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

    def claim_step(self, project_id: str, step_id: str, worker: str, key: str) -> ApiResult:
        self.claim_keys.append(key)
        committed = self.delegate.claim_step(project_id, step_id, worker, key)
        if self.first:
            self.first = False
            if self.mode == "stripped":
                return ApiResult(committed.status_code, committed.data, committed.text, headers={})
            return ApiResult(committed.status_code, None, "{broken", committed.headers, uncertain=True)
        return committed

    def replay_step_claim_receipt(
        self, project_id: str, step_id: str, worker: str, key: str,
    ) -> ApiResult:
        self.receipt_keys.append(key)
        return self.delegate.replay_step_claim_receipt(
            project_id, step_id, worker, key,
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
    assert recovered is not None and recovered["status"] == "running"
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
