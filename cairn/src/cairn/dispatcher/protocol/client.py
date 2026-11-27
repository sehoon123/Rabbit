from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
import hashlib
import logging
import os
import threading
import uuid

from pydantic import TypeAdapter
import requests
from requests.adapters import HTTPAdapter
from requests.structures import CaseInsensitiveDict

from cairn.server.models import (
    ConcludeResponse,
    PlanCommit,
    PlanDeltaRequest,
    ProjectDetail,
    ProjectMeta,
    ProjectSummary,
    RuntimeLifecycleEventRequest,
    RuntimeLifecycleEventResponse,
    Settings,
)

LOG = logging.getLogger(__name__)


class ProtocolError(RuntimeError):
    def __init__(self, message: str, status_code: int, response_text: str = ""):
        super().__init__(message)
        self.status_code = status_code
        self.response_text = response_text


_IJSON_MAX_INTEGER = 2**53 - 1


@dataclass(frozen=True, slots=True)
class DecisionIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str
    knowledge_revision: int
    planning_revision: int
    event_seq: int
    snapshot_sha256: str

    @classmethod
    def from_headers(cls, headers: Mapping[str, str]) -> "DecisionIdentity":
        values = CaseInsensitiveDict(headers)
        try:
            execution_id = values["X-Rabbit-Execution-Id"]
            parsed_id = uuid.UUID(execution_id)
            project_epoch = int(values["X-Rabbit-Project-Epoch"])
            generation = int(values["X-Rabbit-Generation"])
            lease_expires_at = values["X-Rabbit-Lease-Expires-At"]
            knowledge_revision = int(values["X-Rabbit-Knowledge-Revision"])
            planning_revision = int(values["X-Rabbit-Planning-Revision"])
            event_seq = int(values["X-Rabbit-Event-Seq"])
            snapshot_sha256 = values["X-Rabbit-Snapshot-SHA256"]
            datetime.strptime(lease_expires_at, "%Y-%m-%dT%H:%M:%SZ")
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("claim response has malformed Decision identity headers") from exc
        revisions = (project_epoch, knowledge_revision, planning_revision, event_seq)
        if (
            str(parsed_id) != execution_id
            or generation < 1
            or any(value < 0 or value > _IJSON_MAX_INTEGER for value in revisions)
            or generation > _IJSON_MAX_INTEGER
            or len(snapshot_sha256) != 64
            or any(character not in "0123456789abcdef" for character in snapshot_sha256)
        ):
            raise ValueError("claim response has malformed Decision identity headers")
        return cls(
            execution_id,
            project_epoch,
            generation,
            lease_expires_at,
            knowledge_revision,
            planning_revision,
            event_seq,
            snapshot_sha256,
        )

    def request_headers(self) -> dict[str, str]:
        return {
            "X-Rabbit-Execution-Id": self.execution_id,
            "X-Rabbit-Project-Epoch": str(self.project_epoch),
            "X-Rabbit-Generation": str(self.generation),
        }

    def basis(self) -> dict[str, object]:
        return {
            "snapshot_sha256": self.snapshot_sha256,
            "knowledge_revision": self.knowledge_revision,
            "planning_revision": self.planning_revision,
            "event_seq": self.event_seq,
        }


@dataclass(frozen=True, slots=True)
class DecisionClaim:
    project: ProjectMeta
    identity: DecisionIdentity


@dataclass(frozen=True, slots=True)
class ExecuteIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str

    @classmethod
    def from_headers(cls, headers: Mapping[str, str]) -> "ExecuteIdentity":
        values = CaseInsensitiveDict(headers)
        try:
            execution_id = values["X-Rabbit-Execution-Id"]
            project_epoch = int(values["X-Rabbit-Project-Epoch"])
            generation = int(values["X-Rabbit-Generation"])
            lease_expires_at = values["X-Rabbit-Lease-Expires-At"]
            parsed_id = uuid.UUID(execution_id)
            datetime.strptime(lease_expires_at, "%Y-%m-%dT%H:%M:%SZ")
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("claim response has malformed Execute identity headers") from exc
        if str(parsed_id) != execution_id or project_epoch < 0 or generation < 1:
            raise ValueError("claim response has malformed Execute identity headers")
        return cls(execution_id, project_epoch, generation, lease_expires_at)

    def request_headers(self) -> dict[str, str]:
        return {
            "X-Rabbit-Execution-Id": self.execution_id,
            "X-Rabbit-Project-Epoch": str(self.project_epoch),
            "X-Rabbit-Generation": str(self.generation),
        }


@dataclass(slots=True)
class ApiResult:
    status_code: int
    data: Any | None = None
    text: str = ""
    headers: CaseInsensitiveDict[str] = field(default_factory=CaseInsensitiveDict)
    uncertain: bool = False

    def __post_init__(self) -> None:
        self.headers = CaseInsensitiveDict(self.headers)

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300 and not self.uncertain


class CairnClient:
    def __init__(
        self,
        base_url: str,
        timeout: float = 10.0,
        internal_token: str | None = None,
    ):
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._internal_token = (
            internal_token
            if internal_token is not None
            else os.environ.get("CAIRN_INTERNAL_TOKEN")
        )
        self._summary_adapter = TypeAdapter(list[ProjectSummary])
        self._runtime_event_adapter = TypeAdapter(RuntimeLifecycleEventRequest)
        self._plan_delta_adapter = TypeAdapter(PlanDeltaRequest)
        self._local = threading.local()
        self._sessions: dict[int, requests.Session] = {}
        self._sessions_lock = threading.Lock()

    def close(self) -> None:
        with self._sessions_lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            session.close()

    # ── Project CRUD ───────────────────────────────────────────────────

    def list_projects(self) -> list[ProjectSummary]:
        response = self._session().get(self._url("/projects"), timeout=self._timeout)
        response.raise_for_status()
        return self._summary_adapter.validate_python(response.json())

    def get_project(self, project_id: str) -> ProjectDetail:
        response = self._session().get(self._url(f"/projects/{project_id}"), timeout=self._timeout)
        response.raise_for_status()
        return ProjectDetail.model_validate(response.json())

    def get_settings(self) -> Settings:
        response = self._session().get(self._url("/settings"), timeout=self._timeout)
        response.raise_for_status()
        return Settings.model_validate(response.json())

    def export_project(self, project_id: str) -> str:
        response = self._session().get(
            self._url(f"/projects/{project_id}/export"),
            params={"format": "yaml"},
            timeout=self._timeout,
        )
        response.raise_for_status()
        return response.text

    # ── Automated Decision ─────────────────────────────────────────────

    def claim_decision(
        self,
        project_id: str,
        worker: str,
        trigger: str,
        idempotency_key: str,
    ) -> ApiResult:
        path = f"/projects/{project_id}/decisions/claim"
        body = {"worker": worker, "trigger": trigger}
        headers = {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    identity = DecisionIdentity.from_headers(result.headers)
                    project = ProjectMeta.model_validate(result.data, strict=True)
                    if project.id != project_id:
                        raise ValueError("claim project does not match request")
                    result.data = DecisionClaim(project=project, identity=identity)
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    def get_decision_snapshot(
        self, project_id: str, identity: DecisionIdentity,
    ) -> bytes:
        path = f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot"

        def request():
            try:
                return self._session().get(
                    self._url(path), headers=identity.request_headers(), timeout=self._timeout,
                )
            except requests.RequestException as exc:
                LOG.warning("请求失败 method=GET path=%s 错误=%s", path, exc)
                return None

        last_error: ProtocolError | None = None
        for _attempt in range(2):
            response = request()
            if response is None:
                last_error = ProtocolError("Decision snapshot transport failed", 0)
                continue
            if response.status_code >= 500:
                last_error = ProtocolError(
                    "Decision snapshot server failure", response.status_code, response.text,
                )
                continue
            if not 200 <= response.status_code < 300:
                raise ProtocolError(
                    "Decision snapshot request rejected", response.status_code, response.text,
                )
            content = bytes(response.content)
            try:
                response_headers = CaseInsensitiveDict(response.headers)
                if not response_headers.get("content-type", "").startswith("application/json"):
                    raise ValueError("unexpected snapshot content type")
                headers = dict(response_headers)
                headers["X-Rabbit-Lease-Expires-At"] = identity.lease_expires_at
                returned = DecisionIdentity.from_headers(headers)
                snapshot = ProjectDetail.model_validate_json(content, strict=True)
                if snapshot.project.id != project_id:
                    raise ValueError("snapshot project mismatch")
                if (
                    returned != identity
                    or hashlib.sha256(content).hexdigest() != identity.snapshot_sha256
                ):
                    raise ValueError("identity or digest mismatch")
            except ValueError:
                last_error = ProtocolError(
                    "Decision snapshot response is malformed", 200, response.text,
                )
                continue
            return content
        assert last_error is not None
        raise last_error

    def heartbeat_decision(
        self,
        project_id: str,
        worker: str,
        identity: DecisionIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        key = idempotency_key or uuid.uuid4().hex
        return self._retry_decision_command(
            project_id,
            f"/projects/{project_id}/decisions/{identity.execution_id}/heartbeat",
            {"worker": worker},
            identity,
            key,
            validate_project=True,
        )

    def release_decision(
        self,
        project_id: str,
        worker: str,
        identity: DecisionIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        return self._retry_decision_command(
            project_id,
            f"/projects/{project_id}/decisions/{identity.execution_id}/release",
            {"worker": worker},
            identity,
            idempotency_key,
            validate_project=True,
        )

    def apply_plan(
        self,
        project_id: str,
        identity: DecisionIdentity,
        delta: PlanDeltaRequest | dict[str, Any],
        idempotency_key: str,
    ) -> ApiResult:
        validated = self._plan_delta_adapter.validate_python(delta, strict=True)
        body = validated.model_dump(mode="json", by_alias=True)
        if body["basis"] != identity.basis():
            raise ValueError("PlanDelta basis does not match Decision identity")
        path = f"/projects/{project_id}/decisions/{identity.execution_id}/apply"
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    commit = PlanCommit.model_validate(result.data, strict=True)
                    returned = DecisionIdentity.from_headers(result.headers)
                    if (
                        commit.execution_id != identity.execution_id
                        or commit.project.id != project_id
                        or returned != identity
                    ):
                        raise ValueError("PlanCommit does not match Decision")
                    result.data = commit
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    def _retry_decision_command(
        self,
        project_id: str,
        path: str,
        body: dict[str, Any],
        identity: DecisionIdentity,
        idempotency_key: str,
        *,
        validate_project: bool,
    ) -> ApiResult:
        headers = identity.request_headers() | {"Idempotency-Key": idempotency_key}

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok and validate_project:
                try:
                    project = ProjectMeta.model_validate(result.data, strict=True)
                    returned = DecisionIdentity.from_headers(result.headers)
                    if (
                        project.id != project_id
                        or (
                            returned.execution_id,
                            returned.project_epoch,
                            returned.generation,
                            returned.knowledge_revision,
                            returned.planning_revision,
                            returned.event_seq,
                            returned.snapshot_sha256,
                        ) != (
                            identity.execution_id,
                            identity.project_epoch,
                            identity.generation,
                            identity.knowledge_revision,
                            identity.planning_revision,
                            identity.event_seq,
                            identity.snapshot_sha256,
                        )
                    ):
                        raise ValueError("Decision command response does not match request")
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    # ── Compatibility Decide (was Reason) ─────────────────────────────

    def claim_decide(self, project_id: str, worker: str, trigger: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/claim",
                                  json={"worker": worker, "trigger": trigger})

    def decide_heartbeat(self, project_id: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/heartbeat",
                                  json={"worker": worker})

    def release_decide(self, project_id: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/decide/release",
                                  json={"worker": worker})

    # Backward compat
    claim_reason = claim_decide
    reason_heartbeat = decide_heartbeat
    release_reason = release_decide

    # ── Steps ──────────────────────────────────────────────────────────

    def create_step(self, project_id: str, from_ids: list[str], description: str,
                    creator: str, goal_id: str | None = None, priority: int = 0) -> ApiResult:
        body: dict = {"from": from_ids, "description": description, "creator": creator, "worker": None}
        if goal_id is not None:
            body["goal_id"] = goal_id
        if priority:
            body["priority"] = priority
        return self._request_json("POST", f"/projects/{project_id}/steps", json=body)

    def update_step(self, project_id: str, step_id: str, priority: int | None = None,
                    goal_id: str | None = None, abandoned: bool | None = None) -> ApiResult:
        body: dict = {}
        if priority is not None:
            body["priority"] = priority
        if goal_id is not None:
            body["goal_id"] = goal_id
        if abandoned is not None:
            body["abandoned"] = abandoned
        return self._request_json("PATCH", f"/projects/{project_id}/steps/{step_id}", json=body)

    def claim_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        idempotency_key: str,
    ) -> ApiResult:
        headers = {"Idempotency-Key": idempotency_key}
        result = self._request_json(
            "POST",
            f"/projects/{project_id}/steps/{step_id}/claim",
            json={"worker": worker},
            headers=headers,
        )
        if result.status_code == 0:
            result = self._request_json(
                "POST",
                f"/projects/{project_id}/steps/{step_id}/claim",
                json={"worker": worker},
                headers=headers,
            )
        return result

    def step_heartbeat(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str | None = None,
    ) -> ApiResult:
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key or uuid.uuid4().hex
        return self._request_json(
            "POST",
            f"/projects/{project_id}/steps/{step_id}/heartbeat",
            json={"worker": worker},
            headers=headers,
        )

    def release_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
    ) -> ApiResult:
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        return self._request_json(
            "POST",
            f"/projects/{project_id}/steps/{step_id}/release",
            json={"worker": worker},
            headers=headers,
        )

    def conclude_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        description: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
        finding: dict | None = None,
    ) -> ApiResult:
        body: dict = {"worker": worker, "description": description}
        if finding is not None:
            body["finding"] = finding
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        path = f"/projects/{project_id}/steps/{step_id}/conclude"

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    ConcludeResponse.model_validate(result.data)
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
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
        body = self._runtime_event_adapter.validate_python(
            {"runtime_seq": runtime_seq, "type": type, "payload": payload},
            strict=True,
        ).model_dump(mode="json")
        headers = identity.request_headers()
        headers["Idempotency-Key"] = idempotency_key
        path = f"/projects/{project_id}/executions/{identity.execution_id}/events"

        def request() -> ApiResult:
            result = self._request_json("POST", path, json=body, headers=headers)
            if result.ok:
                try:
                    response = RuntimeLifecycleEventResponse.model_validate(
                        result.data, strict=True,
                    )
                    if (
                        response.execution_id != identity.execution_id
                        or response.runtime_seq != runtime_seq
                        or response.type != type
                    ):
                        raise ValueError("runtime event response does not match request")
                    result.data = response.model_dump(mode="json")
                except ValueError:
                    result.uncertain = True
            return result

        result = request()
        if result.status_code == 0 or result.uncertain or result.status_code >= 500:
            result = request()
        return result

    # Backward compat
    heartbeat = step_heartbeat
    release = release_step
    conclude = conclude_step
    create_intent = create_step

    # ── Goals ──────────────────────────────────────────────────────────

    def create_goal(self, project_id: str, description: str, creator: str,
                    parent_goal_id: str | None = None, priority: int = 0) -> ApiResult:
        body: dict = {"description": description, "creator": creator}
        if parent_goal_id is not None:
            body["parent_goal_id"] = parent_goal_id
        if priority:
            body["priority"] = priority
        return self._request_json("POST", f"/projects/{project_id}/goals", json=body)

    def update_goal(self, project_id: str, goal_id: str,
                    priority: int | None = None) -> ApiResult:
        body: dict = {}
        if priority is not None:
            body["priority"] = priority
        return self._request_json("PATCH", f"/projects/{project_id}/goals/{goal_id}", json=body)

    def delete_goal(self, project_id: str, goal_id: str) -> ApiResult:
        return self._request_json("DELETE", f"/projects/{project_id}/goals/{goal_id}", json={})

    def complete_goal(self, project_id: str, goal_id: str, from_ids: list[str],
                      description: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/goals/{goal_id}/complete",
                                  json={"from": from_ids, "description": description, "worker": worker})

    # ── Legacy complete (backward compat) ──────────────────────────────

    def complete(self, project_id: str, from_ids: list[str], description: str, worker: str) -> ApiResult:
        return self._request_json("POST", f"/projects/{project_id}/complete",
                                  json={"from": from_ids, "description": description, "worker": worker})

    # ── HTTP helpers ───────────────────────────────────────────────────

    def _request_json(
        self,
        method: str,
        path: str,
        json: dict[str, Any],
        headers: Mapping[str, str] | None = None,
    ) -> ApiResult:
        try:
            response = self._session().request(
                method,
                self._url(path),
                json=json,
                headers=dict(headers) if headers is not None else None,
                timeout=self._timeout,
            )
        except requests.RequestException as exc:
            LOG.warning("请求失败 method=%s path=%s 错误=%s", method, path, exc)
            return ApiResult(status_code=0, text=str(exc))
        data: Any | None = None
        uncertain = False
        response_headers = CaseInsensitiveDict(response.headers)
        if response_headers.get("content-type", "").startswith("application/json"):
            try:
                data = response.json()
            except ValueError:
                uncertain = 200 <= response.status_code < 300
        return ApiResult(
            status_code=response.status_code,
            data=data,
            text=response.text,
            headers=response_headers,
            uncertain=uncertain,
        )

    def _url(self, path: str) -> str:
        return f"{self._base_url}{path}"

    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is not None:
            return session

        session = requests.Session()
        if self._internal_token:
            session.headers["X-Cairn-Internal-Token"] = self._internal_token
        adapter = HTTPAdapter(pool_connections=64, pool_maxsize=64, pool_block=False)
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        self._local.session = session
        with self._sessions_lock:
            self._sessions[threading.get_ident()] = session
        return session
