from __future__ import annotations

import base64
import logging
import threading
import uuid
from dataclasses import dataclass
from typing import Any

import requests

from cairn.server.models import ArtifactMetadata, Capability, Fact, Finding, ProjectDetail, ProjectSummary, Step


LOG = logging.getLogger(__name__)


class ProtocolError(RuntimeError):
    def __init__(self, status_code: int, message: str = "protocol request failed"):
        super().__init__(message)
        self.status_code = status_code


@dataclass(slots=True)
class ApiResult:
    status_code: int
    data: Any = None
    text: str = ""
    headers: Any = None
    uncertain: bool = False

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300


@dataclass(frozen=True, slots=True)
class ExecuteIdentity:
    execution_id: str
    project_epoch: int
    generation: int
    lease_expires_at: str

    @classmethod
    def from_headers(cls, headers) -> "ExecuteIdentity":
        return cls(
            headers["X-Rabbit-Execution-Id"], int(headers["X-Rabbit-Project-Epoch"]),
            int(headers["X-Rabbit-Generation"]), headers["X-Rabbit-Lease-Expires-At"],
        )

    def request_headers(self) -> dict[str, str]:
        return {
            "X-Rabbit-Execution-Id": self.execution_id,
            "X-Rabbit-Project-Epoch": str(self.project_epoch),
            "X-Rabbit-Generation": str(self.generation),
        }


@dataclass(frozen=True, slots=True)
class DecisionIdentity(ExecuteIdentity):
    knowledge_revision: int
    planning_revision: int
    event_seq: int
    snapshot_sha256: str

    @classmethod
    def from_headers(cls, headers) -> "DecisionIdentity":
        return cls(
            headers["X-Rabbit-Execution-Id"], int(headers["X-Rabbit-Project-Epoch"]),
            int(headers["X-Rabbit-Generation"]), headers["X-Rabbit-Lease-Expires-At"],
            int(headers["X-Rabbit-Knowledge-Revision"]), int(headers["X-Rabbit-Planning-Revision"]),
            int(headers["X-Rabbit-Event-Seq"]), headers.get("X-Rabbit-Snapshot-SHA256", ""),
        )


class CairnClient:
    def __init__(self, base_url: str, *, internal_token: str | None = None):
        self.base_url = base_url.rstrip("/")
        self.internal_token = internal_token
        self._http = requests.Session()
        self._owner_thread_id = threading.get_ident()
        self._thread_local = threading.local()
        self._sessions_lock = threading.Lock()
        self._sessions: list[requests.Session] = [self._http]
        # Default timeout for all requests: 5s connect, 60s read
        self._default_timeout = (5, 60)

    def close(self) -> None:
        with self._sessions_lock:
            sessions = list(self._sessions)
            self._sessions.clear()
        seen: set[int] = set()
        for session in (*sessions, self._http):
            if id(session) in seen:
                continue
            seen.add(id(session))
            try:
                session.close()
            except Exception:
                pass

    def _session(self):
        if threading.get_ident() == self._owner_thread_id:
            return self._http
        session = getattr(self._thread_local, "session", None)
        if session is None:
            session = requests.Session()
            self._thread_local.session = session
            with self._sessions_lock:
                self._sessions.append(session)
        return session

    def _request_json(
        self, method: str, path: str, json: dict | None, headers: dict[str, str] | None,
        *, timeout: float | tuple[float, float] | None = None, send_guard=None,
        allow_redirects: bool = False, http_session: requests.Session | None = None,
    ) -> ApiResult:
        if send_guard:
            send_guard()
        request_headers = dict(headers or {})
        if self.internal_token:
            request_headers["X-Cairn-Internal-Token"] = self.internal_token
        try:
            session = http_session if http_session is not None else self._session()
            response = session.request(
                method, self.base_url + path, json=json, headers=request_headers,
                timeout=timeout or self._default_timeout, allow_redirects=allow_redirects,
            )
        except requests.RequestException:
            return ApiResult(599, uncertain=True)
        data = None
        content_type = (response.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
        if (content_type == "application/json" or content_type.endswith("+json")) and response.text:
            try:
                data = response.json()
            except ValueError:
                data = None
        return ApiResult(response.status_code, data, response.text, response.headers)

    @staticmethod
    def _typed(result: ApiResult, model):
        if result.ok:
            result.data = model.model_validate(result.data)
        return result

    def list_projects(self) -> list[ProjectSummary]:
        result = self._request_json("GET", "/projects", None, None)
        if not result.ok:
            raise ProtocolError(result.status_code)
        return [ProjectSummary.model_validate(item) for item in result.data]

    def get_project(self, project_id: str) -> ProjectDetail:
        result = self._request_json("GET", f"/projects/{project_id}", None, None)
        if not result.ok:
            raise ProtocolError(result.status_code)
        return ProjectDetail.model_validate(result.data)

    def export_project(self, project_id: str) -> str:
        return self.get_project(project_id).model_dump_json(by_alias=True)

    def claim_step(self, project_id: str, step_id: str, worker: str, idempotency_key: str, **_kwargs) -> ApiResult:
        return self._typed(self._request_json(
            "POST", f"/projects/{project_id}/steps/{step_id}/claim", {"worker": worker},
            {"Idempotency-Key": idempotency_key},
        ), Step)

    def heartbeat_step(
        self, project_id: str, step_id: str, worker: str, identity: ExecuteIdentity,
    ) -> ApiResult:
        """Renew an execute lease using an HTTP session owned by the heartbeat thread."""
        with requests.Session() as heartbeat_http:
            result = self._request_json(
                "POST", f"/projects/{project_id}/steps/{step_id}/heartbeat", {"worker": worker},
                identity.request_headers(), http_session=heartbeat_http,
            )
        if result.ok:
            LOG.info(
                "execute heartbeat succeeded project=%s step=%s execution_id=%s",
                project_id, step_id, identity.execution_id,
            )
        return self._typed(result, Step)

    step_heartbeat = heartbeat_step
    heartbeat = heartbeat_step

    def release_step(
        self,
        project_id: str,
        step_id: str,
        worker: str,
        identity: ExecuteIdentity,
        idempotency_key: str,
        failure_reason: str | None = None,
    ) -> ApiResult:
        body = {"worker": worker}
        if failure_reason is not None:
            body["failure_reason"] = failure_reason
        return self._typed(self._request_json(
            "POST", f"/projects/{project_id}/steps/{step_id}/release", body,
            identity.request_headers() | {"Idempotency-Key": idempotency_key},
        ), Step)

    release = release_step

    def claim_decide(self, project_id: str, worker: str, trigger: str) -> ApiResult:
        return self._request_json(
            "POST", f"/projects/{project_id}/decisions/claim", {"worker": worker, "trigger": trigger},
            {"Idempotency-Key": f"decide-{project_id}-{worker}-{uuid.uuid4().hex[:12]}"},
        )

    def heartbeat_decide(self, project_id: str, identity: DecisionIdentity) -> ApiResult:
        """Renew a decide lease using an HTTP session owned by the heartbeat thread."""
        with requests.Session() as heartbeat_http:
            result = self._request_json(
                "POST", f"/projects/{project_id}/decide/heartbeat", {},
                identity.request_headers(), http_session=heartbeat_http,
            )
        if result.ok:
            LOG.info(
                "decide heartbeat succeeded project=%s execution_id=%s",
                project_id, identity.execution_id,
            )
        return result

    def get_decision_snapshot(
        self, project_id: str, identity: DecisionIdentity,
        *, timeout: float | tuple[float, float] | None = None,
    ) -> bytes:
        headers = identity.request_headers()
        if self.internal_token:
            headers["X-Cairn-Internal-Token"] = self.internal_token
        try:
            response = self._session().get(
                self.base_url + f"/projects/{project_id}/decisions/{identity.execution_id}/snapshot",
                headers=headers, timeout=timeout or self._default_timeout, allow_redirects=False,
            )
        except requests.RequestException as exc:
            raise ProtocolError(599, str(exc)) from exc
        try:
            if response.status_code >= 300:
                raise ProtocolError(response.status_code)
            return response.content
        finally:
            response.close()

    def register_artifact(
        self, project_id: str, kind: str, media_type: str, content: bytes, redaction: str,
        provenance, identity: ExecuteIdentity, idempotency_key: str, **kwargs,
    ) -> ApiResult:
        body = {
            "kind": kind, "media_type": media_type,
            "content_base64": base64.b64encode(content).decode("ascii"),
            "redaction": redaction, "provenance": provenance,
        }
        result = self._request_json(
            "POST", f"/projects/{project_id}/artifacts", body,
            identity.request_headers() | {"Idempotency-Key": idempotency_key}, **kwargs,
        )
        return self._typed(result, ArtifactMetadata)

    def publish_fact(
        self, project_id: str, step_id: str, description: str, kind: str,
        source_fact_ids: list[str], artifact_ids: list[str], identity: ExecuteIdentity,
        idempotency_key: str, test_result: str | None = None, test: dict | None = None,
        **kwargs,
    ) -> ApiResult:
        body = {
            "description": description, "kind": kind, "source_fact_ids": source_fact_ids,
            "artifact_ids": artifact_ids,
        }
        if test_result is not None:
            body["test_result"] = test_result
        if test is not None:
            body["test"] = test
        result = self._request_json(
            "POST", f"/projects/{project_id}/steps/{step_id}/facts", body,
            identity.request_headers() | {"Idempotency-Key": idempotency_key}, **kwargs,
        )
        return self._typed(result, Fact)

    def create_finding(
        self, project_id: str, step_id: str | None, fact_id: str | None, kind: str,
        severity: str, title: str, description: str, location: str | None,
        verification: str | None = None, verification_detail: str | None = None,
        evidence_artifact_id: str | None = None,
    ) -> ApiResult:
        payload = {
            "step_id": step_id, "fact_id": fact_id, "kind": kind, "severity": severity,
            "title": title, "description": description, "location": location,
            "verification": verification, "verification_detail": verification_detail,
        }
        if evidence_artifact_id is not None:
            payload["evidence_artifact_id"] = evidence_artifact_id
        result = self._request_json(
            "POST", f"/projects/{project_id}/findings",
            payload,
            None,
        )
        return self._typed(result, Finding)

    def create_capability(
        self, project_id: str, type: str, value_ref: str, scope: str | None = None,
        source_fact_id: str | None = None,
    ) -> ApiResult:
        result = self._request_json(
            "POST", f"/projects/{project_id}/capabilities",
            {
                "type": type, "value_ref": value_ref, "scope": scope,
                "source_fact_id": source_fact_id,
            },
            None,
        )
        return self._typed(result, Capability)

    def list_capabilities(self, project_id: str) -> list[Capability]:
        result = self._request_json(
            "GET", f"/projects/{project_id}/capabilities", None, None,
        )
        if not result.ok:
            raise ProtocolError(result.status_code)
        return [Capability.model_validate(item) for item in result.data]

    def finish_step(
        self, project_id: str, step_id: str, outcome_fact_id: str,
        identity: ExecuteIdentity, idempotency_key: str, **kwargs,
    ) -> ApiResult:
        result = self._request_json(
            "POST", f"/projects/{project_id}/steps/{step_id}/finish",
            {"outcome_fact_id": outcome_fact_id},
            identity.request_headers() | {"Idempotency-Key": idempotency_key}, **kwargs,
        )
        return self._typed(result, Step)

    def get_artifact_metadata(self, project_id: str, artifact_id: str, **kwargs) -> ArtifactMetadata:
        result = self._request_json("GET", f"/projects/{project_id}/artifacts/{artifact_id}", None, None, **kwargs)
        if not result.ok:
            raise ProtocolError(result.status_code)
        return ArtifactMetadata.model_validate(result.data)

    def get_artifact_content(self, project_id: str, artifact_id: str, **kwargs) -> bytes:
        guard = kwargs.pop("send_guard", None)
        if guard:
            guard()
        headers = {}
        if self.internal_token:
            headers["X-Cairn-Internal-Token"] = self.internal_token
        try:
            response = self._session().get(
                self.base_url + f"/projects/{project_id}/artifacts/{artifact_id}/content",
                headers=headers,
                timeout=kwargs.get("timeout") or self._default_timeout,
                allow_redirects=kwargs.get("allow_redirects", False),
                stream=True,
            )
        except requests.RequestException as exc:
            raise ProtocolError(599, str(exc)) from exc
        try:
            if response.status_code >= 300:
                raise ProtocolError(response.status_code)
            return b"".join(response.iter_content(chunk_size=64 * 1024))
        finally:
            response.close()

    def create_step(self, project_id: str, from_ids: list[str], description: str, creator: str, *, goal_id=None, priority=0) -> ApiResult:
        return self._typed(self._request_json(
            "POST", f"/projects/{project_id}/steps",
            {"from": from_ids, "description": description, "creator": creator,
             "goal_id": goal_id, "priority": priority}, None,
        ), Step)

    def update_step(self, project_id: str, step_id: str, **changes) -> ApiResult:
        return self._typed(self._request_json(
            "PATCH", f"/projects/{project_id}/steps/{step_id}", changes, None,
        ), Step)

    def create_goal(self, project_id: str, description: str, creator: str, *, parent_goal_id=None, priority=0) -> ApiResult:
        return self._request_json(
            "POST", f"/projects/{project_id}/goals",
            {"description": description, "creator": creator, "parent_goal_id": parent_goal_id,
             "priority": priority}, None,
        )

    def complete_goal(self, project_id: str, goal_id: str, from_ids: list[str], description: str, worker: str) -> ApiResult:
        return self._request_json(
            "POST", f"/projects/{project_id}/goals/{goal_id}/complete",
            {"from": from_ids, "description": description, "worker": worker}, None,
        )

    def delete_goal(self, project_id: str, goal_id: str) -> ApiResult:
        return self._request_json("DELETE", f"/projects/{project_id}/goals/{goal_id}", None, None)

    def commit_decide(
        self,
        project_id: str,
        worker: str,
        mutations: dict[str, Any],
        *,
        identity: DecisionIdentity | None = None,
    ) -> ApiResult:
        body: dict[str, Any] = {
            "worker": worker,
            "steps": mutations.get("steps", []),
            "step_updates": mutations.get("step_updates", []),
            "sub_goals": mutations.get("sub_goals", []),
        }
        headers = identity.request_headers() if identity is not None else None
        return self._request_json("POST", f"/projects/{project_id}/decide/commit", body, headers)

    def release_decide(
        self,
        project_id: str,
        worker: str,
        *,
        identity: DecisionIdentity | None = None,
        status: str | None = None,
    ) -> ApiResult:
        body: dict[str, Any] = {"worker": worker}
        if status is not None:
            body["status"] = status
        headers = identity.request_headers() if identity is not None else None
        return self._request_json("POST", f"/projects/{project_id}/decide/release", body, headers)

    def report_scheduler_state(self, state: dict) -> ApiResult:
        return self._request_json("POST", "/scheduler/state", state, None)

    def expire_stale_executions(self) -> ApiResult:
        """Ask the server to expire stale execution leases and free steps."""
        return self._request_json("POST", "/executions/expire-stale", None, None)
