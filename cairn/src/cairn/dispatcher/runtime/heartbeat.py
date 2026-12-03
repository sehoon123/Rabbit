from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone

from cairn.dispatcher.protocol.client import (
    ApiResult,
    CairnClient,
    DecisionIdentity,
    ExecuteIdentity,
    validate_execute_heartbeat_response,
)
from cairn.dispatcher.runtime.process import ExecProcess
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED, project_review_refusal


LOG = logging.getLogger(__name__)
HEARTBEAT_FAILURE_GRACE_MULTIPLIER = 2
_AUTHORITY_REJECTION_DETAILS = {
    403: {
        "Decision automation requires authenticated host authority",
        "Execute heartbeat requires authenticated host authority",
        "Project is stopped",
        "Project is completed",
    },
    409: {
        "Decision identity is not current",
        "Decision identity is not owned by this host",
        "Execute identity is not current",
        "Project decide is not currently claimed",
    },
}


@dataclass(slots=True)
class HeartbeatFailure:
    status_code: int | None
    text: str
    uncertain: bool = False
    data: object = None
    local_review_block: bool = False

    @property
    def project_review_required(self) -> bool:
        return self.local_review_block or project_review_refusal(self.status_code, self.data) is not None


def is_definitive_heartbeat_rejection(result: ApiResult | HeartbeatFailure) -> bool:
    """Conflict status alone can also mean heartbeat receipt storage failed."""
    if project_review_refusal(result.status_code, result.data) is not None:
        return True
    details = _AUTHORITY_REJECTION_DETAILS.get(result.status_code)
    if result.uncertain or details is None or type(result.data) is not dict or set(result.data) != {"detail"}:
        return False
    detail = result.data["detail"]
    return type(detail) is str and detail in details


class HeartbeatLease:
    def __init__(
        self,
        heartbeat: Callable[[], ApiResult],
        scope: str,
        worker_name: str,
        interval: int,
        *,
        project_review_required: Callable[[], bool] | None = None,
    ):
        self._heartbeat = heartbeat
        self._project_review_required = project_review_required
        self._scope = scope
        self._worker_name = worker_name
        self._interval = interval
        self._process: ExecProcess | None = None
        self._failure: HeartbeatFailure | None = None
        self._last_success_at = time.monotonic()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, daemon=True)

    @classmethod
    def for_step(
        cls,
        client: CairnClient,
        project_id: str,
        step_id: str,
        worker_name: str,
        identity: ExecuteIdentity,
        interval: int,
        *,
        project_review_required: Callable[[], bool] | None = None,
    ) -> "HeartbeatLease":
        def heartbeat() -> ApiResult:
            # The direct project-scoped POST and globally unique execution fence
            # bind the project; the returned Step binds the remaining claim fields.
            result = client.step_heartbeat(project_id, step_id, worker_name, identity)
            if result.ok:
                try:
                    renewed = validate_execute_heartbeat_response(
                        result.data, result.headers, step_id=step_id, worker=worker_name, identity=identity,
                    )
                    if result.status_code != 200 or datetime.fromisoformat(renewed.lease_expires_at) <= datetime.now(timezone.utc):
                        raise ValueError("no current heartbeat renewal")
                except ValueError:
                    return ApiResult(result.status_code, text="Invalid Execute heartbeat response", uncertain=True)
            return result

        return cls(
            heartbeat=heartbeat,
            scope=f"project={project_id} step={step_id}",
            worker_name=worker_name,
            interval=interval,
            project_review_required=project_review_required,
        )

    @classmethod
    def for_intent(
        cls,
        client: CairnClient,
        project_id: str,
        intent_id: str,
        worker_name: str,
        identity: ExecuteIdentity,
        interval: int,
    ) -> "HeartbeatLease":
        return cls.for_step(client, project_id, intent_id, worker_name, identity, interval)

    @classmethod
    def for_decision(
        cls,
        client: CairnClient,
        project_id: str,
        worker_name: str,
        identity: DecisionIdentity,
        interval: int,
        *,
        project_review_required: Callable[[], bool] | None = None,
    ) -> "HeartbeatLease":
        return cls(
            heartbeat=lambda: client.heartbeat_decision(
                project_id, worker_name, identity,
            ),
            scope=f"project={project_id} decision={identity.execution_id}",
            worker_name=worker_name,
            interval=interval,
            project_review_required=project_review_required,
        )

    @classmethod
    def for_decide(cls, client: CairnClient, project_id: str,
                   worker_name: str, interval: int) -> "HeartbeatLease":
        """Compatibility heartbeat for callers still using /decide leases."""
        return cls(
            heartbeat=lambda: client.decide_heartbeat(project_id, worker_name),
            scope=f"project={project_id} decide",
            worker_name=worker_name,
            interval=interval,
        )

    @classmethod
    def for_reason(cls, client: CairnClient, project_id: str,
                   worker_name: str, interval: int) -> "HeartbeatLease":
        return cls.for_decide(client, project_id, worker_name, interval)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=1)

    def attach_process(self, process: ExecProcess | None) -> None:
        with self._lock:
            self._process = process
            if process is not None and self._failure is not None:
                # Latch the process-local veto before exposing the attachment.
                process.kill()

    @property
    def failure(self) -> HeartbeatFailure | None:
        with self._lock:
            return self._failure

    def admit(self) -> bool:
        """Require a successful synchronous heartbeat; admission has no grace period."""
        if self.failure is not None:
            return False
        result = self._send_heartbeat()
        if result is None:
            return False
        if not result.ok or result.status_code != 200:
            self._fail(result.status_code or None, result.text, uncertain=result.uncertain, data=result.data)
            return False
        return not self._stop_for_project_review() and self.failure is None

    def _stop_for_project_review(self) -> bool:
        if self._project_review_required is not None and self._project_review_required():
            self._fail(None, PROJECT_REVIEW_REQUIRED, local_review_block=True)
            return True
        return False

    def _send_heartbeat(self) -> ApiResult | None:
        if self._stop_for_project_review():
            return None
        try:
            result = self._heartbeat()
        except Exception as exc:
            LOG.error("Heartbeat callback failed scope=%s type=%s", self._scope, type(exc).__name__)
            self._fail(None, "heartbeat callback failed")
            return None
        if result.ok:
            self._last_success_at = time.monotonic()
        return result

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            result = self._send_heartbeat()
            if result is None:
                return
            if result.ok:
                continue
            if is_definitive_heartbeat_rejection(result):
                self._fail(result.status_code, result.text, data=result.data)
                return
            elapsed = time.monotonic() - self._last_success_at
            grace_seconds = max(float(self._interval), float(self._interval * HEARTBEAT_FAILURE_GRACE_MULTIPLIER))
            LOG.warning(
                "心跳瞬时失败 scope=%s 工人=%s 状态=%s 已过=%.1f秒 宽限=%.1f秒",
                self._scope, self._worker_name, result.status_code, elapsed, grace_seconds,
            )
            if elapsed < grace_seconds:
                continue
            self._fail(result.status_code or None, result.text, uncertain=result.uncertain, data=result.data)
            return

    def _fail(
        self, status_code: int | None, text: str, *, uncertain: bool = False,
        data: object = None, local_review_block: bool = False,
    ) -> None:
        with self._lock:
            if self._failure is not None:
                return
            process = self._process
            # Forward under the publication lock so a recorded lease failure can
            # never precede the process-local launch veto.
            if process is not None:
                try:
                    process.kill()
                except Exception:
                    LOG.exception("Failed to forward heartbeat lease failure to process")
            self._failure = HeartbeatFailure(
                status_code, text, uncertain=uncertain, data=data, local_review_block=local_review_block,
            )
        LOG.warning(
            "心跳失败 scope=%s 工人=%s 状态=%s",
            self._scope, self._worker_name, status_code,
        )
