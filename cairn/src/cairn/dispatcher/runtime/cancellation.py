from __future__ import annotations

from collections.abc import Callable
import logging
import threading

from cairn.dispatcher.runtime.process import ExecProcess
from cairn.dispatcher.runtime.project_review import PROJECT_REVIEW_REQUIRED


LOG = logging.getLogger(__name__)


class TaskCancellation:
    def __init__(
        self,
        *,
        shutdown_requested: Callable[[], bool] | None = None,
        project_review_required: Callable[[], bool] | None = None,
    ) -> None:
        self._lock = threading.Lock()
        self._process: ExecProcess | None = None
        self._reason: str | None = None
        self._shutdown_requested = shutdown_requested
        self._project_review_required = project_review_required

    @property
    def shutdown_requested(self) -> bool:
        return self._shutdown_requested is not None and self._shutdown_requested()

    @property
    def project_review_required(self) -> bool:
        return self._project_review_required is not None and self._project_review_required()

    def _reason_locked(self) -> str | None:
        if self._reason is not None:
            return self._reason
        if self.project_review_required:
            return PROJECT_REVIEW_REQUIRED
        return "dispatcher_shutdown" if self.shutdown_requested else None

    def attach_process(self, process: ExecProcess | None) -> None:
        with self._lock:
            self._process = process
            reason = self._reason_locked()
            if process is not None and reason is not None:
                # Latch the process-local veto before exposing the attachment.
                process.cancel(reason)

    def cancel(self, reason: str) -> bool:
        with self._lock:
            already_cancelled = self._reason is not None
            if already_cancelled and reason == PROJECT_REVIEW_REQUIRED:
                return False
            process = self._process
            # Forward under the same publication lock. Final process release and
            # process.cancel() then race on the process lock with no state where
            # cancellation is published but the launch veto is not latched.
            if process is not None:
                try:
                    process.cancel(self._reason or reason)
                except Exception:
                    LOG.exception("Failed to forward task cancellation to process")
            if not already_cancelled:
                self._reason = reason
            return not already_cancelled

    def force_stop(self) -> None:
        with self._lock:
            if self._process is not None:
                self._process.kill()

    @property
    def is_cancelled(self) -> bool:
        return self.reason is not None

    @property
    def reason(self) -> str | None:
        with self._lock:
            return self._reason_locked()
