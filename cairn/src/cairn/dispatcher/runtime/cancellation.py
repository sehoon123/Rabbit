from __future__ import annotations

import threading

from cairn.dispatcher.runtime.process import ExecProcess


class TaskCancellation:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._process: ExecProcess | None = None
        self._reason: str | None = None

    def attach_process(self, process: ExecProcess | None) -> None:
        with self._lock:
            self._process = process
            reason = self._reason
        if process is not None and reason is not None:
            process.cancel(reason)

    def cancel(self, reason: str) -> bool:
        with self._lock:
            already_cancelled = self._reason is not None
            if not already_cancelled:
                self._reason = reason
            effective_reason = self._reason
            process = self._process
        if not already_cancelled and process is not None and effective_reason is not None:
            process.cancel(effective_reason)
        return not already_cancelled

    @property
    def is_cancelled(self) -> bool:
        return self.reason is not None

    @property
    def reason(self) -> str | None:
        with self._lock:
            return self._reason
