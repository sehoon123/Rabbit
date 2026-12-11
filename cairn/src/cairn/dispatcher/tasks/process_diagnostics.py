from __future__ import annotations

import logging

from cairn.dispatcher.runtime.process import ProcessResult


STDERR_TAIL_CHARS = 500


def log_nonzero_process_result(
    logger: logging.Logger,
    *,
    task: str,
    project_id: str,
    result: ProcessResult,
    step_id: str | None = None,
) -> None:
    if result.returncode == 0:
        return
    logger.warning(
        "worker subprocess failed task=%s project=%s step=%s returncode=%d "
        "timed_out=%s cancelled=%s stderr_tail=%r",
        task,
        project_id,
        step_id or "-",
        result.returncode,
        result.timed_out,
        result.cancelled,
        result.stderr[-STDERR_TAIL_CHARS:],
    )
