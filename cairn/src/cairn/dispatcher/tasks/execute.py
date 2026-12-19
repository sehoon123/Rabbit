from __future__ import annotations

import logging
import math
import os
import re
import time
import uuid

from cairn.dispatcher.contracts import parse_json_output, validate_execute_payload
from cairn.dispatcher.output_parser import (
    apply_closing_delimiters,
    required_closing_delimiters,
    serialization_diagnostic,
)
from cairn.dispatcher.prompting import load_prompt, render_prompt
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.session_export import (
    PENDING_STATE_ACTIVE,
    canonical_container_session_dir,
    complete_task_export,
    write_pending,
)
from cairn.dispatcher.tasks.process_diagnostics import log_nonzero_process_result
from cairn.dispatcher.workers.base import invoke_driver_build
from cairn.dispatcher.workers.registry import get_driver


LOG = logging.getLogger(__name__)
MAX_FACT_DESCRIPTION = 4000
MAX_FALLBACK_FACT_DESCRIPTION = 8000
VALID_CAPABILITY_TYPES = {"credential", "token", "session", "host_access", "key", "exploit", "other"}
EXECUTE_DEFAULT_BASH_TIMEOUT_MAX_SECONDS = 600
EXECUTE_NO_PROGRESS_SECONDS = 720.0
EXECUTE_NO_PROGRESS_HEADROOM_SECONDS = 60.0
TRANSIENT_RETRY_DELAYS = (0.5, 1.5)
_ARTIFACT_ID = re.compile(r"^art_[0-9a-f]{32}$")


def _is_transient_api_error(result) -> bool:
    if getattr(result, "ok", False):
        return False
    status = getattr(result, "status_code", None)
    return bool(getattr(result, "uncertain", False)) or (
        isinstance(status, int) and status >= 500
    )


def _retry_transient(fn, *, attempts: int = 3, delays: tuple[float, ...] = TRANSIENT_RETRY_DELAYS):
    result = fn()
    for attempt in range(1, attempts):
        if not _is_transient_api_error(result):
            return result
        delay = delays[min(attempt - 1, len(delays) - 1)] if delays else 0.0
        if delay > 0:
            time.sleep(delay)
        result = fn()
    return result


def _resolve_execute_timeout_bounds(
    env: dict[str, str],
) -> tuple[dict[str, str], float]:
    """Ensure sync bash hard cap stays strictly below the no-progress watchdog."""
    raw_max = env.get("CAIRN_BASH_TIMEOUT_MAX_SECONDS")
    bash_max: float | None = None
    if raw_max is not None and "_" not in str(raw_max):
        try:
            parsed = float(raw_max)
            if math.isfinite(parsed) and parsed > 0:
                bash_max = parsed
        except (TypeError, ValueError):
            bash_max = None
    if bash_max is None:
        bash_max = float(EXECUTE_DEFAULT_BASH_TIMEOUT_MAX_SECONDS)
        env["CAIRN_BASH_TIMEOUT_MAX_SECONDS"] = str(EXECUTE_DEFAULT_BASH_TIMEOUT_MAX_SECONDS)
    no_progress_seconds = max(
        EXECUTE_NO_PROGRESS_SECONDS,
        bash_max + EXECUTE_NO_PROGRESS_HEADROOM_SECONDS,
    )
    return env, no_progress_seconds


_NEGATIVE_CAPABILITY_BOOL_KEYS: frozenset[str] = frozenset({
    "acquired", "obtained", "verified", "confirmed", "valid", "found", "success", "active", "available",
})
_NEGATIVE_CAPABILITY_STATUS_KEYS: frozenset[str] = frozenset({
    "status", "state", "verification", "result",
})
_NEGATIVE_CAPABILITY_STATUS_VALUES: frozenset[str] = frozenset({
    "unverified", "pending", "failed", "not_found", "not_acquired", "not_obtained",
    "missing", "none", "revoked", "expired", "blocked", "denied", "inactive",
    "candidate", "negative", "false", "unknown",
})
_NEGATIVE_CAPABILITY_VALUE_STRINGS: frozenset[str] = frozenset({
    "", "none", "null", "n/a", "unknown", "not found", "not acquired", "not obtained",
    "pending", "missing", "미획득", "미발견", "없음",
})


def _is_negative_or_unverified_capability(acquired: dict) -> bool:
    """Return True when structured metadata explicitly marks a capability as unacquired or unverified."""
    for key in _NEGATIVE_CAPABILITY_BOOL_KEYS:
        if key not in acquired:
            continue
        val = acquired[key]
        if val is False:
            return True
        if isinstance(val, str) and val.strip().lower() in {"false", "no", "0"}:
            return True
    for key in _NEGATIVE_CAPABILITY_STATUS_KEYS:
        if key not in acquired:
            continue
        val = acquired[key]
        if isinstance(val, str):
            norm = "_".join(val.strip().lower().replace("-", "_").split())
            if (
                norm in _NEGATIVE_CAPABILITY_STATUS_VALUES
                or norm.startswith("unverified")
                or norm.startswith("not_")
            ):
                return True
    if "value" in acquired:
        raw_val = acquired["value"]
        if raw_val is None:
            return True
        if isinstance(raw_val, str):
            norm_val = " ".join(raw_val.strip().lower().split())
            if norm_val in _NEGATIVE_CAPABILITY_VALUE_STRINGS:
                return True
    return False


def _optional_str(value: object) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    return None


def _normalize_capability_scope(scope: str | None) -> str | None:
    if not isinstance(scope, str):
        return None
    collapsed = " ".join(scope.strip().split())
    return collapsed or None


def _commit_capabilities(
    client, project, step, fact_id: str, acquired_items: list[dict],
) -> None:
    """Validate, deduplicate intra-step, and commit explicitly acquired capabilities."""
    seen_step_caps: set[tuple[object, ...]] = set()
    for acquired in acquired_items:
        if _is_negative_or_unverified_capability(acquired):
            LOG.info(
                "skipping unverified/negative capability entry project=%s step=%s scope=%s",
                project.project.id, step.id, str(acquired.get("scope", ""))[:80],
            )
            continue
        raw_cap_type = acquired.get("type", "other")
        cap_type = (
            raw_cap_type
            if isinstance(raw_cap_type, str) and raw_cap_type in VALID_CAPABILITY_TYPES
            else "other"
        )
        scope = _normalize_capability_scope(_optional_str(acquired.get("scope")))
        value_ref = _optional_str(acquired.get("value_ref")) or fact_id
        dedup_key: tuple[object, ...] = (
            (cap_type, scope.lower())
            if scope is not None
            else (cap_type, None, value_ref)
        )
        if dedup_key in seen_step_caps:
            continue
        seen_step_caps.add(dedup_key)

        try:
            result = _retry_transient(
                lambda ct=cap_type, vr=value_ref, sc=scope: client.create_capability(
                    project.project.id, ct, vr, sc, fact_id,
                )
            )
            if getattr(result, "status_code", None) == 422:
                result = _retry_transient(
                    lambda ct=cap_type, sc=scope: client.create_capability(
                        project.project.id, ct, fact_id, sc, fact_id,
                    )
                )
            if not result.ok:
                LOG.warning(
                    "capability commit failed project=%s step=%s error=%s",
                    project.project.id, step.id, str(getattr(result, "text", ""))[:100],
                )
        except Exception as exc:
            LOG.warning(
                "capability commit error project=%s step=%s error=%s",
                project.project.id, step.id, exc,
            )


def _materialize_artifact(
    manager, container: str, project_id: str, artifact_id: str, content: str,
) -> bool:
    try:
        if _ARTIFACT_ID.fullmatch(artifact_id) is None:
            raise ValueError("artifact id does not match the server format")
        relative_path = f"artifact/{artifact_id}"
        path = manager.workspace_file_path(container, relative_path)
        if path is None:
            LOG.info(
                "artifact workspace materialization unsupported project=%s artifact=%s",
                project_id, artifact_id,
            )
            return False
        manager.write_text_file(container, path, content)
        return True
    except Exception as exc:
        LOG.warning(
            "artifact workspace materialization failed project=%s artifact=%s error=%s:%s",
            project_id, artifact_id, type(exc).__name__, str(exc)[:200],
        )
        return False


def _store_long_description(
    client,
    manager,
    container: str,
    project_id: str,
    description: str,
    identity: ExecuteIdentity,
) -> tuple[str, str | None]:
    if len(description) <= MAX_FACT_DESCRIPTION:
        return description, None
    artifact_result = client.register_artifact(
        project_id,
        "tool_output",
        "text/markdown",
        description.encode("utf-8"),
        "none",
        {"source": "model_response"},
        identity,
        "artifact-" + uuid.uuid4().hex,
    )
    if not artifact_result.ok:
        if len(description) > MAX_FALLBACK_FACT_DESCRIPTION:
            return description[:MAX_FALLBACK_FACT_DESCRIPTION] + "\n[Output truncated: artifact registration failed]", None
        return description, None
    artifact_id = artifact_result.data.artifact_id
    materialized = _materialize_artifact(
        manager, container, project_id, artifact_id, description,
    )
    reference = (
        f"artifact/{artifact_id}" if materialized else f"artifact id {artifact_id}"
    )
    return description[:MAX_FACT_DESCRIPTION] + f"\n[Full output: {reference}]", artifact_id


def _is_salvageable_narrative(text: str) -> bool:
    """Return True when raw assistant text contains real findings/narrative worth keeping
    rather than a tiny truncated JSON stub like '{"accepted":true'.
    """
    stripped = text.strip()
    if len(stripped) < 40:
        return False
    # If the output is purely an incomplete JSON prefix with no prose, don't store garbage.
    if stripped.startswith("{") and len(stripped) < 120 and "\n" not in stripped:
        return False
    return True


def _try_parse_execute_json(text: str) -> tuple[str, dict | None] | None:
    """Parse Execute JSON with guarded 1-4 closing-delimiter completion."""
    try:
        return validate_execute_payload(parse_json_output(text))
    except (ValueError, KeyError, TypeError):
        pass

    suffix = required_closing_delimiters(text)
    if suffix is not None and 1 <= len(suffix) <= 4:
        try:
            return validate_execute_payload(
                parse_json_output(apply_closing_delimiters(text, suffix))
            )
        except (ValueError, KeyError, TypeError):
            pass
    return None


def _looks_like_damaged_json_envelope(text: str) -> bool:
    stripped = text.lstrip()
    return (
        stripped.startswith("{")
        or '"accepted"' in stripped
        or "```json" in stripped.lower()
    )


def _run_pi_finalize_step(
    driver,
    manager,
    container: str,
    worker,
    env: dict[str, str],
    watch_dir: str | None,
    command,
    result,
    prompt: str,
    heartbeat,
    cancellation,
    project_id: str,
    step_id: str,
    *,
    execution_id: str | None = None,
    timeout_seconds: int,
    log_label: str,
    narrative_prefix: str | None = None,
    allow_repair: bool = False,
    writer_state: dict | None = None,
) -> tuple[str, dict | None] | None:
    """Run a bounded read-only Pi finalize turn on the active session to repair or salvage output."""
    extract_session = getattr(driver, "extract_session", None)
    if (
        getattr(driver, "type_name", None) != "pi"
        or not callable(extract_session)
        or (cancellation is not None and cancellation.is_cancelled)
    ):
        return None
    session_id = extract_session(getattr(command, "session", None), result.stdout, result.stderr)
    if not session_id:
        return None
    try:
        build_fn = getattr(driver, "build_finalize", driver.build_decide)
        fin_cmd = invoke_driver_build(
            build_fn,
            worker,
            prompt,
            session_id,
            project_id=project_id,
            execution_id=execution_id,
        )
        if (
            getattr(driver, "type_name", None) == "pi"
            and getattr(driver, "local", None) is False
            and execution_id is not None
        ):
            expected_session_dir = canonical_container_session_dir(project_id, execution_id)
            if getattr(fin_cmd, "session_dir", None) != expected_session_dir:
                raise ValueError("finalize session path mismatch")
        for file_path, file_content in (getattr(fin_cmd, "files", None) or {}).items():
            manager.write_text_file(container, file_path, file_content)
        fin_env = {**env, **(getattr(fin_cmd, "env", None) or {})}
        fin_kwargs: dict[str, object] = {
            "timeout_seconds": timeout_seconds,
            "heartbeat_callback": heartbeat,
            "no_progress_seconds": float(timeout_seconds),
            "watch_dir": getattr(fin_cmd, "watch_dir", watch_dir),
        }
        fin_stdin = getattr(fin_cmd, "stdin_text", None)
        if fin_stdin is not None:
            fin_kwargs["stdin_text"] = fin_stdin
        fin_proc = manager.build_exec_process(container, fin_env, fin_cmd.argv, **fin_kwargs)
        if cancellation is not None:
            cancellation.attach_process(fin_proc)
        if writer_state is not None:
            writer_state["confirmed"] = False
        try:
            fin_proc.start()
            try:
                fin_res = fin_proc.communicate(timeout=timeout_seconds + 15)
            except Exception:
                try:
                    fin_proc.kill()
                except Exception:
                    pass
                raise
        except Exception:
            try:
                fin_proc.kill()
            except Exception:
                pass
            raise
        if writer_state is not None:
            writer_state["confirmed"] = True
        if fin_res.cancelled or (cancellation is not None and cancellation.is_cancelled):
            return "cancelled", None
        if fin_res.returncode == 0 and not fin_res.timed_out:
            fin_stop_reason = _pi_last_assistant_stop_reason(
                driver, getattr(fin_res, "stdout", "") or "",
            )
            fin_answer = driver.extract_response_text(fin_res.stdout, fin_res.stderr)
            recovered = _try_parse_execute_json(fin_answer)
            if recovered is None:
                if (
                    allow_repair
                    and fin_stop_reason != "toolUse"
                    and _looks_like_damaged_json_envelope(fin_answer)
                    and (cancellation is None or not cancellation.is_cancelled)
                ):
                    if callable(heartbeat):
                        try:
                            heartbeat()
                        except Exception:
                            pass
                    if cancellation is not None and cancellation.is_cancelled:
                        return "cancelled", None
                    diagnostic = serialization_diagnostic(fin_answer)
                    repair_prompt = (
                        f"Your previous JSON wrap-up could not be parsed ({diagnostic}). "
                        "Re-emit that exact wrap-up as ONE valid single-line JSON object — escape "
                        "every interior double quote as \\\" and every newline as \\n, preserving "
                        "all raw evidence, commands, credentials, findings, and acquired "
                        "capabilities verbatim without masking."
                    )
                    repaired = _run_pi_finalize_step(
                        driver, manager, container, worker, env, watch_dir,
                        command, result, repair_prompt, heartbeat, cancellation,
                        project_id, step_id,
                        execution_id=execution_id,
                        timeout_seconds=min(60, timeout_seconds),
                        log_label=f"{log_label} json repair",
                        narrative_prefix=None,
                        allow_repair=False,
                        writer_state=writer_state,
                    )
                    if repaired is not None:
                        return repaired
                    if cancellation is not None and cancellation.is_cancelled:
                        return "cancelled", None
                if (
                    narrative_prefix is not None
                    and fin_stop_reason != "toolUse"
                    and _is_salvageable_narrative(fin_answer)
                ):
                    recovered = ("fact", {
                        "description": narrative_prefix + fin_answer.strip(),
                        "test_result": "inconclusive",
                    })
                else:
                    raise ValueError(f"{log_label} output could not be parsed")
            LOG.info(
                "execute %s succeeded project=%s step=%s",
                log_label, project_id, step_id,
            )
            return recovered
    except Exception as exc:
        LOG.warning(
            "execute %s failed project=%s step=%s reason=%s",
            log_label, project_id, step_id, type(exc).__name__,
        )
    return None


def _parse_or_recover_execute_answer(
    driver,
    manager,
    container: str,
    worker,
    env: dict[str, str],
    watch_dir: str | None,
    command,
    result,
    answer: str,
    heartbeat,
    cancellation,
    project_id: str,
    step_id: str,
    *,
    execution_id: str | None = None,
    writer_state: dict | None = None,
) -> tuple[str, dict | None]:
    initial_exc: Exception | None = None
    try:
        return validate_execute_payload(parse_json_output(answer))
    except (ValueError, KeyError, TypeError) as exc:
        initial_exc = exc

    diagnostic = serialization_diagnostic(answer)
    LOG.warning(
        "execute output validation diagnostic project=%s step=%s diagnostic=%s",
        project_id, step_id, diagnostic,
    )

    # 1) Multi-brace closing-delimiter completion (up to 4 missing closers).
    suffix = required_closing_delimiters(answer)
    if suffix is not None and 1 <= len(suffix) <= 4:
        try:
            recovered = validate_execute_payload(
                parse_json_output(apply_closing_delimiters(answer, suffix))
            )
            LOG.info(
                "execute delimiter completion appended project=%s step=%s count=%d",
                project_id, step_id, len(suffix),
            )
            return recovered
        except (ValueError, KeyError, TypeError) as completion_exc:
            LOG.warning(
                "execute delimiter completion failed project=%s step=%s error=%s",
                project_id, step_id, type(completion_exc).__name__,
            )

    # 2) One-shot Pi --session format repair when a real Pi session exists.
    repair_prompt = (
        f"Your previous answer could not be parsed as valid JSON (diagnostic: {diagnostic}). "
        "Return ONE valid single-line JSON object (escape newlines as \\n and quotes as \\\", "
        "matching the Goal language for narratives while preserving all commands, credentials, "
        "tokens, outputs, findings, and acquired capabilities verbatim, never masked): "
        '{"accepted": true, "data": {"description": "...", '
        '"test_result": "supported|not_observed|inconclusive|execution_error", '
        '"test": {"key": "...", "question": "...", "method": "...", "condition_fact_ids": ["f001"]}, '
        '"findings": [{"kind": "...", "title": "...", "severity": "...", "location": "...", '
        '"description": "...", "verification": "...", "verification_detail": "..."}], '
        '"acquired": [{"type": "...", "scope": "..."}]}}'
    )
    repaired = _run_pi_finalize_step(
        driver, manager, container, worker, env, watch_dir,
        command, result, repair_prompt, heartbeat, cancellation,
        project_id, step_id, execution_id=execution_id,
        timeout_seconds=60, log_label="session format repair",
        writer_state=writer_state,
    )
    if repaired is not None:
        return repaired

    if cancellation is not None and cancellation.is_cancelled:
        return "cancelled", None

    # 3) Lossless raw narrative fallback: never discard substantial work just because the
    # final JSON envelope was malformed (except when Pi stopped mid-tool-call with
    # stopReason == "toolUse", where text is only unexecuted pre-tool narration).
    last_stop_reason = _pi_last_assistant_stop_reason(driver, getattr(result, "stdout", "") or "")
    if last_stop_reason != "toolUse" and _is_salvageable_narrative(answer):
        LOG.warning(
            "execute raw text fallback preserved project=%s step=%s chars=%d",
            project_id, step_id, len(answer.strip()),
        )
        return "fact", {"description": answer.strip(), "test_result": "inconclusive"}

    assert initial_exc is not None
    raise initial_exc


def _pi_last_assistant_stop_reason(driver, stdout: str) -> str | None:
    """Return the stopReason of the final assistant message in Pi JSONL output, if available."""
    if getattr(driver, "type_name", None) != "pi" or not stdout:
        return None
    iter_events = getattr(driver, "_iter_events", None)
    if not callable(iter_events):
        return None
    last_reason: str | None = None
    try:
        for event in iter_events(stdout):
            candidates: list[dict] = []
            event_type = event.get("type")
            if event_type in {"message_end", "message", "turn_end"}:
                msg = event.get("message")
                if isinstance(msg, dict):
                    candidates.append(msg)
            elif event_type == "agent_end":
                msgs = event.get("messages")
                if isinstance(msgs, list):
                    candidates.extend(m for m in msgs if isinstance(m, dict))
            for msg in candidates:
                if msg.get("role") == "assistant":
                    reason = msg.get("stopReason")
                    last_reason = str(reason) if reason is not None else None
    except Exception:
        return None
    return last_reason


def _pi_has_completed_tool_work(driver, stdout: str) -> bool:
    """Return True if Pi JSONL stdout records at least one completed tool result."""
    if getattr(driver, "type_name", None) != "pi" or not stdout:
        return False
    iter_events = getattr(driver, "_iter_events", None)
    if not callable(iter_events):
        return False
    try:
        for event in iter_events(stdout):
            event_type = event.get("type")
            if event_type == "tool_execution_end":
                return True
            if event_type in {"message", "message_end"}:
                msg = event.get("message")
                if isinstance(msg, dict) and msg.get("role") == "toolResult":
                    return True
            elif event_type == "turn_end":
                tool_results = event.get("toolResults")
                if isinstance(tool_results, list) and tool_results:
                    return True
                msg = event.get("message")
                if isinstance(msg, dict) and msg.get("role") == "toolResult":
                    return True
            elif event_type == "agent_end":
                msgs = event.get("messages")
                if isinstance(msgs, list) and any(
                    isinstance(m, dict) and m.get("role") == "toolResult" for m in msgs
                ):
                    return True
    except Exception:
        return False
    return False


def _salvage_timed_out_execute(
    driver,
    manager,
    container: str,
    worker,
    env: dict[str, str],
    watch_dir: str | None,
    command,
    result,
    heartbeat,
    cancellation,
    project_id: str,
    step_id: str,
    *,
    execution_id: str | None = None,
    reason: str = "timeout",
    writer_state: dict | None = None,
) -> tuple[str, dict | None] | None:
    """Salvage confirmed work when a long-running Execute worker is interrupted.

    Runs a bounded read-only wrap-up on the existing Pi session (no bash tools) so
    minutes of active exploitation are synthesized into a real Fact + Findings
    instead of being discarded on outer timeout or a transient upstream provider error.
    """
    if cancellation is not None and cancellation.is_cancelled:
        return "cancelled", None

    # Proactively refresh lease and verify the step/project is still active before
    # spending up to 90s on a read-only session wrap-up.
    if callable(heartbeat):
        try:
            heartbeat()
        except Exception:
            pass
    if cancellation is not None and cancellation.is_cancelled:
        return "cancelled", None

    if reason == "provider_error":
        opening = "An upstream model/provider error interrupted execution before you returned your final answer. "
        narrative_prefix = "[Partial result: interrupted by upstream model error]\n"
    elif reason == "no_progress":
        opening = "Execution was interrupted after a prolonged idle period with no output. "
        narrative_prefix = "[Partial result: interrupted after prolonged inactivity]\n"
    else:
        opening = "The execution time limit was reached before you returned your final answer. "
        narrative_prefix = "[Partial result: execution time limit reached]\n"

    wrapup_prompt = (
        opening
        + "Concisely synthesize ALL newly confirmed evidence, credentials, tokens, "
        + "commands, outputs, workspace file paths, active tmux session names, and partial "
        + "progress from this session into ONE valid single-line JSON object (escape newlines "
        + "as \\n, match the Goal language for narratives, preserve all raw evidence verbatim "
        + "without masking). Emit in findings/acquired ONLY newly confirmed items from this step "
        + "(do not re-emit already-known assets; never put missing, pending, or unverified items in "
        + "acquired). Use test_result=\"supported\" ONLY if a key objective, finding, or capability "
        + "was directly confirmed; otherwise use \"inconclusive\"—or `not_observed` only where a "
        + "known-good control showed the probe could have detected it—and state what remains "
        + "undetermined. An interrupted call or missing result is not, by itself, evidence against "
        + "a hypothesis: "
        + '{"accepted": true, "data": {"description": "...", '
        + '"test_result": "supported|inconclusive", '
        + '"findings": [{"kind": "...", "title": "...", "severity": "...", "location": "...", '
        + '"description": "...", "verification": "...", "verification_detail": "..."}], '
        + '"acquired": [{"type": "...", "scope": "<target>:<service/role>"}]}}'
    )
    salvaged_wrapup = _run_pi_finalize_step(
        driver, manager, container, worker, env, watch_dir,
        command, result, wrapup_prompt, heartbeat, cancellation,
        project_id, step_id,
        execution_id=execution_id,
        timeout_seconds=90,
        log_label=f"{reason} session wrap-up",
        narrative_prefix=narrative_prefix,
        allow_repair=True,
        writer_state=writer_state,
    )
    if salvaged_wrapup is not None:
        return salvaged_wrapup

    if cancellation is not None and cancellation.is_cancelled:
        return "cancelled", None

    # Fallback: check if stdout already contains a usable final response or substantial narrative.
    # For Pi workers killed mid-tool-call (stopReason == "toolUse"), never conclude the
    # step from pre-tool intent narration; only accept a structured Cairn JSON payload.
    if reason != "provider_error" and result.stdout:
        last_stop_reason = _pi_last_assistant_stop_reason(driver, result.stdout)
        try:
            partial_answer = driver.extract_response_text(result.stdout, result.stderr)
            recovered = _try_parse_execute_json(partial_answer)
            if recovered is None:
                if last_stop_reason != "toolUse" and _is_salvageable_narrative(partial_answer):
                    recovered = ("fact", {
                        "description": narrative_prefix + partial_answer.strip(),
                        "test_result": "inconclusive",
                    })
                else:
                    return None
            LOG.info(
                "execute %s stdout salvage succeeded project=%s step=%s",
                reason, project_id, step_id,
            )
            return recovered
        except Exception:
            return None
    return None


def run_execute_task(config, client, manager, project, graph, step, worker, cancellation=None, *, identity: ExecuteIdentity) -> str:
    finished_successfully = False
    failure_reason: str | None = "process_error"
    container_mode = config.runtime.execution == "container"
    ledger_enabled = container_mode and bool(getattr(manager, "supports_session_ledger", False))
    container_name: str | None = None
    container_id: str | None = None
    pending_written = False
    export_completed = False
    writer_state: dict = {"confirmed": True}
    container: str | None = None
    try:
        prompt = render_prompt(load_prompt(config.runtime.prompt_group, "execute.md"), {
            "graph_yaml": graph, "step_id": step.id, "step_description": step.description,
        })
        LOG.info("cost component=prompt size=%d duration_ms=0", len(prompt.encode("utf-8")))
        driver = get_driver(worker.type, config.runtime.execution)
        command = invoke_driver_build(
            driver.build_execute,
            worker,
            prompt,
            driver.prepare_session(),
            project_id=project.project.id,
            execution_id=identity.execution_id,
        )
        if container_mode and getattr(driver, "type_name", None) == "pi" and getattr(driver, "local", None) is False:
            expected_session_dir = canonical_container_session_dir(
                project.project.id, identity.execution_id,
            )
            if getattr(command, "session_dir", None) != expected_session_dir:
                LOG.warning(
                    "execute session path mismatch project=%s step=%s execution=%s",
                    project.project.id, step.id, identity.execution_id,
                )
                return "failed"
        try:
            if ledger_enabled:
                container_name = manager.container_name(project.project.id)
                with manager.container_interlock(container_name):
                    manager.ensure_running(project.project.id)
                    container_id = manager.inspect_container_id(container_name)
                    write_pending(
                        project.project.id,
                        identity.execution_id,
                        container_name,
                        container_id,
                        state=PENDING_STATE_ACTIVE,
                    )
                    pending_written = True
                container = container_id
                writer_state["confirmed"] = True
            else:
                container = manager.ensure_running(project.project.id)
        except Exception:
            # No Pi writer was launched; do not consume the step's execute retry budget
            # for a container-startup/infrastructure failure (release as cancelled).
            failure_reason = None
            raise
        for file_path, file_content in (getattr(command, "files", None) or {}).items():
            manager.write_text_file(container, file_path, file_content)

        def heartbeat() -> None:
            response = client.heartbeat_step(
                project.project.id, step.id, worker.name, identity,
            )
            if not response.ok:
                LOG.warning(
                    "execute heartbeat failed project=%s step=%s status=%s",
                    project.project.id, step.id, response.status_code,
                )
                if response.status_code == 409 and cancellation is not None:
                    cancellation.cancel("execute lease lost")

        watch_dir = getattr(command, "watch_dir", None)
        stdin_text = getattr(command, "stdin_text", None)
        env = {**dict(worker.env), **(getattr(command, "env", None) or {})}
        env.pop("CAIRN_PI_SESSION_ROOT", None)
        env.pop("CAIRN_PI_SESSION_VOLUME", None)
        env.setdefault("CAIRN_API_BASE_URL", "http://127.0.0.1:8000")
        env["CAIRN_PROJECT_ID"] = project.project.id
        env["CAIRN_STEP_ID"] = step.id
        env["CAIRN_EXECUTION_ID"] = identity.execution_id
        env["CAIRN_GENERATION"] = str(identity.generation)
        internal_token = os.environ.get("CAIRN_INTERNAL_TOKEN")
        if internal_token:
            env["CAIRN_INTERNAL_TOKEN"] = internal_token
        # Always enforce the configured outer step timeout in both container and local modes
        # so a runaway loop can never hold a worker slot indefinitely.
        step_timeout = config.tasks.execute.timeout
        if step_timeout is not None and step_timeout > 0:
            env.setdefault("CAIRN_STEP_TIMEOUT_SECONDS", str(int(step_timeout)))
        env, no_progress_seconds = _resolve_execute_timeout_bounds(env)
        exec_kwargs: dict[str, object] = {
            "timeout_seconds": step_timeout,
            "heartbeat_callback": heartbeat,
            "no_progress_seconds": no_progress_seconds,
            "watch_dir": watch_dir,
        }
        if stdin_text is not None:
            exec_kwargs["stdin_text"] = stdin_text
        process = manager.build_exec_process(
            container,
            env,
            command.argv,
            **exec_kwargs,
        )
        model_started = time.perf_counter()
        if cancellation is not None:
            cancellation.attach_process(process)
        if ledger_enabled:
            writer_state["confirmed"] = False
        try:
            process.start()
            result = process.communicate(
                timeout=step_timeout + 15 if step_timeout is not None else None
            )
        except Exception:
            try:
                process.kill()
            except Exception:
                pass
            raise
        if ledger_enabled:
            writer_state["confirmed"] = True
        model_duration_ms = int((time.perf_counter() - model_started) * 1000)
        result_size = len((result.stdout + result.stderr).encode("utf-8"))
        LOG.info("cost component=model size=%d duration_ms=%d", result_size, model_duration_ms)
        log_nonzero_process_result(
            LOG,
            task="execute",
            project_id=project.project.id,
            step_id=step.id,
            result=result,
        )
        processing_started = time.perf_counter()
        try:
            salvaged_timeout: tuple[str, dict | None] | None = None
            if result.returncode != 0 or result.timed_out or result.cancelled or (
                cancellation is not None and cancellation.is_cancelled
            ):
                if result.cancelled or (cancellation is not None and cancellation.is_cancelled):
                    failure_reason = None
                    return "failed"
                timeout_killed = (
                    result.returncode == 137
                    and step_timeout is not None
                    and model_duration_ms >= step_timeout * 1000
                )
                is_outer_timeout = (
                    result.returncode == 124
                    or timeout_killed
                    or (result.timed_out and not getattr(result, "no_progress", False))
                )
                is_no_progress_with_work = (
                    result.timed_out
                    and getattr(result, "no_progress", False)
                    and _pi_has_completed_tool_work(driver, result.stdout)
                )
                is_mid_session_error = (
                    not is_outer_timeout
                    and not result.timed_out
                    and not getattr(result, "no_progress", False)
                    and _pi_has_completed_tool_work(driver, result.stdout)
                )
                if is_outer_timeout or is_mid_session_error or is_no_progress_with_work:
                    salvage_reason = (
                        "timeout"
                        if is_outer_timeout
                        else "no_progress"
                        if is_no_progress_with_work
                        else "provider_error"
                    )
                    salvaged_timeout = _salvage_timed_out_execute(
                        driver, manager, container, worker, env, watch_dir,
                        command, result, heartbeat, cancellation,
                        project.project.id, step.id,
                        execution_id=identity.execution_id,
                        reason=salvage_reason,
                        writer_state=writer_state if ledger_enabled else None,
                    )
                    if salvaged_timeout is not None and salvaged_timeout[0] == "cancelled":
                        failure_reason = None
                        return "failed"
                if salvaged_timeout is None:
                    if result.timed_out:
                        failure_reason = (
                            "no_progress_kill"
                            if getattr(result, "no_progress", False)
                            else "timeout"
                        )
                    elif result.returncode == 124 or timeout_killed:
                        failure_reason = "timeout"
                    else:
                        failure_reason = "process_error"
                    return "failed"
            envelope_valid = False
            try:
                if salvaged_timeout is not None:
                    kind, data = salvaged_timeout
                else:
                    try:
                        answer = driver.extract_response_text(result.stdout, result.stderr)
                    except RuntimeError as exc:
                        salvaged_error: tuple[str, dict | None] | None = None
                        if (
                            (cancellation is None or not cancellation.is_cancelled)
                            and _pi_has_completed_tool_work(driver, result.stdout)
                        ):
                            salvaged_error = _salvage_timed_out_execute(
                                driver, manager, container, worker, env, watch_dir,
                                command, result, heartbeat, cancellation,
                                project.project.id, step.id,
                                execution_id=identity.execution_id,
                                reason="provider_error",
                                writer_state=writer_state if ledger_enabled else None,
                            )
                        if salvaged_error is not None:
                            kind, data = salvaged_error
                        else:
                            if cancellation is not None and cancellation.is_cancelled:
                                failure_reason = None
                                return "failed"
                            failure_reason = "process_error"
                            LOG.warning(
                                "execute provider/driver failed project=%s step=%s reason=%s",
                                project.project.id, step.id, type(exc).__name__,
                            )
                            return "failed"
                    else:
                        kind, data = _parse_or_recover_execute_answer(
                            driver, manager, container, worker, env, watch_dir,
                            command, result, answer, heartbeat, cancellation,
                            project.project.id, step.id,
                            execution_id=identity.execution_id,
                            writer_state=writer_state if ledger_enabled else None,
                        )
                if kind == "cancelled" or (cancellation is not None and cancellation.is_cancelled):
                    failure_reason = None
                    return "failed"
                envelope_valid = True
                if kind == "rejected":
                    failure_reason = None
                    return "rejected"
                known_fact_ids = {fact.id for fact in getattr(project, "facts", [])}
                test_result = data.get("test_result")
                test_data = data.get("test") if isinstance(data.get("test"), dict) else None
                test = None
                if test_data:
                    raw_condition_ids = test_data.get("condition_fact_ids", [])
                    condition_ids = (
                        [fid for fid in raw_condition_ids if fid in known_fact_ids]
                        if known_fact_ids
                        else list(raw_condition_ids)
                    )
                    if test_result == "not_observed" and not condition_ids:
                        LOG.warning(
                            "execute negative result has no resolvable condition facts after snapshot filter; "
                            "downgraded to inconclusive project=%s step=%s",
                            project.project.id, step.id,
                        )
                        test_result = "inconclusive"
                        test = None
                    else:
                        test = {
                            "key": test_data.get("key"),
                            "question": test_data.get("question"),
                            "method": test_data.get("method"),
                            "condition_fact_ids": condition_ids,
                        }
                elif test_result == "not_observed":
                    LOG.warning(
                        "execute negative result missing test metadata after validation; "
                        "downgraded to inconclusive project=%s step=%s",
                        project.project.id, step.id,
                    )
                    test_result = "inconclusive"

                fact_kind = "observation"
                if test_result == "not_observed":
                    fact_kind = "negative_result"
                elif test_result == "execution_error":
                    fact_kind = "execution_error"
                source_fact_ids = test.get("condition_fact_ids", []) if test else []

                description, description_artifact_id = _store_long_description(
                    client, manager, container, project.project.id,
                    data["description"], identity,
                )
                artifact_ids = [description_artifact_id] if description_artifact_id else []

                findings_list: list[dict] = []
                if isinstance(data.get("findings"), list):
                    findings_list = [f for f in data["findings"] if isinstance(f, dict)]
                elif isinstance(data.get("finding"), dict):
                    findings_list = [data["finding"]]

                finding_artifact_ids: list[str | None] = []
                for finding_data in findings_list:
                    finding_data["description"], finding_artifact_id = _store_long_description(
                        client, manager, container, project.project.id,
                        finding_data["description"], identity,
                    )
                    finding_artifact_ids.append(finding_artifact_id)
                    if finding_artifact_id:
                        artifact_ids.append(finding_artifact_id)

                fact_key = "fact-" + uuid.uuid4().hex
                published = _retry_transient(
                    lambda: client.publish_fact(
                        project.project.id, step.id, description, fact_kind,
                        source_fact_ids, artifact_ids, identity, fact_key,
                        test_result=test_result, test=test,
                    )
                )
                if not published.ok:
                    LOG.warning(
                        "execute publish_fact failed project=%s step=%s status=%s",
                        project.project.id, step.id, getattr(published, "status_code", None),
                    )
                    failure_reason = "publish_fact_failed"
                    return "failed"

                acquired_items: list[dict] = []
                raw_top_acquired = data.get("acquired")
                if isinstance(raw_top_acquired, dict):
                    acquired_items.append(raw_top_acquired)
                elif isinstance(raw_top_acquired, list):
                    acquired_items.extend(e for e in raw_top_acquired if isinstance(e, dict))

                for idx, finding_data in enumerate(findings_list):
                    finding_details = finding_data.get("data", {})
                    if not isinstance(finding_details, dict):
                        finding_details = {}
                    location = _optional_str(finding_details.get("endpoint")) or _optional_str(
                        finding_details.get("location")
                    )
                    evidence_artifact_id = (
                        finding_artifact_ids[idx]
                        if idx < len(finding_artifact_ids) and finding_artifact_ids[idx]
                        else description_artifact_id
                    )
                    if finding_data.get("title"):
                        create_kwargs = {}
                        if evidence_artifact_id is not None:
                            create_kwargs["evidence_artifact_id"] = evidence_artifact_id
                        created_finding = _retry_transient(
                            lambda fd=finding_data, loc=location, kw=create_kwargs: client.create_finding(
                                project.project.id, step.id, published.data.id,
                                fd.get("kind", "security_vulnerability"),
                                fd.get("severity", "info"),
                                fd["title"],
                                fd.get("description", ""),
                                loc,
                                fd.get("verification"),
                                fd.get("verification_detail"),
                                **kw,
                            )
                        )
                        if not created_finding.ok:
                            LOG.warning("finding create failed step=%s status=%s", step.id, created_finding.status_code)
                    finding_kind = str(finding_data.get("kind") or "").strip().lower()
                    finding_ver = str(finding_data.get("verification") or "").strip().lower()
                    raw_acquired = finding_details.get("acquired")
                    if raw_acquired is not None and (
                        finding_kind == "negative_result" or finding_ver.startswith("unverified")
                    ):
                        continue
                    if isinstance(raw_acquired, dict):
                        acquired_items.append(raw_acquired)
                    elif isinstance(raw_acquired, list):
                        acquired_items.extend(entry for entry in raw_acquired if isinstance(entry, dict))

                _commit_capabilities(
                    client, project, step, published.data.id, acquired_items,
                )

                if (
                    ledger_enabled
                    and pending_written
                    and not export_completed
                    and container_id
                    and container_name is not None
                ):
                    complete_task_export(
                        manager,
                        project.project.id,
                        identity.execution_id,
                        container_name,
                        container_id,
                        termination_confirmed=bool(writer_state.get("confirmed")),
                    )
                    export_completed = True
                finish_key = "finish-" + uuid.uuid4().hex
                finished = _retry_transient(
                    lambda: client.finish_step(
                        project.project.id, step.id, published.data.id, identity, finish_key,
                    )
                )
                if not finished.ok:
                    LOG.warning(
                        "execute finish_step failed project=%s step=%s status=%s",
                        project.project.id, step.id, getattr(finished, "status_code", None),
                    )
                    failure_reason = "finish_step_failed"
                    return "failed"
                finished_successfully = True
                failure_reason = None
                return "success"
            except Exception as exc:
                if envelope_valid:
                    failure_reason = "result_persist_failed"
                    LOG.warning(
                        "execute result persistence failed project=%s step=%s error=%s:%s",
                        project.project.id, step.id, type(exc).__name__, str(exc)[:200],
                    )
                else:
                    failure_reason = "invalid_output"
                    LOG.warning(
                        "execute result parsing failed project=%s step=%s error=%s:%s stdout_len=%d",
                        project.project.id, step.id, type(exc).__name__, str(exc)[:200],
                        len(result.stdout) if result and result.stdout else 0,
                    )
                return "failed"
        finally:
            processing_duration_ms = int((time.perf_counter() - processing_started) * 1000)
            LOG.info(
                "cost component=result_processing size=%d duration_ms=%d",
                result_size, processing_duration_ms,
            )
    except Exception:
        LOG.exception("execute task failed project=%s step=%s", project.project.id, step.id)
        return "failed"
    finally:
        if (
            ledger_enabled
            and pending_written
            and not export_completed
            and container_id
            and container_name is not None
        ):
            complete_task_export(
                manager,
                project.project.id,
                identity.execution_id,
                container_name,
                container_id,
                termination_confirmed=bool(writer_state.get("confirmed")),
            )
        if not finished_successfully:
            try:
                client.release_step(
                    project.project.id,
                    step.id,
                    worker.name,
                    identity,
                    "release-" + uuid.uuid4().hex,
                    failure_reason,
                )
            except Exception:
                LOG.exception("execute claim release failed project=%s step=%s", project.project.id, step.id)
