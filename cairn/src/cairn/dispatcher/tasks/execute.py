from __future__ import annotations

import logging
import time
import uuid

from cairn.dispatcher.contracts import (
    EXECUTE_REPAIR_ENVELOPE,
    parse_json_output,
    validate_execute_payload,
    validate_execute_repair_payload,
)
from cairn.dispatcher.output_parser import serialization_diagnostic
from cairn.dispatcher.prompting import detect_goal_mode, load_prompt, render_prompt
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.services import scrub_secrets


LOG = logging.getLogger(__name__)
MAX_FACT_DESCRIPTION = 500
VALID_CAPABILITY_TYPES = {"credential", "token", "session", "host_access", "key", "exploit", "other"}
EXECUTE_NO_PROGRESS_SECONDS = 180.0


class _FormatRepairCancelled(Exception):
    pass


class _FormatRepairUnavailable(Exception):
    pass


def _contains_key(value, key: str) -> bool:
    if isinstance(value, dict):
        return key in value or any(_contains_key(item, key) for item in value.values())
    if isinstance(value, list):
        return any(_contains_key(item, key) for item in value)
    return False


def _infer_capability_type(finding_data: dict, description: str = "") -> str | None:
    """Infer a capability type from a supported result's finding or description."""
    data = finding_data.get("data", {})
    kind = str(finding_data.get("kind", "")).lower()
    vulnerability_class = str(data.get("vulnerability_class", "")).lower()

    if vulnerability_class in {
        "sql_injection", "rce", "xxe", "ssrf", "deserialization", "command_injection",
    }:
        return "exploit"
    if vulnerability_class in {"auth_bypass", "privilege_escalation"}:
        return "host_access"

    searchable = f"{data} {description}".lower()
    if "credential" in kind or "credential" in searchable or "password" in searchable:
        return "credential"
    if "token" in kind or "token" in searchable or "jwt" in searchable:
        return "token"
    if finding_data.get("severity") in {"critical", "high"}:
        return "exploit"
    return None


def _commit_capability(client, project, step, fact_id: str, acquired: dict) -> None:
    cap_type = acquired.get("type", "other")
    if not isinstance(cap_type, str) or cap_type not in VALID_CAPABILITY_TYPES:
        cap_type = "other"
    value_ref = acquired.get("value_ref") or fact_id
    scope = acquired.get("scope")

    try:
        result = client.create_capability(
            project.project.id, cap_type, value_ref, scope, fact_id,
        )
        if getattr(result, "status_code", None) == 422:
            result = client.create_capability(
                project.project.id, cap_type, fact_id, scope, fact_id,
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


def _store_long_description(client, project_id: str, description: str, identity: ExecuteIdentity) -> tuple[str, str | None]:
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
        return description, None
    artifact_id = artifact_result.data.artifact_id
    return description[:MAX_FACT_DESCRIPTION] + f"\n[Full output: artifact/{artifact_id}]", artifact_id


def run_execute_task(config, client, manager, project, graph, step, worker, cancellation=None, *, identity: ExecuteIdentity) -> str:
    finished_successfully = False
    failure_reason: str | None = "process_error"
    try:
        prompt = render_prompt(load_prompt(config.runtime.prompt_group, "execute.md"), {
            "graph_yaml": graph, "step_id": step.id, "step_description": step.description,
        })
        LOG.info("cost component=prompt size=%d duration_ms=0", len(prompt.encode("utf-8")))
        driver = get_driver(worker.type, config.runtime.execution)
        command = driver.build_execute(worker, prompt, driver.prepare_session())
        container = manager.ensure_running(project.project.id)

        def heartbeat() -> None:
            response = client.heartbeat_step(
                project.project.id, step.id, worker.name, identity,
            )
            if not response.ok:
                LOG.warning(
                    "execute heartbeat failed project=%s step=%s status=%s",
                    project.project.id, step.id, response.status_code,
                )

        def repair_invalid_output(answer: str, diagnostic: str, validation_error: Exception):
            repair_prompt = (
                "Repair formatting only; preserve the original accepted decision, meaning, and evidence. "
                "Return one raw JSON object with no commentary or fences.\n"
                f"Required envelope: {EXECUTE_REPAIR_ENVELOPE}\n"
                f"Validation error: {type(validation_error).__name__}: {str(validation_error)[:500]}\n"
                f"{diagnostic}\n"
                "Invalid answer:\n"
                f"{answer}"
            )
            repair_command = driver.build_format_repair(
                worker, repair_prompt, getattr(command, "session", None),
            )
            if repair_command is None:
                raise _FormatRepairUnavailable
            repair_timeout = min(120, config.tasks.execute.timeout)
            repair_process_kwargs = {
                "timeout_seconds": repair_timeout,
                "heartbeat_callback": heartbeat,
            }
            repair_stdin = getattr(repair_command, "stdin", None)
            if repair_stdin is not None:
                repair_process_kwargs["stdin_data"] = repair_stdin
            repair_process = manager.build_exec_process(
                container,
                dict(worker.env),
                repair_command.argv,
                **repair_process_kwargs,
            )
            repair_started = time.perf_counter()
            repair_result = None
            try:
                repair_process.start()
                if cancellation is not None:
                    cancellation.attach_process(repair_process)
                repair_result = repair_process.communicate(timeout=repair_timeout + 15)
            finally:
                repair_duration_ms = int((time.perf_counter() - repair_started) * 1000)
                repair_size = 0
                if repair_result is not None:
                    repair_size = len(
                        (repair_result.stdout + repair_result.stderr).encode("utf-8")
                    )
                LOG.info(
                    "cost component=format_repair size=%d duration_ms=%d",
                    repair_size, repair_duration_ms,
                )
            if repair_result.cancelled or (
                cancellation is not None and cancellation.is_cancelled
            ):
                raise _FormatRepairCancelled
            if repair_result.returncode != 0 or repair_result.timed_out:
                raise ValueError("format repair invocation failed")
            repaired_answer = driver.extract_response_text(
                repair_result.stdout, repair_result.stderr,
            )
            repaired = validate_execute_repair_payload(parse_json_output(repaired_answer))
            repaired_data = repaired[1]
            for required_key in ("finding", "acquired"):
                if f'"{required_key}"' in answer and not _contains_key(
                    repaired_data, required_key,
                ):
                    raise ValueError(
                        f"format repair dropped {required_key} from the invalid answer"
                    )
            return repaired

        watch_dir = getattr(command, "watch_dir", None)
        process = manager.build_exec_process(
            container,
            dict(worker.env),
            command.argv,
            timeout_seconds=None if watch_dir is not None else config.tasks.execute.timeout,
            heartbeat_callback=heartbeat,
            no_progress_seconds=EXECUTE_NO_PROGRESS_SECONDS if watch_dir is not None else None,
            watch_dir=watch_dir,
        )
        model_started = time.perf_counter()
        process.start()
        if cancellation is not None:
            cancellation.attach_process(process)
        result = process.communicate(
            timeout=None if watch_dir is not None else config.tasks.execute.timeout + 15
        )
        model_duration_ms = int((time.perf_counter() - model_started) * 1000)
        result_size = len((result.stdout + result.stderr).encode("utf-8"))
        LOG.info("cost component=model size=%d duration_ms=%d", result_size, model_duration_ms)
        processing_started = time.perf_counter()
        try:
            if result.returncode != 0 or result.timed_out or result.cancelled or (
                cancellation is not None and cancellation.is_cancelled
            ):
                if result.cancelled or (cancellation is not None and cancellation.is_cancelled):
                    failure_reason = None
                elif result.timed_out:
                    failure_reason = "no_progress_kill" if watch_dir is not None else "timeout"
                else:
                    failure_reason = "process_error"
                return "failed"
            try:
                answer = driver.extract_response_text(result.stdout, result.stderr)

                initial_exc: Exception | None = None
                try:
                    kind, data = validate_execute_payload(parse_json_output(answer))
                except (ValueError, KeyError, TypeError) as exc:
                    initial_exc = exc

                if initial_exc is not None:
                    diagnostic = serialization_diagnostic(answer)
                    LOG.warning(
                        "execute output validation diagnostic project=%s step=%s diagnostic=%s",
                        project.project.id, step.id, diagnostic,
                    )
                    if getattr(config.tasks.execute, "format_retries", 0) <= 0:
                        raise initial_exc
                    try:
                        kind, data = repair_invalid_output(
                            answer, diagnostic, initial_exc,
                        )
                    except _FormatRepairCancelled:
                        failure_reason = None
                        return "failed"
                    except _FormatRepairUnavailable as repair_exc:
                        LOG.warning(
                            "execute format repair is unavailable for this execution mode "
                            "project=%s step=%s",
                            project.project.id, step.id,
                        )
                        raise initial_exc from repair_exc
                    except Exception as repair_exc:
                        LOG.warning(
                            "execute format repair failed project=%s step=%s error=%s:%s",
                            project.project.id, step.id, type(repair_exc).__name__,
                            str(repair_exc)[:200],
                        )
                        raise initial_exc from repair_exc
                if kind == "rejected":
                    failure_reason = None
                    return "rejected"
                fact_kind = "observation"
                if data.get("test_result") == "not_observed":
                    fact_kind = "negative_result"
                elif data.get("test_result") == "execution_error":
                    fact_kind = "execution_error"

                test_result = data.get("test_result")
                test_data = data.get("test") if isinstance(data.get("test"), dict) else None
                test = None
                if test_data:
                    test = {
                        "key": test_data.get("key"),
                        "question": test_data.get("question"),
                        "method": test_data.get("method"),
                        "condition_fact_ids": test_data.get("condition_fact_ids", []),
                    }
                source_fact_ids = test.get("condition_fact_ids", []) if test else []

                goal_description = "\n".join(
                    goal.description
                    for goal in getattr(project, "goals", [])
                    if getattr(goal, "status", "active") == "active"
                )
                goal_mode = detect_goal_mode(goal_description)
                scrubbed_description, found_secrets = scrub_secrets(
                    data["description"], goal_mode,
                )
                description, description_artifact_id = _store_long_description(
                    client, project.project.id, scrubbed_description, identity,
                )
                artifact_ids = [description_artifact_id] if description_artifact_id else []
                for secret in found_secrets:
                    artifact_result = client.register_artifact(
                        project.project.id,
                        "secret",
                        "text/plain",
                        secret["value"].encode("utf-8"),
                        "redact",
                        {
                            "source": "fact_description",
                            "secret_type": secret["type"],
                        },
                        identity,
                        "secret-" + uuid.uuid4().hex,
                    )
                    if artifact_result.ok:
                        artifact_id = artifact_result.data.artifact_id
                        artifact_ids.append(artifact_id)
                        description += (
                            f"\n[secret:{secret['type']} -> artifact/{artifact_id}]"
                        )

                finding_data = data.get("finding")
                if finding_data is not None:
                    scrubbed_finding_description, _ = scrub_secrets(
                        finding_data["description"], goal_mode,
                    )
                    finding_data["description"], finding_artifact_id = _store_long_description(
                        client, project.project.id, scrubbed_finding_description, identity,
                    )
                    if finding_artifact_id:
                        artifact_ids.append(finding_artifact_id)
                published = client.publish_fact(
                    project.project.id, step.id, description, fact_kind,
                    source_fact_ids, artifact_ids, identity, "fact-" + uuid.uuid4().hex,
                    test_result=test_result, test=test,
                )
                if not published.ok:
                    failure_reason = "publish_fact_failed"
                    return "failed"
                acquired = None
                if isinstance(finding_data, dict):
                    if finding_data.get("title"):
                        created_finding = client.create_finding(
                            project.project.id, step.id, published.data.id,
                            finding_data.get("kind", "security_vulnerability"),
                            finding_data.get("severity", "info"),
                            finding_data["title"],
                            finding_data.get("description", ""),
                            finding_data.get("data", {}).get("endpoint")
                            or finding_data.get("data", {}).get("location"),
                            finding_data.get("verification"),
                            finding_data.get("verification_detail"),
                        )
                        if not created_finding.ok:
                            LOG.warning("finding create failed step=%s status=%s", step.id, created_finding.status_code)
                    acquired = finding_data.get("data", {}).get("acquired")
                    if isinstance(acquired, dict):
                        _commit_capability(
                            client, project, step, published.data.id, acquired,
                        )

                if test_result == "supported" and acquired is None:
                    cap_type = _infer_capability_type(
                        finding_data if isinstance(finding_data, dict) else {},
                        data["description"],
                    )
                    finding_details = finding_data.get("data", {}) if isinstance(finding_data, dict) else {}
                    _commit_capability(client, project, step, published.data.id, {
                        "type": cap_type or "other",
                        "value_ref": published.data.id,
                        "scope": finding_details.get("endpoint") or finding_details.get("location"),
                    })
                finished = client.finish_step(
                    project.project.id, step.id, published.data.id, identity, "finish-" + uuid.uuid4().hex,
                )
                if not finished.ok:
                    failure_reason = "finish_step_failed"
                    return "failed"
                finished_successfully = True
                failure_reason = None
                return "success"
            except (ValueError, KeyError, TypeError) as exc:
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
        if not finished_successfully:
            try:
                recovery_attempts = getattr(
                    config.tasks.execute, "recovery_attempts", None,
                )
                abandon_at_failure_count = (
                    recovery_attempts if failure_reason == "invalid_output" else None
                )
                released = client.release_step(
                    project.project.id,
                    step.id,
                    worker.name,
                    identity,
                    "release-" + uuid.uuid4().hex,
                    failure_reason,
                    abandon_at_failure_count,
                )
                released_step = getattr(released, "data", None)
                if getattr(released_step, "abandoned", False):
                    LOG.warning(
                        "abandoned step after invalid output recovery limit "
                        "project=%s step=%s failure_count=%s recovery_attempts=%s",
                        project.project.id,
                        step.id,
                        getattr(released_step, "failure_count", None),
                        recovery_attempts,
                    )
            except Exception:
                LOG.exception("execute claim release failed project=%s step=%s", project.project.id, step.id)
