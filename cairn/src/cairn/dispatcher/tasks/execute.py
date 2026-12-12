from __future__ import annotations

import logging
import re
import time
import uuid

from cairn.dispatcher.contracts import parse_json_output, validate_execute_payload
from cairn.dispatcher.output_parser import (
    apply_closing_delimiters,
    required_closing_delimiters,
    serialization_diagnostic,
)
from cairn.dispatcher.prompting import detect_goal_mode, load_prompt, render_prompt
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.tasks.process_diagnostics import log_nonzero_process_result
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.services import scrub_secrets, secret_scrubbing_enabled


LOG = logging.getLogger(__name__)
MAX_FACT_DESCRIPTION = 500
MAX_FALLBACK_FACT_DESCRIPTION = 4000
VALID_CAPABILITY_TYPES = {"credential", "token", "session", "host_access", "key", "exploit", "other"}
EXECUTE_NO_PROGRESS_SECONDS = 180.0
_ARTIFACT_ID = re.compile(r"^art_[0-9a-f]{32}$")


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


def _optional_str(value: object) -> str | None:
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    return None


def _commit_capability(client, project, step, fact_id: str, acquired: dict) -> None:
    cap_type = acquired.get("type", "other")
    if not isinstance(cap_type, str) or cap_type not in VALID_CAPABILITY_TYPES:
        cap_type = "other"
    value_ref = _optional_str(acquired.get("value_ref")) or fact_id
    scope = _optional_str(acquired.get("scope"))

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
        env = {**dict(worker.env), **(getattr(command, "env", None) or {})}
        process = manager.build_exec_process(
            container,
            env,
            command.argv,
            timeout_seconds=None if watch_dir is not None else config.tasks.execute.timeout,
            heartbeat_callback=heartbeat,
            no_progress_seconds=EXECUTE_NO_PROGRESS_SECONDS,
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
        log_nonzero_process_result(
            LOG,
            task="execute",
            project_id=project.project.id,
            step_id=step.id,
            result=result,
        )
        processing_started = time.perf_counter()
        try:
            if result.returncode != 0 or result.timed_out or result.cancelled or (
                cancellation is not None and cancellation.is_cancelled
            ):
                if result.cancelled or (cancellation is not None and cancellation.is_cancelled):
                    failure_reason = None
                elif result.timed_out:
                    failure_reason = (
                        "no_progress_kill"
                        if (getattr(result, "no_progress", False) or watch_dir is not None)
                        else "timeout"
                    )
                elif result.returncode == 124 and watch_dir is None:
                    failure_reason = "timeout"
                else:
                    failure_reason = "process_error"
                return "failed"
            envelope_valid = False
            try:
                try:
                    answer = driver.extract_response_text(result.stdout, result.stderr)
                except RuntimeError as exc:
                    failure_reason = "process_error"
                    LOG.warning(
                        "execute provider/driver failed project=%s step=%s reason=%s",
                        project.project.id, step.id, type(exc).__name__,
                    )
                    return "failed"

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
                    suffix = required_closing_delimiters(answer)
                    if (
                        "object/array closing delimiters are missing" not in diagnostic
                        or suffix is None
                        # One missing closer means the whole payload is already
                        # closed and only the envelope terminator is absent, so
                        # nothing below it can be incomplete. Two or more means
                        # a structure was cut mid-way (for example inside an
                        # array), where completion would silently understate it.
                        or len(suffix) != 1
                    ):
                        raise initial_exc
                    try:
                        kind, data = validate_execute_payload(
                            parse_json_output(apply_closing_delimiters(answer, suffix))
                        )
                    except (ValueError, KeyError, TypeError) as completion_exc:
                        LOG.warning(
                            "execute delimiter completion failed project=%s step=%s "
                            "error=%s:%s",
                            project.project.id, step.id, type(completion_exc).__name__,
                            str(completion_exc)[:200],
                        )
                        raise initial_exc from completion_exc
                    LOG.info(
                        "execute delimiter completion appended project=%s step=%s count=%d",
                        project.project.id, step.id, len(suffix),
                    )
                envelope_valid = True
                if kind == "rejected":
                    failure_reason = None
                    return "rejected"
                fact_kind = "observation"
                if data.get("test_result") == "not_observed":
                    fact_kind = "negative_result"
                elif data.get("test_result") == "execution_error":
                    fact_kind = "execution_error"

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
                    test = {
                        "key": test_data.get("key"),
                        "question": test_data.get("question"),
                        "method": test_data.get("method"),
                        "condition_fact_ids": condition_ids,
                    }
                source_fact_ids = test.get("condition_fact_ids", []) if test else []

                goal_description = "\n".join(
                    goal.description
                    for goal in getattr(project, "goals", [])
                    if getattr(goal, "status", "active") == "active"
                )
                goal_mode = detect_goal_mode(goal_description)
                if secret_scrubbing_enabled():
                    scrubbed_description, found_secrets = scrub_secrets(
                        data["description"], goal_mode,
                    )
                else:
                    scrubbed_description, found_secrets = data["description"], []
                description, description_artifact_id = _store_long_description(
                    client, manager, container, project.project.id,
                    scrubbed_description, identity,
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
                            f"\n[secret:{secret['type']} stored as {artifact_id}]"
                        )

                finding_data = data.get("finding")
                if finding_data is not None:
                    if secret_scrubbing_enabled():
                        scrubbed_finding_description, _ = scrub_secrets(
                            finding_data["description"], goal_mode,
                        )
                    else:
                        scrubbed_finding_description = finding_data["description"]
                    finding_data["description"], finding_artifact_id = _store_long_description(
                        client, manager, container, project.project.id,
                        scrubbed_finding_description, identity,
                    )
                    if finding_artifact_id:
                        artifact_ids.append(finding_artifact_id)
                published = client.publish_fact(
                    project.project.id, step.id, description, fact_kind,
                    source_fact_ids, artifact_ids, identity, "fact-" + uuid.uuid4().hex,
                    test_result=test_result, test=test,
                )
                if not published.ok:
                    LOG.warning(
                        "execute publish_fact failed project=%s step=%s status=%s",
                        project.project.id, step.id, getattr(published, "status_code", None),
                    )
                    failure_reason = "publish_fact_failed"
                    return "failed"
                acquired_items: list[dict] = []
                if isinstance(finding_data, dict):
                    finding_details = finding_data.get("data", {})
                    if not isinstance(finding_details, dict):
                        finding_details = {}
                    location = _optional_str(finding_details.get("endpoint")) or _optional_str(
                        finding_details.get("location")
                    )
                    if finding_data.get("title"):
                        created_finding = client.create_finding(
                            project.project.id, step.id, published.data.id,
                            finding_data.get("kind", "security_vulnerability"),
                            finding_data.get("severity", "info"),
                            finding_data["title"],
                            finding_data.get("description", ""),
                            location,
                            finding_data.get("verification"),
                            finding_data.get("verification_detail"),
                        )
                        if not created_finding.ok:
                            LOG.warning("finding create failed step=%s status=%s", step.id, created_finding.status_code)
                    raw_acquired = finding_details.get("acquired")
                    if isinstance(raw_acquired, dict):
                        acquired_items = [raw_acquired]
                    elif isinstance(raw_acquired, list):
                        acquired_items = [entry for entry in raw_acquired if isinstance(entry, dict)]
                    for acquired_entry in acquired_items:
                        _commit_capability(
                            client, project, step, published.data.id, acquired_entry,
                        )

                if test_result == "supported" and not acquired_items:
                    cap_type = _infer_capability_type(
                        finding_data if isinstance(finding_data, dict) else {},
                        data["description"],
                    )
                    finding_details = finding_data.get("data", {}) if isinstance(finding_data, dict) else {}
                    scope = _optional_str(finding_details.get("endpoint")) or _optional_str(
                        finding_details.get("location")
                    )
                    _commit_capability(client, project, step, published.data.id, {
                        "type": cap_type or "other",
                        "value_ref": published.data.id,
                        "scope": scope,
                    })
                finished = client.finish_step(
                    project.project.id, step.id, published.data.id, identity, "finish-" + uuid.uuid4().hex,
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
