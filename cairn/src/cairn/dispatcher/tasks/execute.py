from __future__ import annotations

import logging
import time
import uuid

from cairn.dispatcher.contracts import parse_json_output, validate_execute_payload
from cairn.dispatcher.prompting import detect_goal_mode, load_prompt, render_prompt
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.workers.registry import get_driver
from cairn.server.services import scrub_secrets


LOG = logging.getLogger(__name__)
MAX_FACT_DESCRIPTION = 500
VALID_CAPABILITY_TYPES = {"credential", "token", "session", "host_access", "key", "exploit", "other"}


def _text(value) -> str | None:
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _mapped_capability_type(raw) -> str | None:
    """Map an explicit type. A non-empty type that is not in the enum becomes other."""
    text = _text(raw)
    if text is None:
        return None
    normalized = text.lower().replace("-", "_").replace(" ", "_")
    if normalized in VALID_CAPABILITY_TYPES:
        return normalized
    return "other"


def _first_text(sources: list[dict], keys: tuple[str, ...]) -> str | None:
    for source in sources:
        for key in keys:
            found = _text(source.get(key))
            if found:
                return found
    return None


def _infer_capability_type(finding_data: dict, description: str = "") -> str | None:
    """Infer a capability type from a supported result's finding or description."""
    data = finding_data.get("data", {})
    if not isinstance(data, dict):
        data = {}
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


def _structural_sources(finding_data: dict | None, capability_fields: dict | None) -> list[dict]:
    sources: list[dict] = []
    if isinstance(finding_data, dict):
        data = finding_data.get("data")
        if isinstance(data, dict):
            sources.append(data)
    if isinstance(capability_fields, dict):
        sources.append(capability_fields)
    return sources


def _resolve_capability(
    finding_data: dict | None,
    description: str,
    capability_fields: dict | None,
    *,
    test_result: str | None,
) -> dict | None:
    """Choose the capability to store for this Execute result.

    ``finding.data.acquired`` wins, then an ``acquired`` object on the result
    itself. Otherwise a supported result is enough when a type can be inferred
    or a value or location is present. Callers default a missing value to the
    Fact this Execute just published.
    """
    sources = _structural_sources(finding_data, capability_fields)
    for source in sources:
        acquired = source.get("acquired")
        if isinstance(acquired, dict):
            return acquired

    if test_result != "supported":
        return None

    explicit_type = None
    for source in sources:
        mapped = _mapped_capability_type(source.get("type"))
        if mapped is not None:
            explicit_type = mapped
            break
    inferred = None if explicit_type is not None else _infer_capability_type(
        finding_data if isinstance(finding_data, dict) else {},
        description,
    )
    value = _first_text(sources, ("value_ref", "value"))
    location = _first_text(sources, ("scope", "location", "endpoint"))
    cap_type = explicit_type or inferred
    if cap_type is None and value is None and location is None:
        return None
    return {"type": cap_type or "other", "value_ref": value, "scope": location}


def _commit_capability(client, project, step, fact_id: str, acquired: dict) -> None:
    cap_type = _mapped_capability_type(acquired.get("type")) or "other"
    value_ref = _text(acquired.get("value_ref")) or _text(acquired.get("value")) or fact_id
    scope = _text(acquired.get("scope")) or _text(acquired.get("location")) or _text(acquired.get("endpoint"))

    try:
        result = client.create_capability(
            project.project.id, cap_type, value_ref, scope, fact_id,
        )
        if getattr(result, "status_code", None) == 422 and value_ref != fact_id:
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
    try:
        prompt = render_prompt(load_prompt(config.runtime.prompt_group, "execute.md"), {
            "graph_yaml": graph, "step_id": step.id, "step_description": step.description,
            "step_evidence_path": "No separate evidence file; use the graph Facts above.",
        })
        LOG.info("cost component=prompt size=%d duration_ms=0", len(prompt.encode("utf-8")))
        driver = get_driver(worker.type, config.runtime.execution)
        command = driver.build_execute(worker, prompt, driver.prepare_session())
        container = manager.ensure_running(project.project.id)
        process = manager.build_exec_process(container, dict(worker.env), command.argv,
                                             timeout_seconds=config.tasks.execute.timeout)
        model_started = time.perf_counter()
        process.start()
        if cancellation is not None:
            cancellation.attach_process(process)
        result = process.communicate(timeout=config.tasks.execute.timeout + 15)
        model_duration_ms = int((time.perf_counter() - model_started) * 1000)
        result_size = len((result.stdout + result.stderr).encode("utf-8"))
        LOG.info("cost component=model size=%d duration_ms=%d", result_size, model_duration_ms)
        processing_started = time.perf_counter()
        try:
            if result.returncode != 0 or result.timed_out or result.cancelled or (
                cancellation is not None and cancellation.is_cancelled
            ):
                return "failed"
            try:
                kind, data = validate_execute_payload(parse_json_output(driver.extract_response_text(result.stdout, result.stderr)))
                if kind == "rejected":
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
                    finding_data["description"], finding_artifact_id = _store_long_description(
                        client, project.project.id, finding_data["description"], identity,
                    )
                    if finding_artifact_id:
                        artifact_ids.append(finding_artifact_id)
                published = client.publish_fact(
                    project.project.id, step.id, description, fact_kind,
                    source_fact_ids, artifact_ids, identity, "fact-" + uuid.uuid4().hex,
                    test_result=test_result, test=test,
                )
                if not published.ok:
                    return "failed"
                if isinstance(finding_data, dict):
                    if finding_data.get("title"):
                        client.create_finding(
                            project.project.id, step.id, published.data.id,
                            finding_data.get("kind", "security_vulnerability"),
                            finding_data.get("severity", "info"),
                            finding_data["title"],
                            finding_data.get("description", ""),
                            finding_data.get("data", {}).get("endpoint")
                            or finding_data.get("data", {}).get("location"),
                        )
                try:
                    acquired = _resolve_capability(
                        finding_data if isinstance(finding_data, dict) else None,
                        data["description"],
                        data.get("capability_fields"),
                        test_result=test_result,
                    )
                    if acquired is not None:
                        _commit_capability(
                            client, project, step, published.data.id, acquired,
                        )
                except Exception as exc:
                    LOG.warning(
                        "capability commit error project=%s step=%s error=%s",
                        project.project.id, step.id, exc,
                    )
                finished = client.finish_step(
                    project.project.id, step.id, published.data.id, identity, "finish-" + uuid.uuid4().hex,
                )
                if not finished.ok:
                    return "failed"
                finished_successfully = True
                return "success"
            except (ValueError, KeyError, TypeError) as exc:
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
                    project.project.id, step.id, worker.name, identity, "release-" + uuid.uuid4().hex,
                )
            except Exception:
                LOG.exception("execute claim release failed project=%s step=%s", project.project.id, step.id)
