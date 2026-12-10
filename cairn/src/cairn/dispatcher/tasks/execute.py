from __future__ import annotations

import logging
import time
import uuid

from cairn.dispatcher.contracts import parse_json_output, validate_execute_payload
from cairn.dispatcher.prompting import load_prompt, render_prompt
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.workers.registry import get_driver


LOG = logging.getLogger(__name__)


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
                published = client.publish_fact(
                    project.project.id, step.id, data["description"], "observation", [], [], identity,
                    "fact-" + uuid.uuid4().hex,
                )
                if not published.ok:
                    return "failed"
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
