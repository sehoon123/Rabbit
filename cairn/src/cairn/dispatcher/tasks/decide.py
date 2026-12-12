from __future__ import annotations

import json
import logging
import re

from cairn.dispatcher.contracts import parse_json_output, validate_decide_payload
from cairn.dispatcher.prompting import format_fact_ids, format_open_steps, load_prompt, render_prompt
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.tasks.process_diagnostics import log_nonzero_process_result
from cairn.dispatcher.workers.registry import get_driver


LOG = logging.getLogger(__name__)
DECIDE_NO_PROGRESS_SECONDS = 900.0
DECIDE_MAX_SECONDS = 1800.0

# Only the shapes this module itself emits reach the log. Model-authored ids are
# NOT all graph-validated (sub_goals have no validator and complete_goal returns
# before validation runs), so an id field can carry arbitrary text; anything
# unexpected is replaced rather than echoed.
_LOG_TOKEN = re.compile(
    r"(?:[gsf][0-9]{1,9}|proj_[0-9]{1,9}|(?:steps|step_updates|sub_goals)\[[0-9]{1,3}\]|-)",
    re.ASCII,
)


def _log_token(value: object) -> str:
    text = str(value)
    return text if _LOG_TOKEN.fullmatch(text) else "<unexpected>"


def _mutation_failed(response, project_id: str, operation: str, **context) -> bool:
    if response.ok:
        return False
    LOG.warning(
        "decide mutation failed project=%s op=%s %s status=%s",
        project_id, operation, " ".join(
            f"{key}={_log_token(value)}" for key, value in context.items()
        ), getattr(response, "status_code", None),
    )
    return True


class GraphValidationError(ValueError):
    """A decide answer referenced something the graph does not contain.

    Carries a fixed code instead of free text, because every other message that
    can reach this handler is untrusted: the pi driver embeds worker stderr in a
    ValueError, and the payload contract echoes unexpected model-authored keys.
    """

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def validate_complete_against_graph(complete: dict, project) -> None:
    facts = {fact.id for fact in project.facts}
    goals = {goal.id: goal for goal in project.goals}
    goal = goals.get(complete["goal_id"])
    if goal is None or goal.status != "active":
        raise GraphValidationError("complete_references_inactive_goal")
    if not set(complete["from"]) <= facts:
        raise GraphValidationError("complete_references_unknown_facts")


def validate_mutations_against_graph(mutations: dict, project) -> None:
    facts = {fact.id for fact in project.facts}
    goals = {goal.id: goal for goal in project.goals}
    steps = {step.id: step for step in project.steps}
    deleted_goal_ids: set[str] = set()
    for item in mutations.get("sub_goals", []):
        if item.get("action") == "delete":
            goal = goals.get(item["id"])
            if goal is None:
                raise GraphValidationError("sub_goal_delete_references_unknown_goal")
            if getattr(goal, "parent_goal_id", None) is None:
                raise GraphValidationError("sub_goal_delete_references_root_goal")
            deleted_goal_ids.add(item["id"])
    for item in mutations.get("sub_goals", []):
        if item.get("action") == "create" and item.get("parent_goal_id"):
            parent = goals.get(item["parent_goal_id"])
            if parent is None or parent.status != "active" or item["parent_goal_id"] in deleted_goal_ids:
                raise GraphValidationError("sub_goal_create_references_inactive_parent")
    for item in mutations.get("steps", []):
        if not set(item["from"]) <= facts:
            raise GraphValidationError("step_references_unknown_facts")
        goal_id = item.get("goal_id")
        if goal_id and (goal_id not in goals or goals[goal_id].status != "active" or goal_id in deleted_goal_ids):
            raise GraphValidationError("step_references_inactive_goal")
    for item in mutations.get("step_updates", []):
        if item["id"] not in steps:
            raise GraphValidationError("step_update_references_unknown_step")


def _invoke(
    manager, project_id, worker, command, timeout, heartbeat_callback, cancellation=None,
):
    container = manager.ensure_running(project_id)
    for file_path, file_content in (getattr(command, "files", None) or {}).items():
        manager.write_text_file(container, file_path, file_content)
    watch_dir = getattr(command, "watch_dir", None)
    env = {**dict(worker.env), **(getattr(command, "env", None) or {})}
    process = manager.build_exec_process(
        container,
        env,
        command.argv,
        timeout_seconds=DECIDE_MAX_SECONDS if watch_dir is not None else timeout,
        heartbeat_callback=heartbeat_callback,
        no_progress_seconds=DECIDE_NO_PROGRESS_SECONDS,
        watch_dir=watch_dir,
    )
    process.start()
    if cancellation is not None:
        cancellation.attach_process(process)
    return process.communicate(timeout=None if watch_dir is not None else timeout + 15)


def run_decide_task(
    config, client, manager, project, graph, worker, cancellation=None, *, identity: DecisionIdentity,
) -> str:
    release_status = "failed"
    try:
        open_steps = [step for step in project.steps if step.to is None and not step.abandoned]
        prompt = render_prompt(load_prompt(config.runtime.prompt_group, "decide.md"), {
            "decision_context_ref": json.dumps(graph) if config.runtime.prompt_group == "mock" else graph,
            "graph_yaml": graph,
            "fact_count": str(len(project.facts)),
            "fact_ids": format_fact_ids([fact.id for fact in project.facts]),
            "active_goal_ids": format_fact_ids([goal.id for goal in project.goals if goal.status == "active"]),
            "open_steps": format_open_steps([step.model_dump(mode="json", by_alias=True) for step in open_steps]),
            "max_steps": str(config.tasks.decide.max_steps),
        })
        driver = get_driver(worker.type, config.runtime.execution)
        command = driver.build_decide(worker, prompt, driver.prepare_session())

        def heartbeat() -> None:
            response = client.heartbeat_decide(project.project.id, identity)
            if not response.ok:
                LOG.warning(
                    "decide heartbeat failed project=%s status=%s",
                    project.project.id, response.status_code,
                )
                if response.status_code == 409 and cancellation is not None:
                    cancellation.cancel("decide lease lost")

        result = _invoke(
            manager,
            project.project.id,
            worker,
            command,
            config.tasks.decide.timeout,
            heartbeat,
            cancellation,
        )
        log_nonzero_process_result(
            LOG,
            task="decide",
            project_id=project.project.id,
            result=result,
        )
        if result.returncode != 0 or result.timed_out or result.cancelled or (
            cancellation is not None and cancellation.is_cancelled
        ):
            if result.cancelled or (cancellation is not None and cancellation.is_cancelled):
                release_status = "cancelled"
            return "failed"
        try:
            # Pi reports provider failures as RuntimeError carrying the provider's
            # own error text. Catch it here so the bounded path handles it instead
            # of the outer handler, whose traceback would print that text.
            try:
                answer = driver.extract_response_text(result.stdout, result.stderr)
            except RuntimeError as exc:
                LOG.warning(
                    "decide output rejected project=%s reason=%s",
                    project.project.id, type(exc).__name__,
                )
                return "failed"
            kind, data = validate_decide_payload(
                parse_json_output(answer),
                open_steps_empty=not open_steps, max_steps=config.tasks.decide.max_steps,
            )
            if kind == "rejected":
                release_status = "cancelled"
                return "rejected"
            if kind == "complete":
                validate_complete_against_graph(data, project)
                response = client.complete_goal(
                    project.project.id, data["goal_id"], data["from"], data["description"], worker.name,
                )
                failed = _mutation_failed(
                    response, project.project.id, "complete_goal", goal_id=data["goal_id"],
                )
                if not failed:
                    release_status = "succeeded"
                return "failed" if failed else "success"
            mutations = data if kind == "mutations" else ({kind: data[kind]} if data and kind in data else {})
            validate_mutations_against_graph(mutations, project)
            for index, item in enumerate(mutations.get("steps", [])):
                response = client.create_step(
                    project.project.id, item["from"], item["description"], worker.name,
                    goal_id=item.get("goal_id"), priority=item.get("priority", 0),
                )
                if _mutation_failed(
                    response, project.project.id, "create_step",
                    index=f"steps[{index}]", goal_id=item.get("goal_id") or "-",
                ):
                    return "failed"
            for index, item in enumerate(mutations.get("step_updates", [])):
                changes = {"abandoned": True} if item.get("action") == "abandon" else {"priority": item["priority"]}
                response = client.update_step(project.project.id, item["id"], **changes)
                if _mutation_failed(
                    response, project.project.id, "update_step",
                    index=f"step_updates[{index}]", step_id=item["id"],
                ):
                    return "failed"
            for index, item in enumerate(mutations.get("sub_goals", [])):
                if item.get("action") == "delete":
                    operation = "delete_goal"
                    anchor_name = "goal_id"
                    anchor_id = item["id"]
                    response = client.delete_goal(project.project.id, item["id"])
                else:
                    operation = "create_goal"
                    anchor_name = "parent_goal_id"
                    anchor_id = item.get("parent_goal_id") or "-"
                    response = client.create_goal(
                        project.project.id,
                        item["description"],
                        worker.name,
                        parent_goal_id=item.get("parent_goal_id"),
                        priority=item.get("priority", 0),
                    )
                if _mutation_failed(
                    response, project.project.id, operation,
                    index=f"sub_goals[{index}]", **{anchor_name: anchor_id},
                ):
                    return "failed"
            release_status = "succeeded"
            return "success"
        except GraphValidationError as exc:
            LOG.warning(
                "decide mutation failed project=%s op=validate_graph reason=%s",
                project.project.id, exc.code,
            )
            return "failed"
        except (ValueError, KeyError, TypeError) as exc:
            # Deliberately no str(exc): the driver embeds worker stderr in a
            # ValueError and the payload contract echoes unexpected model keys,
            # so the message text is not safe to log. The type is enough to tell
            # a parse failure from a schema rejection.
            LOG.warning(
                "decide output rejected project=%s reason=%s",
                project.project.id, type(exc).__name__,
            )
            return "failed"
    except Exception:
        LOG.exception("decide task failed project=%s", project.project.id)
        return "failed"
    finally:
        try:
            try:
                client.release_decide(
                    project.project.id, worker.name, identity=identity, status=release_status,
                )
            except TypeError:
                client.release_decide(project.project.id, worker.name)
        except Exception:
            LOG.exception("decide claim release failed project=%s", project.project.id)
