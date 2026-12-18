from __future__ import annotations

import json
import logging
import re

from cairn.dispatcher.contracts import parse_json_output, validate_decide_payload
from cairn.dispatcher.prompting import _full_fact_ref, format_fact_ids, format_open_steps, load_prompt, render_prompt
from cairn.dispatcher.protocol.client import DecisionIdentity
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
DECIDE_NO_PROGRESS_SECONDS = 900.0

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


def _salvage_mutations_against_graph(
    mutations: dict, project, *, open_steps_empty: bool,
) -> dict:
    """Keep every valid graph mutation instead of discarding an entire Decide batch
    over a single hallucinated ID; still raises GraphValidationError when nothing
    valid can be salvaged for an invalid single-item batch.
    """
    facts = {fact.id for fact in project.facts}
    goals = {goal.id: goal for goal in project.goals}
    steps = {step.id: step for step in project.steps}

    # First check if the batch is already completely clean.
    try:
        validate_mutations_against_graph(mutations, project)
        return mutations
    except GraphValidationError as first_exc:
        valid_sub_goals: list[dict] = []
        deleted_goal_ids: set[str] = set()
        # Two-pass sub_goals salvage: collect valid deletions before validating creations.
        for item in mutations.get("sub_goals", []):
            if item.get("action") == "delete":
                goal = goals.get(item["id"])
                if goal is not None and getattr(goal, "parent_goal_id", None) is not None:
                    deleted_goal_ids.add(item["id"])
                    valid_sub_goals.append(item)
        for item in mutations.get("sub_goals", []):
            if item.get("action") != "delete":
                parent_id = item.get("parent_goal_id")
                if not parent_id or (
                    parent_id in goals and goals[parent_id].status == "active" and parent_id not in deleted_goal_ids
                ):
                    valid_sub_goals.append(item)

        valid_steps: list[dict] = []
        for item in mutations.get("steps", []):
            known_from = [fid for fid in item["from"] if fid in facts]
            if not known_from:
                # Only salvage multi-step batches; if every step had unknown facts, surface the validation error.
                continue
            cleaned = dict(item)
            cleaned["from"] = known_from
            goal_id = cleaned.get("goal_id")
            if goal_id and (
                goal_id not in goals or goals[goal_id].status != "active" or goal_id in deleted_goal_ids
            ):
                cleaned["goal_id"] = None
            valid_steps.append(cleaned)

        valid_updates = [item for item in mutations.get("step_updates", []) if item["id"] in steps]

        salvaged: dict = {}
        if valid_steps:
            salvaged["steps"] = valid_steps
        if valid_updates:
            salvaged["step_updates"] = valid_updates
        if valid_sub_goals:
            salvaged["sub_goals"] = valid_sub_goals

        if not salvaged or (open_steps_empty and not valid_steps):
            raise first_exc
        LOG.warning(
            "decide salvaged partial valid mutations project=%s reason=%s",
            project.project.id, first_exc.code,
        )
        return salvaged


def _filter_unsafe_in_flight_abandons(mutations: dict, project) -> dict:
    """Prevent Decide from prematurely SIGKILLing healthy, actively-running workers.

    Decide only sees graph Facts (not live worker terminal output), so abandoning a
    healthy claimed step mid-exploit destroys 15-25+ minutes of active work and leaves
    an orphaned abandoned P1/P2/P3 node. Unclaimed steps, retry-capped steps, steps
    that have already failed repeatedly (failure_count >= 2), and steps belonging to a
    deleted sub-goal may still be abandoned freely.
    """
    updates = mutations.get("step_updates")
    if not updates:
        return mutations
    steps_by_id = {step.id: step for step in project.steps}
    deleted_goal_ids = {
        item.get("id")
        for item in mutations.get("sub_goals", [])
        if item.get("action") == "delete" and item.get("id")
    }
    kept_updates: list[dict] = []
    skipped = False
    for item in updates:
        if item.get("action") == "abandon":
            step = steps_by_id.get(item.get("id"))
            if (
                step is not None
                and getattr(step, "worker", None) is not None
                and getattr(step, "to", None) is None
                and not getattr(step, "abandoned", False)
                and (getattr(step, "failure_count", None) or 0) < 2
                and getattr(step, "goal_id", None) not in deleted_goal_ids
            ):
                LOG.info(
                    "decide skipped abandoning healthy in-flight step project=%s step=%s worker=%s",
                    project.project.id, step.id, step.worker,
                )
                skipped = True
                continue
        kept_updates.append(item)
    if not skipped:
        return mutations
    filtered = dict(mutations)
    if kept_updates:
        filtered["step_updates"] = kept_updates
    else:
        filtered.pop("step_updates", None)
    return filtered


def _normalized_step_text(description: object) -> str:
    # Conservative: only trim surrounding whitespace. Internal whitespace, case
    # and punctuation are preserved (they can be significant in paths/commands).
    return str(description or "").strip()


def _step_proposal_key(description: object, from_ids: object, goal_id: object) -> tuple:
    ids = from_ids if isinstance(from_ids, (list, tuple)) else []
    return (
        _normalized_step_text(description),
        tuple(sorted({str(fid) for fid in ids})),
        goal_id if isinstance(goal_id, str) else None,
    )


def _dedupe_step_proposals(mutations: dict, project) -> dict:
    """Best-effort pre-commit dedup of proposed steps against open work (and the batch).

    Key = (whitespace-normalized description, sorted from-fact ids, goal_id). No
    lowercasing or punctuation stripping (paths/commands may be case-sensitive);
    concluded, abandoned and inactive-goal steps are excluded from comparison.
    """
    steps = mutations.get("steps")
    if not steps:
        return mutations
    active_goal_ids = {goal.id for goal in project.goals if goal.status == "active"}
    abandoning_ids = {
        item.get("id")
        for item in mutations.get("step_updates", [])
        if isinstance(item, dict) and item.get("action") == "abandon"
    }
    seen: set[tuple] = set()
    for step in project.steps:
        if step.to is not None or step.abandoned or step.id in abandoning_ids:
            continue
        goal_id = getattr(step, "goal_id", None)
        if goal_id is not None and goal_id not in active_goal_ids:
            continue
        seen.add(_step_proposal_key(step.description, getattr(step, "from_", None), goal_id))
    kept: list[dict] = []
    dropped = 0
    for item in steps:
        key = _step_proposal_key(item.get("description"), item.get("from"), item.get("goal_id"))
        if key in seen:
            dropped += 1
            continue
        seen.add(key)
        kept.append(item)
    if not dropped:
        return mutations
    LOG.info(
        "decide dedup dropped %d/%d duplicate step proposal(s) project=%s",
        dropped, len(steps), project.project.id,
    )
    filtered = dict(mutations)
    if kept:
        filtered["steps"] = kept
    else:
        filtered.pop("steps", None)
    return filtered


def _fact_file_commands(project, compacted_fact_ids: set[str] | None) -> dict[str, str]:
    """Return exact raw Fact descriptions for v2 compacted previews as relative files."""
    if not compacted_fact_ids:
        return {}
    facts_by_id = {fact.id: fact for fact in project.facts}
    files: dict[str, str] = {}
    for fact_id in sorted(compacted_fact_ids):
        ref = _full_fact_ref(fact_id)
        fact = facts_by_id.get(fact_id)
        if ref is None or fact is None:
            raise ValueError("invalid compacted fact reference")
        files[ref] = fact.description
    return files


def _invoke(
    manager, project_id, container, worker, command, timeout, heartbeat_callback, cancellation=None,
    *, writer_state: dict | None = None,
):
    if container is None:
        container = manager.ensure_running(project_id)
    if writer_state is not None:
        writer_state["confirmed"] = True
    inspect_container_id = getattr(manager, "inspect_container_id", None)
    if callable(inspect_container_id):
        # Pin the immutable container id so staging and exec cannot diverge if the
        # container is replaced between ensure_running() and process start.
        container = inspect_container_id(container)
    for file_path, file_content in (getattr(command, "files", None) or {}).items():
        target_path = (
            file_path if file_path.startswith("/")
            else manager.workspace_file_path(container, file_path)
        )
        manager.write_text_file(container, target_path, file_content)
    watch_dir = getattr(command, "watch_dir", None)
    stdin_text = getattr(command, "stdin_text", None)
    env = {**dict(worker.env), **(getattr(command, "env", None) or {})}
    env.pop("CAIRN_PI_SESSION_ROOT", None)
    env.pop("CAIRN_PI_SESSION_VOLUME", None)
    exec_kwargs: dict[str, object] = {
        "timeout_seconds": timeout,
        "heartbeat_callback": heartbeat_callback,
        "no_progress_seconds": DECIDE_NO_PROGRESS_SECONDS,
        "watch_dir": watch_dir,
    }
    if stdin_text is not None:
        exec_kwargs["stdin_text"] = stdin_text
    # Always honor the configured decide timeout in both container and local modes.
    process = manager.build_exec_process(
        container,
        env,
        command.argv,
        **exec_kwargs,
    )
    if cancellation is not None:
        cancellation.attach_process(process)
    if writer_state is not None:
        writer_state["confirmed"] = False
    try:
        process.start()
        result = process.communicate(timeout=timeout + 15 if timeout is not None else None)
    except Exception:
        try:
            process.kill()
        except Exception:
            pass
        raise
    if writer_state is not None:
        writer_state["confirmed"] = True
    return result


def run_decide_task(
    config, client, manager, project, graph, worker, cancellation=None, *,
    identity: DecisionIdentity, commit_stats: dict | None = None,
    compacted_fact_ids: set[str] | None = None,
) -> str:
    release_status = "failed"
    container_mode = config.runtime.execution == "container"
    ledger_enabled = container_mode and bool(getattr(manager, "supports_session_ledger", False))
    container_name: str | None = None
    container_id: str | None = None
    container_ref: str | None = None
    pending_written = False
    writer_state: dict = {"confirmed": True}
    try:
        active_goal_ids = {goal.id for goal in project.goals if goal.status == "active"}
        open_steps = [
            step for step in project.steps
            if step.to is None
            and not step.abandoned
            and (getattr(step, "goal_id", None) is None or step.goal_id in active_goal_ids)
        ]
        recovery_attempts = getattr(
            getattr(getattr(config, "tasks", None), "execute", None),
            "recovery_attempts",
            3,
        )
        # Retry-capped unclaimed steps will never auto-run; if no steps are either
        # running or eligible for dispatch, Decide must not return an empty no-op.
        active_open_steps = [
            step for step in open_steps
            if step.worker is not None
            or (getattr(step, "failure_count", None) or 0) < recovery_attempts
        ]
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
        command = invoke_driver_build(
            driver.build_decide,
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
                    "decide session path mismatch project=%s execution=%s",
                    project.project.id, identity.execution_id,
                )
                return "failed"
        fact_files = _fact_file_commands(project, compacted_fact_ids)
        if fact_files:
            command.files = {**(getattr(command, "files", None) or {}), **fact_files}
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
            container_ref = container_id
            writer_state["confirmed"] = True
        else:
            container_ref = None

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
            container_ref,
            worker,
            command,
            config.tasks.decide.timeout,
            heartbeat,
            cancellation,
            writer_state=writer_state if ledger_enabled else None,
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
                open_steps_empty=not active_open_steps, max_steps=config.tasks.decide.max_steps,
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
            mutations = _salvage_mutations_against_graph(
                mutations, project, open_steps_empty=not active_open_steps,
            )
            mutations = _filter_unsafe_in_flight_abandons(mutations, project)
            mutations = _dedupe_step_proposals(mutations, project)
            if mutations and callable(getattr(client, "commit_decide", None)):
                commit_resp = client.commit_decide(
                    project.project.id, worker.name, mutations, identity=identity,
                )
                if _mutation_failed(
                    commit_resp, project.project.id, "commit_decide", goal_id="-",
                ):
                    return "failed"
                if commit_stats is not None and isinstance(getattr(commit_resp, "data", None), dict):
                    created = commit_resp.data.get("created_steps")
                    if isinstance(created, list):
                        commit_stats["created_steps"] = len(created)
                release_status = "succeeded"
                return "success"
            created_count = 0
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
                created_count += 1
            if commit_stats is not None:
                commit_stats["created_steps"] = created_count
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
            # Keep logs bounded and avoid echoing raw worker stderr/secrets, while
            # logging the exception class so parse vs schema failures stay distinct.
            LOG.warning(
                "decide output rejected project=%s reason=%s",
                project.project.id, type(exc).__name__,
            )
            return "failed"
    except Exception:
        LOG.exception("decide task failed project=%s", project.project.id)
        return "failed"
    finally:
        if ledger_enabled and pending_written and container_id and container_name is not None:
            complete_task_export(
                manager,
                project.project.id,
                identity.execution_id,
                container_name,
                container_id,
                termination_confirmed=bool(writer_state.get("confirmed")),
            )
        try:
            try:
                client.release_decide(
                    project.project.id, worker.name, identity=identity, status=release_status,
                )
            except TypeError:
                client.release_decide(project.project.id, worker.name)
        except Exception:
            LOG.exception("decide claim release failed project=%s", project.project.id)
