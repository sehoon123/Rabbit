from __future__ import annotations

import logging
from typing import Any

from cairn.dispatcher.output_parser import extract_json_object

LOG = logging.getLogger(__name__)


def parse_json_output(stdout: str) -> dict[str, Any]:
    return extract_json_object(stdout)


def _unwrap_wrapped_payload(payload: dict[str, Any]) -> tuple[bool | None, dict[str, Any] | None]:
    accepted = payload.get("accepted")
    if accepted is False:
        return False, None
    if accepted is True:
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ValueError("data must be an object")
        return True, data
    return None, None


# ── Decide payload validation ──────────────────────────────────────────

def _non_empty_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be a non-empty string")
    return value.strip()


def _coerce_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            return default
    return default


def _dedup_fact_ids(value: Any, field: str, *, allow_empty: bool = False) -> list[str]:
    if isinstance(value, str) and value.strip():
        value = [value]
    if not isinstance(value, list):
        if allow_empty:
            return []
        raise ValueError(f"{field} must be an array")
    seen: set[str] = set()
    result: list[str] = []
    for item in value:
        if not isinstance(item, str):
            continue
        cleaned = item.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            result.append(cleaned)
    if not result and not allow_empty:
        raise ValueError(f"{field} must be a non-empty array")
    return result


def _validate_complete(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("complete must be an object")
    return {
        "goal_id": _non_empty_string(value.get("goal_id"), "complete.goal_id"),
        "from": _dedup_fact_ids(value.get("from"), "complete.from"),
        "description": _non_empty_string(value.get("description"), "complete.description"),
    }


def _validate_steps(value: Any, max_steps: int) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        raise ValueError("steps must be an array")
    result: list[dict[str, Any]] = []
    for step in value:
        if len(result) >= max_steps:
            break
        if not isinstance(step, dict):
            continue
        desc = step.get("description")
        if not isinstance(desc, str) or not desc.strip():
            continue
        from_ids = _dedup_fact_ids(step.get("from"), "step.from", allow_empty=True)
        if not from_ids:
            from_ids = ["origin"]
        item: dict[str, Any] = {
            "from": from_ids,
            "description": desc.strip(),
            "priority": _coerce_int(step.get("priority", 0), 0),
        }
        goal_id = step.get("goal_id")
        if isinstance(goal_id, str) and goal_id.strip():
            item["goal_id"] = goal_id.strip()
        result.append(item)
    return result


def _validate_step_updates(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for update in value:
        if not isinstance(update, dict):
            continue
        raw_id = update.get("id")
        if not isinstance(raw_id, str) or not raw_id.strip():
            continue
        step_id = raw_id.strip()
        if step_id in seen:
            continue
        if update.get("action") == "abandon" or update.get("abandoned") is True:
            seen.add(step_id)
            result.append({"id": step_id, "action": "abandon"})
            continue
        if "priority" in update and not isinstance(update["priority"], bool):
            seen.add(step_id)
            result.append({"id": step_id, "priority": _coerce_int(update["priority"], 0)})
    return result


def _validate_sub_goals(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        return []
    result: list[dict[str, Any]] = []
    for sub_goal in value:
        if not isinstance(sub_goal, dict):
            continue
        action = sub_goal.get("action")
        if action == "create":
            desc = sub_goal.get("description")
            if not isinstance(desc, str) or not desc.strip():
                continue
            item: dict[str, Any] = {
                "action": "create",
                "description": desc.strip(),
                "priority": _coerce_int(sub_goal.get("priority", 0), 0),
            }
            parent = sub_goal.get("parent_goal_id")
            if isinstance(parent, str) and parent.strip():
                item["parent_goal_id"] = parent.strip()
            result.append(item)
        elif action == "delete":
            raw_id = sub_goal.get("id")
            if isinstance(raw_id, str) and raw_id.strip():
                result.append({"action": "delete", "id": raw_id.strip()})
    return result


_DECIDE_MUTATION_KEYS = frozenset({"complete", "steps", "step_updates", "sub_goals"})


def validate_decide_payload(
    payload: dict[str, Any], open_steps_empty: bool, max_steps: int,
) -> tuple[str, dict[str, Any] | None]:
    accepted, data = _unwrap_wrapped_payload(payload)
    if accepted is False:
        return "rejected", None
    if accepted is None:
        if not isinstance(payload, dict):
            raise ValueError("accepted must be true or false")
        if not (_DECIDE_MUTATION_KEYS & payload.keys()):
            raise ValueError("unrecognized decide payload")
        data = payload

    if not isinstance(data, dict):
        raise ValueError("accepted must be true or false")

    complete = data.get("complete")
    if complete is not None:
        return "complete", _validate_complete(complete)

    mutations: dict[str, Any] = {}
    had_invalid_items = False
    if data.get("steps") is not None:
        raw_steps = data["steps"]
        validated_steps = _validate_steps(raw_steps, max_steps)
        if isinstance(raw_steps, list) and raw_steps and not validated_steps:
            had_invalid_items = True
        mutations["steps"] = validated_steps
    if data.get("step_updates") is not None:
        raw_updates = data["step_updates"]
        if not isinstance(raw_updates, list):
            had_invalid_items = True
        else:
            validated_updates = _validate_step_updates(raw_updates)
            if raw_updates and not validated_updates:
                had_invalid_items = True
            mutations["step_updates"] = validated_updates
    if data.get("sub_goals") is not None:
        raw_sub_goals = data["sub_goals"]
        if not isinstance(raw_sub_goals, list):
            had_invalid_items = True
        else:
            validated_sub_goals = _validate_sub_goals(raw_sub_goals)
            if raw_sub_goals and not validated_sub_goals:
                had_invalid_items = True
            mutations["sub_goals"] = validated_sub_goals

    if open_steps_empty and not mutations.get("steps"):
        raise ValueError("at least one step is required when open_steps is empty")
    if any(mutations.values()):
        populated = [key for key, value in mutations.items() if value]
        if len(populated) == 1:
            return populated[0], {populated[0]: mutations[populated[0]]}
        return "mutations", mutations

    extra_keys = set(data) - _DECIDE_MUTATION_KEYS
    if had_invalid_items or extra_keys:
        raise ValueError("decide payload has no valid mutations")
    return "noop", None


# ── Execute payload validation ─────────────────────────────────────────

_VALID_TEST_RESULTS = {"supported", "not_observed", "inconclusive", "execution_error"}
_VALID_SEVERITIES = {"critical", "high", "medium", "low", "info"}
_KNOWN_FINDING_KEYS = {
    "title", "description", "severity", "kind", "data",
    "verification", "verification_detail",
}


def _normalize_finding(raw: dict[str, Any]) -> dict[str, Any] | None:
    finding = dict(raw)
    title_raw = finding.get("title")
    desc_raw = finding.get("description")
    title = title_raw.strip() if isinstance(title_raw, str) and title_raw.strip() else ""
    description = desc_raw.strip() if isinstance(desc_raw, str) and desc_raw.strip() else ""
    if not title and not description:
        return None
    if not title:
        title = description[:120]
    if not description:
        description = title

    raw_severity = finding.get("severity")
    severity = str(raw_severity).strip().lower() if isinstance(raw_severity, str) and raw_severity.strip() else "info"
    if severity not in _VALID_SEVERITIES:
        severity = "info"

    raw_kind = finding.get("kind")
    kind = raw_kind.strip() if isinstance(raw_kind, str) and raw_kind.strip() else "security_vulnerability"

    structured_data = finding.get("data")
    structured_data = dict(structured_data) if isinstance(structured_data, dict) else {}

    # Absorb any extra keys (endpoint, location, poc, evidence, acquired, etc.)
    # into finding.data instead of discarding a hard-won finding.
    for key, val in finding.items():
        if key not in _KNOWN_FINDING_KEYS and val is not None:
            if key not in structured_data:
                structured_data[key] = val

    validated: dict[str, Any] = {
        "title": title,
        "description": description,
        "severity": severity,
        "kind": kind,
        "data": structured_data,
    }
    for field in ("verification", "verification_detail"):
        val = finding.get(field)
        if not (isinstance(val, str) and val.strip()):
            val = structured_data.get(field)
        if isinstance(val, str) and val.strip():
            validated[field] = val.strip()
    return validated


def _negative_test_missing_fields(raw_test: Any) -> list[str]:
    """Return missing/invalid structural fields for a negative result's test record."""
    if not isinstance(raw_test, dict):
        return ["test"]
    missing: list[str] = []
    for field in ("key", "question", "method"):
        value = raw_test.get(field)
        if not isinstance(value, str) or not value.strip():
            missing.append(field)
    condition = raw_test.get("condition_fact_ids")
    if isinstance(condition, str):
        if not condition.strip():
            missing.append("condition_fact_ids")
    elif isinstance(condition, list):
        if not condition or any(
            not isinstance(item, str) or not item.strip() for item in condition
        ):
            missing.append("condition_fact_ids")
    else:
        missing.append("condition_fact_ids")
    return missing


def validate_execute_payload(payload: dict[str, Any]) -> tuple[str, dict[str, Any] | None]:
    accepted, data = _unwrap_wrapped_payload(payload)
    if accepted is False:
        return "rejected", None
    if accepted is None:
        if not isinstance(payload, dict):
            raise ValueError("accepted must be true or false")
        data = payload

    if not isinstance(data, dict):
        raise ValueError("accepted must be true or false")

    # Collect findings (singular `finding` or plural `findings`) first so they can
    # also act as a description fallback if the model omitted top-level description.
    raw_findings: list[dict[str, Any]] = []
    if isinstance(data.get("findings"), list):
        raw_findings.extend(item for item in data["findings"] if isinstance(item, dict))
    single_finding = data.get("finding")
    if isinstance(single_finding, dict):
        raw_findings.append(single_finding)
    elif isinstance(single_finding, list):
        raw_findings.extend(item for item in single_finding if isinstance(item, dict))

    validated_findings = [
        normalized for item in raw_findings
        if (normalized := _normalize_finding(item)) is not None
    ]

    description = data.get("description")
    if not isinstance(description, str) or not description.strip():
        for alt_key in ("summary", "observation", "result", "message"):
            alt = data.get(alt_key)
            if isinstance(alt, str) and alt.strip():
                description = alt
                break
    if (not isinstance(description, str) or not description.strip()) and validated_findings:
        description = validated_findings[0]["description"]
    if not isinstance(description, str) or not description.strip():
        raise ValueError("description is required")

    result: dict[str, Any] = {"description": description.strip()}

    raw_test_result = data.get("test_result")
    if isinstance(raw_test_result, str) and raw_test_result.strip():
        normalized_tr = raw_test_result.strip().lower()
        if normalized_tr in _VALID_TEST_RESULTS:
            result["test_result"] = normalized_tr

    raw_test = data.get("test")
    if result.get("test_result") == "not_observed":
        missing_fields = _negative_test_missing_fields(raw_test)
        if missing_fields:
            LOG.warning(
                "execute negative result metadata incomplete; downgraded to inconclusive missing=%s",
                ",".join(missing_fields),
            )
            result["test_result"] = "inconclusive"
            raw_test = None
    if isinstance(raw_test, dict):
        key = raw_test.get("key")
        question = raw_test.get("question")
        if isinstance(key, str) and key.strip():
            validated_test: dict[str, Any] = {
                "key": key.strip()[:64],
                "question": (
                    question.strip() if isinstance(question, str) and question.strip()
                    else result["description"][:200]
                ),
                "condition_fact_ids": _dedup_fact_ids(
                    raw_test.get("condition_fact_ids"), "test.condition_fact_ids", allow_empty=True
                ),
            }
            method = raw_test.get("method")
            if isinstance(method, str) and method.strip():
                validated_test["method"] = method.strip()
            result["test"] = validated_test

    if validated_findings:
        result["findings"] = validated_findings
        result["finding"] = validated_findings[0]

    if data.get("acquired") is not None:
        result["acquired"] = data["acquired"]

    return "fact", result
