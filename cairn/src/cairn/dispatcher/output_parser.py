from __future__ import annotations

import json
import re
from typing import Any


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _reject_constant(_value):
    raise ValueError("non-finite numbers are not valid JSON")


def parse_pi_event(line: str) -> dict[str, Any] | None:
    try:
        value = json.loads(line, object_pairs_hook=_unique_object)
    except (ValueError, TypeError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def pi_assistant_message(event: dict[str, Any]) -> dict[str, Any] | None:
    event_type = event.get("type")
    if event_type == "agent_end":
        messages = event.get("messages")
    elif event_type in ("message", "message_end", "turn_end"):
        messages = [event.get("message")]
    else:
        return None
    if isinstance(messages, list):
        for message in reversed(messages):
            if isinstance(message, dict) and message.get("role") == "assistant":
                return message
    return None


def _quotes_balanced(text: str) -> bool:
    quoted = escaped = False
    for char in text:
        if escaped:
            escaped = False
        elif quoted and char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
    return not quoted and not escaped


def _first_json_start(text: str) -> int | None:
    """Find an envelope start without treating braces in quoted prose as JSON."""
    quoted = escaped = False
    for index, char in enumerate(text):
        if escaped:
            escaped = False
        elif quoted and char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif not quoted and char in "{[":
            return index
    if quoted or escaped:
        raise ValueError("unterminated quoted text before JSON response")
    return None


def extract_json_object(text: str) -> dict[str, Any]:
    """Read one complete object, never salvage children of a damaged envelope.

    Markdown fences and prose around an object remain supported. An invalid
    outer object is an error, even if a nested Step/Finding is independently
    valid JSON. Multiple answers, duplicate keys and non-JSON numbers fail closed.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("no JSON object found in output")
    segment = text.strip()
    fenced = False
    if not segment.startswith(("{", "[")):
        # JSON permits U+2028/U+2029 inside strings.  They are not transport
        # record delimiters and must survive fence extraction byte-for-byte.
        lines = re.split(r"\r\n|\n|\r", segment)
        delimiter_indexes = [
            index for index, line in enumerate(lines) if line.strip().startswith("```")
        ]
        if delimiter_indexes:
            if len(delimiter_indexes) != 2:
                raise ValueError("malformed JSON response fence")
            opening_index, closing_index = delimiter_indexes
            opening = lines[opening_index].strip().lower()
            closing = lines[closing_index].strip()
            if (
                opening not in {"```", "```json"}
                or closing != "```"
                or closing_index <= opening_index + 1
            ):
                raise ValueError("malformed JSON response fence")
            preamble = "\n".join(lines[:opening_index])
            postamble = "\n".join(lines[closing_index + 1:])
            for outside in (preamble, postamble):
                if (
                    "```" in outside
                    or any(c in outside for c in "{[}]")
                    or not _quotes_balanced(outside)
                ):
                    raise ValueError("ambiguous JSON outside response fence")
            segment = "\n".join(lines[opening_index + 1:closing_index]).strip()
            fenced = True
        else:
            start = _first_json_start(segment)
            if start is None:
                raise ValueError("no JSON object found in output")
            preamble = segment[:start]
            if "```" in preamble:
                raise ValueError("malformed JSON response fence")
            if any(c in preamble for c in "}]"):
                raise ValueError("unexpected closing delimiter in content before JSON response")
            if not _quotes_balanced(preamble):
                raise ValueError("malformed quoted content before JSON response")
            segment = segment[start:]

    decoder = json.JSONDecoder(object_pairs_hook=_unique_object, parse_constant=_reject_constant)
    try:
        parsed, end = decoder.raw_decode(segment)
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid JSON response at line {exc.lineno}, column {exc.colno}") from exc
    remainder = segment[end:].strip()
    if remainder and (
        fenced
        or any(c in remainder for c in '{}[]`')
        or not _quotes_balanced(remainder)
    ):
        raise ValueError("unexpected content after JSON response")
    if not isinstance(parsed, dict):
        raise ValueError("JSON response must be an object")
    return parsed


def serialization_diagnostic(text: str) -> str:
    """Describe syntax only, without echoing evidence, tokens, or string values.

    This is a repair prompt hint, never a parser or an automatic completion rule.
    The repaired response must still pass extract_json_object and its schema.
    """
    segment = text.strip()
    if segment.startswith('```'):
        segment = re.sub(r'^```(?:json)?\s*', '', segment, flags=re.IGNORECASE)
        segment = re.sub(r'\s*```$', '', segment)
    stack = []
    quoted = escaped = False
    mismatch = False
    for char in segment:
        if quoted:
            if escaped:
                escaped = False
            elif char == '\\':
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            quoted = True
        elif char in '{[':
            stack.append(char)
        elif char in '}]':
            if not stack or stack.pop() != ('{' if char == '}' else '['):
                mismatch = True
                break
    if quoted:
        return 'Validation diagnostic: unterminated string; do not guess missing evidence.'
    if stack and not mismatch:
        return f'Validation diagnostic: {len(stack)} object/array closing delimiters are missing. Close the OUTERMOST envelope too.'
    return 'Validation diagnostic: invalid syntax or schema. Verify the full envelope, field names, and all quote escaping.'
