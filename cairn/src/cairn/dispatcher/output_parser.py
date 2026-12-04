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


def _line_spans(text: str):
    """Yield line content and content-preserving character offsets.

    Only CR and LF delimit transport lines. JSON strings may contain U+2028 or
    U+2029, and those characters must remain part of a candidate object.
    """
    start = 0
    for match in re.finditer(r"\r\n|\n|\r", text):
        yield text[start:match.start()], start, match.end()
        start = match.end()
    yield text[start:], start, len(text)


def _fenced_json_segments(text: str):
    opening_end: int | None = None
    for line, line_start, next_start in _line_spans(text):
        delimiter = line.strip().lower()
        if opening_end is None:
            if delimiter in {"```", "```json"}:
                opening_end = next_start
        elif line.strip() == "```":
            yield text[opening_end:line_start]
            opening_end = None


def _first_decodable_object(text: str, decoder: json.JSONDecoder) -> dict[str, Any] | None:
    """Return the first syntactically valid JSON object beginning in *text*."""
    for index, char in enumerate(text):
        if char != "{":
            continue
        try:
            value, _end = decoder.raw_decode(text, index)
        except (ValueError, TypeError, RecursionError):
            continue
        if isinstance(value, dict):
            return value
    return None


def extract_json_object(text: str) -> dict[str, Any]:
    """Extract the first valid object from a model response.

    Models may emit private-thinking residue, an explanation, or Markdown around
    the requested object. Prefer valid objects in JSON/untagged code fences, then
    scan the complete response so malformed prose before one object is harmless.
    Duplicate keys and non-JSON numeric constants never make a candidate valid.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("no JSON object found in output")

    decoder = json.JSONDecoder(
        object_pairs_hook=_unique_object,
        parse_constant=_reject_constant,
    )
    for segment in _fenced_json_segments(text):
        parsed = _first_decodable_object(segment, decoder)
        if parsed is not None:
            return parsed

    parsed = _first_decodable_object(text, decoder)
    if parsed is not None:
        return parsed
    raise ValueError("no valid JSON object found in output")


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
