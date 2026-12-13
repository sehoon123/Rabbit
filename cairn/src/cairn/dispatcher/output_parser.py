from __future__ import annotations

import json
import re
from typing import Any

_FENCE_OPEN_RE = re.compile(r"^[ \t]*(`{3,})[ \t]*(?:([^\s`]+)(?:[ \t][^`\r\n]*)?)?\r?\n?$")
_FENCE_CLOSE_RE = re.compile(r"^[ \t]*(`{3,})[ \t]*\r?\n?$")
_UNCLOSED_JSON_FENCE_RE = re.compile(
    r"(?:^|\n)[ \t]*`{3,}[ \t]*(?:json(?:[ \t]+[^`\r\n]*)?)?[ \t]*\n",
    re.IGNORECASE,
)
# In free-text prose or mixed fenced output, require unmistakable Cairn envelope
# structure so quoted target API responses like {"result": "ok", "description": "..."}
# are never mistaken for the worker's final answer.
_PROSE_ENVELOPE_KEYS = frozenset({
    "accepted", "steps", "complete", "step_updates", "sub_goals", "finding", "findings",
})
_OUTER_ENVELOPE_START_RE = re.compile(r'\{\s*"(?:accepted|data)"\s*:')
_ANY_ENVELOPE_START_RE = re.compile(
    r'\{\s*"(?:accepted|data|steps|complete|step_updates|sub_goals|finding|findings)"\s*:'
)
_JSON_OBJECT_START_RE = re.compile(r'^\{\s*(?:"|\})')
_JSON_CONTAINER_BEFORE_RE = re.compile(r'(?:"\s*:|[\[,])\s*$')
_JSON_LINE_START_CHARS = ('"', "{", "[", "}", "]", ",")


def _reject_constant(_value):
    raise ValueError("non-finite numbers are not valid JSON")


def _normalize_newlines(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _looks_like_outer_envelope(text: str) -> bool:
    return _OUTER_ENVELOPE_START_RE.match(text.lstrip()) is not None


def _looks_like_any_envelope(text: str) -> bool:
    return _ANY_ENVELOPE_START_RE.match(text.lstrip()) is not None


def _looks_like_json_object_start(text: str) -> bool:
    return _JSON_OBJECT_START_RE.match(text.lstrip()) is not None


def _is_full_accepted_envelope(obj: dict[str, Any]) -> bool:
    return obj.get("accepted") is True and isinstance(obj.get("data"), dict)


def _scan_fenced_blocks(text: str) -> list[tuple[int, int, str, str]]:
    """Scan closed markdown fenced blocks sequentially so non-JSON fences (e.g. ```bash)
    never mis-pair with following ``` or ```json blocks. Supports CommonMark 3+ backtick
    fences and info strings with spaces.
    Returns (start, end, lang_lower, content) tuples.
    """
    blocks: list[tuple[int, int, str, str]] = []
    in_fence = False
    fence_start = 0
    fence_ticks = 3
    fence_lang = ""
    content_lines: list[str] = []
    offset = 0
    for line in text.splitlines(keepends=True):
        line_end = offset + len(line)
        if not in_fence:
            match = _FENCE_OPEN_RE.match(line)
            if match is not None:
                in_fence = True
                fence_start = offset
                fence_ticks = len(match.group(1))
                fence_lang = (match.group(2) or "").lower()
                content_lines = []
        else:
            close_match = _FENCE_CLOSE_RE.match(line)
            if close_match is not None and len(close_match.group(1)) >= fence_ticks:
                trimmed_end = line_end - 1 if line.endswith("\n") else line_end
                blocks.append((fence_start, trimmed_end, fence_lang, "".join(content_lines).strip()))
                in_fence = False
            else:
                content_lines.append(line)
        offset = line_end
    return blocks


def _mask_non_json_fences(text: str, all_fences: list[tuple[int, int, str, str]]) -> str:
    """Replace non-JSON fenced blocks (e.g. ```bash, ```http) with spaces while
    preserving newlines and offsets so shell snippets never interfere with JSON parsing.
    """
    non_json = [(s, e) for s, e, lang, _ in all_fences if lang not in ("", "json")]
    if not non_json:
        return text
    chars = list(text)
    for start, end in non_json:
        for idx in range(start, min(end, len(chars))):
            if chars[idx] != "\n":
                chars[idx] = " "
    return "".join(chars)


def _decode_objects_with_spans(
    text: str, decoder: json.JSONDecoder,
) -> list[tuple[int, int, dict[str, Any]]]:
    """Extract all top-level valid JSON objects with their [start, end) spans, left to right."""
    objects: list[tuple[int, int, dict[str, Any]]] = []
    pos = 0
    length = len(text)
    while pos < length:
        start = text.find("{", pos)
        if start < 0:
            break
        try:
            parsed, end = decoder.raw_decode(text, start)
        except (json.JSONDecodeError, ValueError):
            pos = start + 1
            continue
        if isinstance(parsed, dict):
            objects.append((start, end, parsed))
        pos = max(end, start + 1)
    return objects


def _pick_best_object(
    objects: list[dict[str, Any]],
    *,
    allow_any: bool = False,
) -> dict[str, Any] | None:
    if not objects:
        return None
    for obj in reversed(objects):
        if _is_full_accepted_envelope(obj):
            return obj
    for obj in reversed(objects):
        if "accepted" in obj:
            return obj
    for obj in reversed(objects):
        if _PROSE_ENVELOPE_KEYS & obj.keys():
            return obj
    if allow_any:
        return objects[-1]
    return None


def _broken_outer_starts(
    text: str,
    min_pos: int,
    valid_spans: list[tuple[int, int]],
    decoder: json.JSONDecoder,
) -> list[tuple[int, int | None, str, ValueError]]:
    """Find damaged {"accepted":... or {"data":... starts at >= min_pos outside valid_spans."""
    broken: list[tuple[int, int | None, str, ValueError]] = []
    for match in _OUTER_ENVELOPE_START_RE.finditer(text, min_pos):
        start = match.start()
        if any(s <= start < e for s, e in valid_spans):
            continue
        try:
            parsed, _end = decoder.raw_decode(text, start)
            if isinstance(parsed, dict):
                continue
        except json.JSONDecodeError as exc:
            broken.append((
                start,
                exc.pos,
                exc.msg,
                ValueError(f"invalid JSON response at line {exc.lineno}, column {exc.colno}"),
            ))
        except ValueError as exc:
            broken.append((start, None, "", ValueError(str(exc))))
    return broken


def _scan_between(between: str) -> tuple[int, bool, bool]:
    """Scan text from an earlier broken outer '{' up to obj_start.
    Returns (brace_depth, in_quoted_string, closed_outer).
    """
    depth = 0
    quoted = False
    escaped = False
    closed_outer = False
    for ch in between:
        if quoted:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quoted = False
        else:
            if ch == '"':
                quoted = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth <= 0:
                    closed_outer = True
                    depth = 0
    return depth, quoted, closed_outer


def _has_outer_closing_brace(after: str) -> bool:
    """Return True when `after` closes an outer `{` on JSON-structured lines,
    tracking JSON strings so `}` inside prose does not false-trigger.
    """
    lines = after.splitlines()
    if not lines:
        return False
    first_stripped = lines[0].lstrip()
    if first_stripped and not first_stripped.startswith(_JSON_LINE_START_CHARS):
        return False
    depth = 0
    quoted = False
    escaped = False
    for idx, line in enumerate(lines):
        if idx > 0 and not quoted:
            stripped = line.lstrip()
            if not stripped or not stripped.startswith(_JSON_LINE_START_CHARS):
                break
        for ch in line:
            if quoted:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    quoted = False
            else:
                if ch == '"':
                    quoted = True
                elif ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth < 0:
                        return True
    return False


def _has_unbalanced_close_after_quote(after: str) -> bool:
    """Return True when `after` closes an outer `{` or `[` right after a quote or
    closer, ignoring balanced prose JSON like `{"status": "ok"}` or `(fixed })`.
    """
    brace_depth = 0
    bracket_depth = 0
    prev_non_ws = ""
    for ch in after:
        if ch == "{":
            brace_depth += 1
        elif ch == "}":
            brace_depth -= 1
            if brace_depth < 0 and prev_non_ws in ('"', "}", "]"):
                return True
        elif ch == "[":
            bracket_depth += 1
        elif ch == "]":
            bracket_depth -= 1
            if bracket_depth < 0 and prev_non_ws in ('"', "}", "]"):
                return True
        if not ch.isspace():
            prev_non_ws = ch
    return False


def _is_nested_in_broken_outer(
    text: str,
    obj_start: int,
    obj_end: int | None,
    broken_outers: list[tuple[int, int | None, str, ValueError]],
) -> bool:
    """Return True when obj_start lies inside an earlier damaged outer envelope."""
    for outer_start, fail_pos, fail_msg, _ in broken_outers:
        if outer_start >= obj_start:
            continue
        between = text[outer_start:obj_start]
        _depth, quoted, closed_outer = _scan_between(between)
        if closed_outer:
            continue
        if fail_pos is not None and fail_pos > obj_start:
            return True
        is_string_damage = (
            fail_pos is not None
            and (
                fail_msg.startswith((
                    "Invalid control character",
                    "Invalid \\escape",
                    "Invalid \\uXXXX",
                ))
                or (
                    fail_msg.startswith("Expecting ',' delimiter")
                    and text[outer_start:fail_pos].rstrip().endswith('"')
                )
            )
        )
        if is_string_damage:
            if fail_pos == obj_start:
                if between.rstrip(" \t").endswith('"'):
                    return True
                continue
            if quoted:
                return True
            if obj_end is not None:
                after = text[obj_end:]
                if (
                    _has_unbalanced_close_after_quote(after)
                    or re.search(r"^\s*\}\s*$", after, re.MULTILINE) is not None
                    or _has_outer_closing_brace(after)
                ):
                    return True
            elif _JSON_CONTAINER_BEFORE_RE.search(between):
                return True
        elif obj_end is not None and _has_outer_closing_brace(text[obj_end:]):
            return True
    return False


def _analyze_region(
    text: str, decoder: json.JSONDecoder,
) -> tuple[list[dict[str, Any]], ValueError | None]:
    """Decode top-level objects in text and report any trailing broken outer envelope,
    never letting a nested child object inside a damaged outer envelope masquerade as
    a top-level Cairn answer.
    """
    raw_spans = _decode_objects_with_spans(text, decoder)
    raw_bounds = [(s, e) for s, e, _ in raw_spans]
    broken = _broken_outer_starts(text, 0, raw_bounds, decoder)
    top_spans = [
        (s, e, obj)
        for s, e, obj in raw_spans
        if not _is_nested_in_broken_outer(text, s, e, broken)
    ]
    last_valid_accepted_end = max(
        (e for _, e, obj in top_spans if _is_full_accepted_envelope(obj)),
        default=0,
    )
    trailing_broken = [
        err for start, _, _, err in broken
        if start >= last_valid_accepted_end
        and not _is_nested_in_broken_outer(text, start, None, broken)
    ]
    error = trailing_broken[-1] if trailing_broken else None
    return [obj for _, _, obj in top_spans], error


def extract_json_object(text: str) -> dict[str, Any]:
    """Extract the final valid JSON object from model output without discarding good work
    over surrounding prose or multiple markdown code blocks, while refusing to steal
    nested child objects from a damaged outer envelope or mistake target JSON for a Fact.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError("no JSON object found in output")
    segment = _normalize_newlines(text).strip()
    decoder = json.JSONDecoder(parse_constant=_reject_constant)

    # Fast path: the entire trimmed output is a single JSON object.
    if segment.startswith("{"):
        try:
            parsed, end = decoder.raw_decode(segment)
            if isinstance(parsed, dict) and not segment[end:].strip():
                return parsed
        except json.JSONDecodeError as exc:
            if _looks_like_outer_envelope(segment) or (
                _looks_like_json_object_start(segment)
                and required_closing_delimiters(segment) is not None
            ):
                raise ValueError(
                    f"invalid JSON response at line {exc.lineno}, column {exc.colno}"
                ) from exc
        except ValueError:
            pass

    all_fences = _scan_fenced_blocks(segment)
    json_fences = [fence for fence in all_fences if fence[2] in ("", "json")]
    masked = _mask_non_json_fences(segment, all_fences)

    if json_fences:
        trailing = masked[json_fences[-1][1]:]
        trailing_objects: list[dict[str, Any]] = []
        if trailing.strip():
            trailing_objects, trailing_error = _analyze_region(trailing, decoder)
            if trailing_error is not None:
                raise trailing_error
            unclosed_matches = list(_UNCLOSED_JSON_FENCE_RE.finditer(trailing))
            if unclosed_matches:
                unclosed_body = trailing[unclosed_matches[-1].end():].strip()
                if _looks_like_any_envelope(unclosed_body):
                    try:
                        decoder.raw_decode(unclosed_body)
                    except json.JSONDecodeError as exc:
                        raise ValueError(
                            f"invalid JSON response at line {exc.lineno}, column {exc.colno}"
                        ) from exc
            for obj in reversed(trailing_objects):
                if _is_full_accepted_envelope(obj):
                    return obj

        is_sole_fenced_block = (
            len(all_fences) == 1
            and len(json_fences) == 1
            and json_fences[0][0] == 0
            and json_fences[0][1] == len(segment)
        )
        fenced_objects: list[dict[str, Any]] = []
        pending_fence_error: ValueError | None = None
        last_fence_damaged_envelope = False
        for index, (_, _, _, block) in enumerate(json_fences):
            try:
                parsed, end = decoder.raw_decode(block)
                if isinstance(parsed, dict) and not block[end:].strip():
                    fenced_objects.append(parsed)
                    continue
            except json.JSONDecodeError as exc:
                if _looks_like_any_envelope(block) or (
                    _looks_like_json_object_start(block)
                    and required_closing_delimiters(block) is not None
                ):
                    pending_fence_error = ValueError(
                        f"invalid JSON response at line {exc.lineno}, column {exc.colno}"
                    )
                    if index == len(json_fences) - 1 and _looks_like_any_envelope(block):
                        last_fence_damaged_envelope = True
                    continue
            except ValueError:
                pass
            block_objects, block_error = _analyze_region(block, decoder)
            fenced_objects.extend(block_objects)
            if block_error is not None:
                pending_fence_error = block_error
                if index == len(json_fences) - 1:
                    last_fence_damaged_envelope = True
        if last_fence_damaged_envelope and pending_fence_error is not None:
            raise pending_fence_error
        best = _pick_best_object(fenced_objects + trailing_objects, allow_any=is_sole_fenced_block)
        if best is not None:
            return best
        if pending_fence_error is not None:
            raise pending_fence_error

    # Free-text fallback: analyze masked text (ignoring ```bash/```http snippets).
    top_objects, free_error = _analyze_region(masked, decoder)
    if free_error is not None:
        raise free_error
    best = _pick_best_object(top_objects, allow_any=False)
    if best is not None:
        return best

    candidate = _extract_serialization_segment(segment)
    if _looks_like_json_object_start(candidate):
        try:
            decoder.raw_decode(candidate)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON response at line {exc.lineno}, column {exc.colno}") from exc
    raise ValueError("no JSON object found in output")


def _extract_serialization_segment(text: str) -> str:
    segment = _normalize_newlines(text).strip()
    if _looks_like_outer_envelope(segment) or segment.startswith("["):
        return re.sub(r"\n[ \t]*`{3,}[ \t]*$", "", segment).strip()
    decoder = json.JSONDecoder(parse_constant=_reject_constant)
    all_fences = _scan_fenced_blocks(segment)
    json_fences = [fence for fence in all_fences if fence[2] in ("", "json")]
    masked = _mask_non_json_fences(segment, all_fences)
    tail_start = all_fences[-1][1] if all_fences else 0
    tail_valid_spans = [
        (tail_start + s, tail_start + e)
        for s, e, _ in _decode_objects_with_spans(masked[tail_start:], decoder)
    ]
    broken = _broken_outer_starts(masked, tail_start, tail_valid_spans, decoder)
    top_broken = [
        entry for entry in broken
        if not _is_nested_in_broken_outer(masked, entry[0], None, broken)
    ]
    if top_broken:
        tail = segment[top_broken[-1][0]:]
        return re.sub(r"\n[ \t]*`{3,}[ \t]*$", "", tail).strip()
    after_last = segment[tail_start:]
    unclosed_matches = list(_UNCLOSED_JSON_FENCE_RE.finditer(after_last))
    if unclosed_matches:
        after = after_last[unclosed_matches[-1].end():].strip()
        if after.startswith("{"):
            return after
    if "```" in after_last:
        # Handle unclosed trailing markdown fence (e.g. truncated mid-output).
        last_unclosed = after_last.rfind("```")
        after = re.sub(
            r"^`{3,}[ \t]*(?:json(?:[ \t]+[^`\r\n]*)?)?[ \t]*\n?",
            "",
            after_last[last_unclosed:],
            flags=re.IGNORECASE,
        ).strip()
        if after.startswith("{"):
            return after
    if json_fences:
        return json_fences[-1][3]
    if not all_fences and "```" in segment:
        stripped = re.sub(
            r"^`{3,}[ \t]*(?:json(?:[ \t]+[^`\r\n]*)?)?[ \t]*\n?",
            "",
            segment,
            flags=re.IGNORECASE,
        )
        return re.sub(r"\n?[ \t]*`{3,}[ \t]*$", "", stripped).strip()
    start = after_last.find("{")
    if start >= 0:
        return after_last[start:]
    return segment


def _serialization_state(text: str) -> tuple[list[str], bool, bool]:
    segment = _extract_serialization_segment(text)
    stack: list[str] = []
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
    return stack, quoted, mismatch


def required_closing_delimiters(text: str) -> str | None:
    """Return only the closing suffix forced by otherwise balanced JSON delimiters."""
    stack, quoted, mismatch = _serialization_state(text)
    if quoted or mismatch or not stack:
        return None
    return ''.join('}' if opener == '{' else ']' for opener in reversed(stack))


def apply_closing_delimiters(text: str, suffix: str) -> str:
    """Append missing closing delimiters directly to the unwrapped JSON segment."""
    return _extract_serialization_segment(text) + suffix


def serialization_diagnostic(text: str) -> str:
    """Describe syntax only, without echoing evidence, tokens, or string values."""
    stack, quoted, mismatch = _serialization_state(text)
    if quoted:
        return 'Validation diagnostic: unterminated string; do not guess missing evidence.'
    if stack and not mismatch:
        return f'Validation diagnostic: {len(stack)} object/array closing delimiters are missing. Close the OUTERMOST envelope too.'
    return 'Validation diagnostic: invalid syntax or schema. Verify the full envelope, field names, and all quote escaping.'

