from __future__ import annotations

import json

import pytest

from cairn.dispatcher.contracts import (
    parse_json_output,
    validate_decide_payload,
    validate_execute_payload,
)
from cairn.dispatcher.runtime.diagnostics import pi_run_metrics, response_failure_reason
from cairn.dispatcher.runtime.process import ManagedProcess
from cairn.dispatcher.workers.adapters.pi import PiDriver


def test_parse_json_output_extracts_object_from_markdown_noise() -> None:
    assert parse_json_output('result:\n```json\n{"accepted": true, "data": {}}\n```') == {
        "accepted": True,
        "data": {},
    }


def test_parse_json_output_rejects_ambiguous_object_outside_response_fence() -> None:
    output = '''The current policy is {} and the goal remains active.
```json
{"accepted": true, "data": {"steps": [{"from": ["f001"], "description": "continue"}]}}
```'''
    with pytest.raises(ValueError, match="ambiguous JSON outside response fence"):
        parse_json_output(output)


@pytest.mark.parametrize("output", [
    'Result:\n```json\n{"accepted":true,"data":{}}\n```json',
    'Result:\n```yaml\n{"accepted":true,"data":{}}\n```',
    'Result:\n```json\n{"accepted":true,"data":{}}\n```\n```',
    'Result: "unterminated\n```json\n{"accepted":true,"data":{}}\n```',
    'Result:\n```json\n{"accepted":true,"data":{}}\n```\n"unterminated',
])
def test_parse_json_output_rejects_line_fence_corruption(output: str) -> None:
    with pytest.raises(ValueError):
        parse_json_output(output)


@pytest.mark.parametrize("output", [
    'Result: ```json\n{"accepted":true,"data":{}}',
    'prefix ``` extra\n```json\n{"accepted":true,"data":{}}\n```',
    '```json\n{"accepted":true,"data":{}}\n```\ntrailing ``` extra',
])
def test_parse_json_output_rejects_inline_fence_markers_outside_json(output: str) -> None:
    with pytest.raises(ValueError):
        parse_json_output(output)


def test_parse_json_output_allows_backticks_inside_json_strings() -> None:
    assert parse_json_output(
        'Result:\n```json\n{"accepted":true,"data":{"reason":"literal ``` value"}}\n```'
    )["data"]["reason"] == "literal ``` value"


def test_parse_json_output_preserves_unicode_line_separators_in_fenced_content() -> None:
    description = "step\u2028description\u2029kept"
    reason = "candidate\u2029reason\u2028kept"
    payload = {
        "accepted": True,
        "data": {
            "steps": [{"from": ["f001"], "description": description}],
            "conflict_candidates": [{
                "fact_ids": ["f001", "f002"],
                "evidence_ref": {"kind": "fact", "fact_id": "f001"},
                "reason": reason,
            }],
        },
    }
    parsed = parse_json_output(
        "Result:\r\n```json\r\n"
        + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        + "\r\n```"
    )
    assert parsed["data"]["steps"][0]["description"] == description
    assert parsed["data"]["conflict_candidates"][0]["reason"] == reason


def test_parse_json_output_rejects_unterminated_prose_prefixed_array_envelope() -> None:
    output = 'Result: [{"accepted":true,"data":{"description":"nested object"}}'
    with pytest.raises(ValueError, match="invalid JSON response"):
        parse_json_output(output)


def test_parse_json_output_rejects_closing_delimiter_before_response() -> None:
    with pytest.raises(ValueError, match="content before"):
        parse_json_output('Result: ] {"accepted":true,"data":{}}')


@pytest.mark.parametrize("output", [
    'Result:\n```json\n{"accepted":true,"data":{}}',
    '```json\n{"accepted":true,"data":{}}\n```\n```',
    'unterminated "preamble {"accepted":true,"data":{}}',
])
def test_parse_json_output_rejects_damaged_envelopes(output: str) -> None:
    with pytest.raises(ValueError):
        parse_json_output(output)


def test_execute_payload_rejects_unhashable_severity() -> None:
    with pytest.raises(ValueError, match="severity"):
        validate_execute_payload({
            "accepted": True,
            "data": {
                "description": "bounded",
                "finding": {
                    "title": "issue",
                    "description": "evidence",
                    "severity": [],
                },
            },
        })


def test_pi_diagnostics_bound_untrusted_lookup_keys() -> None:
    stdout = json.dumps({
        "type": "agent_end",
        "messages": [{
            "role": "assistant",
            "stopReason": [],
            "content": [{"type": "toolCall", "name": {"bad": "name"}}],
        }],
    })
    assert response_failure_reason(stdout) == "invalid_response"
    aggregate_metrics = pi_run_metrics(stdout)
    assert aggregate_metrics["stop_reasons"] == {"other": 1}
    assert aggregate_metrics["tools"] == {"other": 1}

    metrics = pi_run_metrics(json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": [],
            "content": [{"type": "toolCall", "name": []}],
        },
    }))
    assert metrics["stop_reasons"] == {"other": 1}
    assert metrics["tools"] == {"other": 1}


def test_pi_metrics_reads_retained_agent_end_aggregate() -> None:
    stdout = json.dumps({
        "type": "agent_end",
        "messages": [{
            "role": "assistant",
            "stopReason": "stop",
            "usage": {"input": 11, "output": 7, "cacheRead": 3, "cacheWrite": 0},
            "content": [{"type": "text", "text": '{"accepted":true,"data":{}}'}],
        }],
    })

    assert pi_run_metrics(stdout) == {
        "assistant_turns": 1,
        "tools": {},
        "errors": {},
        "stop_reasons": {"stop": 1},
        "token_usage": {"input": 11, "output": 7, "cacheRead": 3, "cacheWrite": 0},
    }


def test_pi_extractor_bounds_unhashable_envelope_fields_and_deep_lines() -> None:
    driver = PiDriver()
    malformed = [
        {"type": [], "message": {"role": "assistant", "content": []}},
        {"type": "message_end", "message": {"role": "assistant", "stopReason": []}},
    ]
    valid = {
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "stop",
            "content": [{"type": "text", "text": '{"accepted":true,"data":{}}'}],
        },
    }
    stdout = "\n".join([
        json.dumps(malformed[0]),
        "[" * 1200 + "0" + "]" * 1200,
        json.dumps(malformed[1]),
        json.dumps(valid),
    ])
    assert driver.extract_response_text(stdout, "") == '{"accepted":true,"data":{}}'
    assert pi_run_metrics(stdout)["assistant_turns"] == 2


def test_decide_payload_rejects_more_than_configured_steps() -> None:
    with pytest.raises(ValueError, match="at most 1"):
        validate_decide_payload(
            {
                "accepted": True,
                "data": {
                    "steps": [
                        {"from": ["f001"], "description": "one"},
                        {"from": ["f001"], "description": "two"},
                    ]
                },
            },
            open_steps_empty=True,
            max_steps=1,
        )


def test_decide_payload_requires_step_when_none_are_open() -> None:
    with pytest.raises(ValueError, match="at least one step"):
        validate_decide_payload(
            {"accepted": True, "data": {}},
            open_steps_empty=True,
            max_steps=3,
        )


def test_execute_payload_rejects_planning_text() -> None:
    with pytest.raises(ValueError):
        validate_execute_payload(parse_json_output("Need inspect files and keep working."))


def test_pi_driver_extracts_session_and_last_assistant_text() -> None:
    driver = PiDriver()
    stdout = "\n".join(
        [
            json.dumps({"type": "session", "id": "session-123"}),
            json.dumps(
                {
                    "type": "turn_end",
                    "message": {
                        "role": "assistant",
                        "content": [{"type": "text", "text": '{"accepted":true,"data":{}}'}],
                    },
                }
            ),
        ]
    )

    assert driver.extract_session(None, stdout, "") == "session-123"
    assert driver.extract_response_text(stdout, "") == '{"accepted":true,"data":{}}'


def test_pi_driver_preserves_unicode_line_separators_in_session_and_answer_events() -> None:
    driver = PiDriver()
    session_id = "session\u2028identifier"
    answer = '{"accepted":true,"data":{"description":"kept\u2029separator"}}'
    stdout = "\r\n".join([
        json.dumps({"type": "session", "id": session_id}, ensure_ascii=False),
        json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant", "stopReason": "stop",
                "content": [{"type": "text", "text": answer}],
            },
        }, ensure_ascii=False),
    ])
    assert driver.extract_session(None, stdout, "") == session_id
    assert driver.extract_response_text(stdout, "") == answer


def test_pi_driver_rejects_duplicate_envelope_members_and_uses_later_valid_record() -> None:
    driver = PiDriver()
    duplicate_stop = (
        '{"type":"message_end","message":{"role":"assistant",'
        '"stopReason":"aborted","stopReason":"stop",'
        '"content":[{"type":"text","text":"must-not-complete"}]}}'
    )
    valid_answer = '{"accepted":true,"data":{"description":"kept\u2028and\u2029kept"}}'
    valid = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "stop",
            "content": [{"type": "text", "text": valid_answer}],
        },
    }, ensure_ascii=False)

    assert driver.extract_response_text(f"{duplicate_stop}\n{valid}", "") == valid_answer
    with pytest.raises(ValueError, match="no assistant message"):
        driver.extract_response_text(duplicate_stop, "")


@pytest.mark.parametrize("stop_reason", [[], {}, 7, "unknown"])
def test_pi_driver_rejects_present_malformed_or_noncompleted_stop_reason_with_text(
    stop_reason,
) -> None:
    driver = PiDriver()
    stdout = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": stop_reason,
            "content": [{"type": "text", "text": '{"accepted":true,"data":{}}'}],
        },
    })
    with pytest.raises(ValueError, match="not a completed answer"):
        driver.extract_response_text(stdout, "")


def test_pi_driver_skips_plain_value_error_line_for_session_and_answer() -> None:
    driver = PiDriver()
    malformed = '{"too_large":' + ('9' * 5000) + '}'
    stdout = "\n".join([
        malformed,
        json.dumps({"type": "session", "id": "session-after-malformed"}),
        json.dumps({
            "type": "message_end",
            "message": {
                "role": "assistant", "stopReason": "stop",
                "content": [{"type": "text", "text": '{"accepted":true,"data":{}}'}],
            },
        }),
    ])
    assert driver.extract_session(None, stdout, "") == "session-after-malformed"
    assert driver.extract_response_text(stdout, "") == '{"accepted":true,"data":{}}'


def test_pi_driver_extracts_assistant_text_from_message_end() -> None:
    driver = PiDriver()
    stdout = "\n".join(
        [
            json.dumps(
                {
                    "type": "message_end",
                    "message": {
                        "role": "assistant",
                        "content": [
                            {"type": "thinking", "thinking": "done"},
                            {"type": "text", "text": '{"accepted":true,"data":{"description":"ok"}}'},
                        ],
                    },
                }
            ),
            json.dumps({"type": "agent_end", "messages": []}),
        ]
    )

    assert driver.extract_response_text(stdout, "") == (
        '{"accepted":true,"data":{"description":"ok"}}'
    )


def test_pi_driver_surfaces_assistant_provider_error_instead_of_session_header() -> None:
    driver = PiDriver()
    stdout = "\n".join(
        [
            json.dumps({"type": "session", "id": "session-123", "cwd": "/tmp/project"}),
            json.dumps(
                {
                    "type": "message_end",
                    "message": {
                        "role": "assistant",
                        "content": [],
                        "stopReason": "error",
                        "errorMessage": "400 Budget has been exceeded",
                    },
                }
            ),
        ]
    )

    with pytest.raises(RuntimeError, match="reported a provider error") as caught:
        driver.extract_response_text(stdout, "")
    assert "Budget has been exceeded" not in str(caught.value)


@pytest.mark.parametrize("content", [None, []])
def test_pi_driver_never_echoes_unknown_stop_reason_from_malformed_content(content) -> None:
    driver = PiDriver()
    secret = "MODEL-SECRET-UNKNOWN-STOP-REASON"
    stdout = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "content": content,
            "stopReason": secret,
        },
    })

    with pytest.raises(ValueError) as caught:
        driver.extract_response_text(stdout, "provider stderr must also stay hidden")

    assert "stopReason=unknown" in str(caught.value)
    assert secret not in str(caught.value)
    assert "provider stderr" not in str(caught.value)


def test_pi_driver_rejects_json_stream_without_assistant_message() -> None:
    driver = PiDriver()
    stdout = json.dumps({"type": "session", "id": "session-123", "cwd": "/tmp/project"})

    with pytest.raises(ValueError, match="no assistant message"):
        driver.extract_response_text(stdout, "")


def test_close_stream_closes_response_even_when_stream_close_fails() -> None:
    class Response:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class Stream:
        def __init__(self) -> None:
            self._response = Response()

        def close(self) -> None:
            raise ValueError("already closed")

    stream = Stream()
    ManagedProcess._close_stream(stream)

    assert stream._response.closed
