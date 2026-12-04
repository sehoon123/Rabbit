from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import stat
import sys
from types import SimpleNamespace

from docker.errors import DockerException
import pytest

from cairn.dispatcher.contracts import parse_json_output
from cairn.dispatcher.runtime import cli_output
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess
from cairn.dispatcher.workers.adapters.pi import PiDriver


_BLOCK_BYTES = 64 * 1024
_BLOCKS = 256  # 16 MiB before the final answer
_DESCRIPTION = "한" * (32 * 1024)  # Bigger than the diagnostic preview in UTF-8.
_ANSWER = {"accepted": True, "data": {"description": _DESCRIPTION}}


def _container_process(chunks) -> ManagedProcess:
    api = SimpleNamespace(
        exec_create=lambda *_args, **_kwargs: {"Id": "exec"},
        exec_start=lambda *_args, **_kwargs: iter(chunks),
        exec_inspect=lambda *_args, **_kwargs: {"ExitCode": 0, "Running": False},
    )
    container = SimpleNamespace(id="test", client=SimpleNamespace(api=api))
    return ManagedProcess(container, ["unused"], {})


@pytest.mark.parametrize("split", range(len("출력".encode("utf-8")) + 1))
def test_managed_process_preserves_split_utf8_in_demuxed_streams(split: int) -> None:
    stdout = "출력".encode("utf-8")
    stderr = "오류".encode("utf-8")
    process = _container_process([
        (stdout[:split], None), (None, stderr[:split]),
        (stdout[split:], None), (None, stderr[split:]),
    ])
    process.start()
    result = process.communicate(timeout=5)
    assert result.pipes_drained
    assert (result.stdout, result.stderr) == ("출력", "오류")


def _digest(log):
    digest = hashlib.sha256()
    while chunk := log.read(_BLOCK_BYTES):
        digest.update(chunk)
    return digest.digest()


@pytest.mark.parametrize("backend", ["local", "container"])
def test_cli_output_keeps_head_tail_full_logs_and_final_json(backend, tmp_path: Path) -> None:
    response_bytes = json.dumps(_ANSWER, ensure_ascii=False).encode("utf-8")
    final = b"\n```json\n" + response_bytes + b"\n```\nfinished\n"
    stdout_chunk = b"a" * _BLOCK_BYTES
    stderr_chunk = b"z" * _BLOCK_BYTES
    if backend == "local":
        script = f"""
import json, sys
out, err = sys.stdout.buffer, sys.stderr.buffer
out.write(b'head\\r\\n')
err.write(b'err head\\n')
for _ in range({_BLOCKS}):
    out.write(b'a' * {_BLOCK_BYTES})
    err.write(b'z' * {_BLOCK_BYTES})
answer = {{'accepted': True, 'data': {{'description': '한' * {len(_DESCRIPTION)}}}}}
out.write(b'\\n```json\\n' + json.dumps(answer, ensure_ascii=False).encode('utf-8') + b'\\n```\\nfinished\\n')
err.write(b'\\nerr tail\\n')
"""
        process = LocalProcess([sys.executable, "-c", script], cwd=str(tmp_path), env=dict(os.environ))
    else:
        def chunks():
            yield b"head\r\n", b"err head\n"
            for _ in range(_BLOCKS):
                yield stdout_chunk, stderr_chunk
            for offset in range(0, len(final), 4096):
                yield final[offset:offset + 4096], None
            yield None, b"\nerr tail\n"

        process = _container_process(chunks())
    process.start()
    result = process.communicate(timeout=20)
    assert (result.returncode, result.pipes_drained) == (0, True)
    assert result.stdout_truncated and result.stderr_truncated
    assert len(result.stdout.encode()) <= cli_output.CLI_PREVIEW_BYTES
    assert len(result.stderr.encode()) <= cli_output.CLI_PREVIEW_BYTES
    assert result.stdout.startswith("head") and result.stdout.endswith("finished\n")
    assert result.stderr.startswith("err head") and result.stderr.endswith("err tail\n")
    assert cli_output.OUTPUT_TRUNCATION_MARKER in result.stdout and cli_output.OUTPUT_TRUNCATION_MARKER in result.stderr
    assert parse_json_output(result.stdout_for_response()) == _ANSWER
    assert len(result.stdout_for_response().encode()) < len(final) + 16

    for overflow, head, block, tail in (
        (result.stdout_overflow, b"head\r\n", stdout_chunk, final),
        (result.stderr_overflow, b"err head\n", stderr_chunk, b"\nerr tail\n"),
    ):
        assert overflow is not None and overflow.log is not None and not overflow.log_truncated
        with overflow.log as log:
            if os.name == "posix":
                assert stat.S_IMODE(os.fstat(log.fileno()).st_mode) == 0o600
            assert os.fstat(log.fileno()).st_size == len(head) + len(block) * _BLOCKS + len(tail)
            expected = hashlib.sha256(head)
            for _ in range(_BLOCKS):
                expected.update(block)
            expected.update(tail)
            assert _digest(log) == expected.digest()
        assert not Path(log.name).exists()


def test_cli_output_keeps_final_json_after_disk_budget_is_exhausted(monkeypatch) -> None:
    monkeypatch.setattr(cli_output, "CLI_LOG_BYTES", 70 * 1024)
    noise = b"padding\n" * (24 * 1024)
    process = _container_process([(noise, None), (b'{"accepted":false}', None)])
    process.start()
    result = process.communicate(timeout=5)
    assert parse_json_output(result.stdout_for_response()) == {"accepted": False}
    assert result.stdout_truncated and not result.stderr_truncated
    overflow = result.stdout_overflow
    assert overflow is not None and overflow.log is not None and overflow.log_truncated
    with overflow.log as log:
        assert log.read() == noise[:cli_output.CLI_LOG_BYTES]


@pytest.mark.parametrize("prefix, final, error", [
    (b"notes ", b'{"broken": {"accepted": false}', "invalid JSON response"),
    (b'notes {"earlier": true} ', b'{"accepted":false}', "unexpected content after"),
    (b"notes ", b'```json\n{"accepted":false}\n```\n', "malformed JSON response fence"),
])
def test_cli_output_does_not_make_damaged_or_ambiguous_output_parseable(prefix, final, error) -> None:
    # Put the damage outside the returned diagnostic tail so parsing the tail
    # alone would change the authority of the result.
    padding = b" " * cli_output.CLI_PREVIEW_BYTES
    process = _container_process([(prefix, None), (padding, None), (final, None)])
    process.start()
    result = process.communicate(timeout=5)
    assert result.stdout_truncated
    with pytest.raises(ValueError, match=error):
        parse_json_output(result.stdout_for_response())


def test_cli_output_rejects_an_oversized_answer_without_serving_a_partial_one(monkeypatch) -> None:
    monkeypatch.setattr(cli_output, "CLI_RESPONSE_BYTES", cli_output.CLI_PREVIEW_BYTES)
    oversized = b'{"description":"' + b'a' * cli_output.CLI_PREVIEW_BYTES + b'"}'
    process = _container_process([(oversized, None)])
    process.start()
    result = process.communicate(timeout=5)
    assert result.stdout_truncated and result.stdout_response_error == "output_limit"
    with pytest.raises(ValueError, match="output_limit"):
        result.stdout_for_response()


def test_cli_output_retains_whole_pi_cli_answer_and_session_frames() -> None:
    driver = PiDriver(local=True)
    session = b'{"type":"session","id":"fixture-session"}\n'
    message = json.dumps({"type": "agent_end", "messages": [
        {"role": "assistant", "stopReason": "stop", "content": [
            {"type": "text", "text": json.dumps(_ANSWER, ensure_ascii=False)},
        ]},
    ]}, ensure_ascii=False).encode("utf-8")
    noise = b'{"type":"other"}\n' * 8192
    process = _container_process([
        (session + noise, None), (message[:123], None), (message[123:] + b"\n", None), (noise, None),
    ])
    process.capture_pi_cli_response()
    process.start()
    result = process.communicate(timeout=5)
    assert result.stdout_truncated and "agent_end" not in result.stdout
    assert result.stdout_for_session() == result.retained_response_stdout
    assert driver.extract_session(None, result.stdout_for_session(), result.stderr) == "fixture-session"
    assert parse_json_output(driver.extract_response_text(result.stdout_for_response(), result.stderr)) == _ANSWER


@pytest.mark.parametrize(
    ("session_kind", "spill", "expected_session"),
    [
        pytest.param("complete", False, "fixture-session", id="session-in-short-capture"),
        pytest.param("complete", True, "fixture-session", id="session-in-spilled-capture"),
        pytest.param("missing", False, None, id="before-session"),
        pytest.param("unterminated", False, None, id="inside-session-frame"),
        pytest.param("oversized", True, None, id="oversized-session-frame"),
    ],
)
def test_cli_output_incomplete_pi_capture_keeps_only_complete_bounded_session_metadata(
    session_kind: str, spill: bool, expected_session: str | None,
) -> None:
    session = b'{"type":"session","id":"fixture-session"}'

    def chunks():
        if session_kind == "complete":
            yield session[:12], None
            yield session[12:] + b"\n", None
        yield b'{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"answer"}]}}\n', None
        if spill:
            yield b"noise\n" * cli_output.CLI_PREVIEW_BYTES, None
        if session_kind == "unterminated":
            yield session, None
        elif session_kind == "oversized":
            yield b'{"type":"session","id":"' + b"x" * cli_output.CLI_PREVIEW_BYTES + b'"}\n', None
        raise DockerException("stream failed")

    process = _container_process(chunks())
    process.capture_pi_cli_response()
    process.start()
    result = process.communicate(timeout=5)

    assert result.returncode == 0 and result.reaped and not result.pipes_drained
    assert result.stdout_overflow is not None
    assert (result.stdout_overflow.log is not None) is spill
    assert result.retained_response_stdout == ""
    assert result.stdout_for_session() == (session.decode() if expected_session else "")
    assert PiDriver().extract_session(None, result.stdout_for_session(), result.stderr) == expected_session
    with pytest.raises(ValueError, match="incomplete_response"):
        result.stdout_for_response()


def test_cli_output_does_not_substitute_an_older_pi_answer_for_an_oversized_frame(monkeypatch) -> None:
    monkeypatch.setattr(cli_output, "CLI_RESPONSE_BYTES", cli_output.CLI_PREVIEW_BYTES)
    previous = b'{"type":"message_end","message":{"role":"assistant","content":[]}}\n'
    oversized = b'{"type":"agent_end","messages":[{"role":"assistant","content":[{"type":"text","text":"' + (
        b"a" * cli_output.CLI_PREVIEW_BYTES
    ) + b'"}]}]}\n'
    process = _container_process([(previous, None), (oversized, None)])
    process.capture_pi_cli_response()
    process.start()
    result = process.communicate(timeout=5)
    assert result.stdout_truncated and result.stdout_response_error == "output_limit"
    with pytest.raises(ValueError, match="output_limit"):
        result.stdout_for_response()
