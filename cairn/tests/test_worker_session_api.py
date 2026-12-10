import json
import os
from pathlib import Path

import pytest

from cairn.server.routers import web_api

FIXTURE = Path(__file__).parent / "fixtures" / "worker_session.jsonl"


def _write_jsonl(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{json.dumps(record)}\n" for record in records), encoding="utf-8")


def _install_fixture(tmp_path: Path, worker: str = "worker-a") -> Path:
    target = tmp_path / worker / "sessions" / "fixture.jsonl"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(FIXTURE.read_text(encoding="utf-8"), encoding="utf-8")
    return target


def test_worker_session_parses_real_pi_jsonl_fields(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    _install_fixture(tmp_path)

    result = web_api.worker_session("worker-a")
    events = result["events"]
    thinking = next(event for event in events if event["kind"] == "thinking")
    call = next(event for event in events if event["kind"] == "tool_call")
    tool_result = next(event for event in events if event["kind"] == "tool_result")

    assert result["session_file"] == "fixture.jsonl"
    assert result["session_started_at"] == "2026-12-10T12:00:00Z"
    assert result["model"] == "DeepSeek-V4.1-Flash"
    assert result["thinking_level"] == "high"
    assert thinking["text"] == "I should check the log."
    assert thinking["timestamp"] == "2026-12-10T12:00:03Z"
    assert thinking["durationMs"] == 3000
    assert call["command"] == "sleep 43; tail -1 log"
    assert call["arguments"] == {"command": "sleep 43; tail -1 log"}
    assert call["toolCallId"] == "call-1"
    assert tool_result["toolName"] == "bash"
    assert tool_result["toolCallId"] == "call-1"
    assert tool_result["isError"] is False
    assert tool_result["durationMs"] == 43000
    assert tool_result["timestamp"] == "2026-12-10T12:00:46Z"
    assert all(event["id"].count(":") == 1 for event in events)


def test_worker_session_extracts_progress_from_result_tail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    _install_fixture(tmp_path)

    result = web_api.worker_session("worker-a")
    tool_result = next(event for event in result["events"] if event["kind"] == "tool_result")
    progress = tool_result["progress"]

    assert progress["done"] == 196713
    assert progress["total"] == 1108932
    assert progress["rate_per_s"] == 622.4
    assert progress["percent"] == pytest.approx(17.7)
    assert "[.] 196713/1108932 622.4/s" in tool_result["tail"]
    assert "banner line 1" not in tool_result["tail"]
    assert tool_result["truncated"] is True
    assert result["progress"]["done"] == 196713
    assert result["progress"]["observed_at"] == "2026-12-10T12:00:46Z"


def test_worker_session_derives_tool_running_phase_and_current_action(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    records = [json.loads(line) for line in FIXTURE.read_text(encoding="utf-8").splitlines()][:-1]
    _write_jsonl(tmp_path / "worker-b" / "sessions" / "running.jsonl", records)

    result = web_api.worker_session("worker-b")

    assert result["phase"] == "tool_running"
    assert result["phase_since"] == "2026-12-10T12:00:03Z"
    assert result["current_action"]["tool"] == "bash"
    assert result["current_action"]["toolCallId"] == "call-1"
    assert result["current_action"]["expected_seconds"] == 45


def test_worker_session_accepts_legacy_tool_use_and_json_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    records = [
        {"type": "session", "timestamp": "2026-12-10T12:00:00Z", "cwd": "/tmp"},
        {
            "type": "message",
            "timestamp": "2026-12-10T12:00:01Z",
            "message": {
                "role": "assistant",
                "content": [
                    {
                        "type": "toolUse",
                        "id": "legacy-call",
                        "name": "read",
                        "arguments": '{"path":"/tmp/result.txt"}',
                    }
                ],
            },
        },
    ]
    _write_jsonl(tmp_path / "legacy" / "sessions" / "legacy.jsonl", records)

    call = next(event for event in web_api.worker_session("legacy")["events"] if event["kind"] == "tool_call")

    assert call["arguments"] == {"path": "/tmp/result.txt"}
    assert call["command"] == "/tmp/result.txt"


def test_output_summary_and_error_classification() -> None:
    text = "\n".join([*(f"old-{index}" for index in range(20)), "[.] 9/10 2.5/s"])
    summary = web_api.summarize_output(text, max_tail_lines=3, max_chars=80)

    assert summary["tail"].endswith("[.] 9/10 2.5/s")
    assert "old-0" not in summary["tail"]
    assert summary["progress"]["done"] == 9
    assert summary["progress"]["eta_seconds"] == 0
    assert web_api.classify_error("Command timed out after 45 seconds", True) == "blind_window"
    assert web_api.classify_error("cannot access missing\nCommand exited with code 1", True) == "noise"
    assert web_api.classify_error("/bin/bash: nope: command not found", True) == "bug"
    assert web_api.classify_error("NETERR:ConnectionResetError", True) == "infra"


def test_worker_session_keeps_last_events_and_tolerates_incomplete_tail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    session = tmp_path / "worker-c" / "sessions" / "session.jsonl"
    records = [
        {
            "type": "message",
            "timestamp": f"2026-12-10T12:00:{index:02d}Z",
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": f"event-{index}"}],
            },
        }
        for index in range(35)
    ]
    _write_jsonl(session, records)
    with session.open("a", encoding="utf-8") as stream:
        stream.write('{"type":"message"')

    result = web_api.worker_session("worker-c", limit=30)

    assert result["total_events"] == 35
    assert len(result["events"]) == 30
    assert result["events"][0]["text"] == "event-5"
    assert result["events"][-1]["text"] == "event-34"
    assert result["warning"] == "latest record is incomplete"


def test_worker_session_reports_missing_sessions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)

    assert web_api.worker_session("missing") == {"events": [], "error": "no session directory"}
    assert web_api.worker_session("..") == {"events": [], "error": "no session directory"}

    first = _install_fixture(tmp_path, "latest")
    older = first.with_name("older.jsonl")
    older.write_text('{"type":"session","cwd":"/old"}\n', encoding="utf-8")
    os.utime(older, (1, 1))
    assert web_api.worker_session("latest")["session_file"] == "fixture.jsonl"
