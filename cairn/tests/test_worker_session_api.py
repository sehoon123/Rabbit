import json
import os
from pathlib import Path

from cairn.server.routers import web_api


def _write_session(path: Path, records: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{json.dumps(record)}\n" for record in records), encoding="utf-8")


def test_worker_session_returns_latest_structured_events(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    session_dir = tmp_path / "worker-a" / "sessions"
    old_session = session_dir / "old.jsonl"
    latest_session = session_dir / "latest.jsonl"
    _write_session(old_session, [{"type": "session", "cwd": "/old"}])
    _write_session(
        latest_session,
        [
            {"type": "session", "cwd": "/workspace"},
            {
                "type": "message",
                "message": {"role": "user", "content": [{"type": "text", "text": "u" * 600}]},
            },
            {
                "type": "message",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "text", "text": "working"},
                        {"type": "toolUse", "name": "bash", "input": {"command": "echo " + "x" * 250}},
                    ],
                },
            },
            {
                "type": "message",
                "message": {"role": "toolResult", "content": [{"type": "text", "text": "r" * 600}]},
            },
            {
                "type": "message",
                "message": {
                    "role": "assistant",
                    "content": [
                        {"type": "toolResult", "content": [{"type": "text", "text": "nested result"}]}
                    ],
                },
            },
        ],
    )
    os.utime(old_session, (1, 1))
    os.utime(latest_session, (2, 2))

    result = web_api.worker_session("worker-a")

    assert result["session_file"] == "latest.jsonl"
    assert result["total_events"] == 6
    assert result["events"][0] == {"type": "session", "cwd": "/workspace"}
    assert result["events"][1] == {"type": "text", "role": "user", "text": "u" * 500}
    assert result["events"][2] == {"type": "text", "role": "assistant", "text": "working"}
    assert result["events"][3]["type"] == "toolUse"
    assert result["events"][3]["name"] == "bash"
    assert len(result["events"][3]["input"]) == 200
    assert result["events"][4] == {"type": "toolResult", "role": "toolResult", "text": "r" * 500}
    assert result["events"][5] == {"type": "toolResult", "role": "assistant", "text": "nested result"}


def test_worker_session_returns_only_last_30_events(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)
    records = [
        {
            "type": "message",
            "message": {"role": "assistant", "content": [{"type": "text", "text": f"event-{index}"}]},
        }
        for index in range(35)
    ]
    _write_session(tmp_path / "worker-b" / "sessions" / "session.jsonl", records)

    result = web_api.worker_session("worker-b")

    assert result["total_events"] == 35
    assert len(result["events"]) == 30
    assert result["events"][0]["text"] == "event-5"
    assert result["events"][-1]["text"] == "event-34"


def test_worker_session_reports_missing_or_invalid_sessions(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(web_api, "PI_SESSION_ROOT", tmp_path)

    assert web_api.worker_session("missing") == {"events": [], "error": "no session directory"}
    assert web_api.worker_session("..") == {"events": [], "error": "no session directory"}

    invalid = tmp_path / "invalid" / "sessions" / "bad.jsonl"
    invalid.parent.mkdir(parents=True)
    invalid.write_text("not-json\n", encoding="utf-8")
    result = web_api.worker_session("invalid")
    assert result["events"] == []
    assert "Expecting value" in result["error"]
