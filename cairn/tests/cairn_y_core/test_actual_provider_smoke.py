from __future__ import annotations

import json
import os
from pathlib import Path
import stat
import sys
import time

import pytest

import cairn.actual_provider_smoke as smoke
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.sessions.pi_sdk import PiSdkRunResult
from cairn.dispatcher.tools import ToolExecutionAudit
from cairn.objective_evaluator import RunBudgets
from cairn.server import db


SOURCE_ROOT = Path(__file__).resolve().parents[3]


def _private(path: Path) -> Path:
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    return path.resolve()


def _options(tmp_path: Path, **budget_changes) -> smoke.ActualProviderSmokeOptions:
    budget = {
        "wall_ms": 20_000,
        "max_input_tokens": 1000,
        "max_output_tokens": 1000,
        "max_tool_calls": 2,
        "max_tool_bytes": 1,
        "max_cost_microusd": 1000,
        "max_concurrency": 1,
    }
    budget.update(budget_changes)
    return smoke.ActualProviderSmokeOptions(
        provider="test-provider",
        model="test/model",
        budgets=RunBudgets(**budget),
        source_root=SOURCE_ROOT,
        scratch_root=_private(tmp_path / "scratch"),
        run_root=_private(tmp_path / "runs"),
        result_root=_private(tmp_path / "results"),
    )


def _clean_source(monkeypatch: pytest.MonkeyPatch) -> None:
    revision = os.popen(f"git -C {SOURCE_ROOT} rev-parse HEAD").read().strip()
    monkeypatch.setattr(smoke, "derive_source_state", lambda _root: (revision, True))
    import cairn.objective_evaluator as evaluator
    monkeypatch.setattr(evaluator, "derive_source_state", lambda _root: (revision, True))


def _credential(path: Path, argv_log: Path, token: str) -> Path:
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import json, pathlib, sys\n"
        f"pathlib.Path({str(argv_log)!r}).write_text(json.dumps(sys.argv[1:]))\n"
        f"sys.stdout.write({token!r})\n",
        encoding="utf-8",
    )
    path.chmod(0o700)
    return path


def _sidecar(path: Path, expected_token: str) -> tuple[str, ...]:
    path.write_text(
        '''import json, os, sys

def send(value):
    sys.stdout.write(json.dumps(value, separators=(",", ":")) + "\\n")
    sys.stdout.flush()

assert os.environ["PI_API_KEY"] == TOKEN
send({"v":1,"type":"hello","pi_package":"@earendil-works/pi-coding-agent","pi_version":"1.6.0","registry_sha256":REGISTRY})
start = json.loads(sys.stdin.readline())
assert start["provider"] == "test-provider" and start["model"] == "test/model"
send({"v":1,"type":"event","event":"session_started"})
publish = "pi_" + "1" * 64
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":publish,"name":"publish_observation"})
send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":publish,"name":"publish_observation","arguments":{"description":"one-byte structural evidence","kind":"observation","source_fact_ids":[],"artifact":{"content":"Ug==","kind":"tool_output","media_type":"application/octet-stream","redaction":"none"}}})
published = json.loads(sys.stdin.readline())
assert published["status"] == "success" and published["terminate"] is False
send({"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":publish,"name":"publish_observation","is_error":False})
send({"v":1,"type":"event","event":"provider_turn","stop_category":"tool_use","usage":{"input":3,"output":5,"cacheRead":7,"cacheWrite":11,"cost":{"total":0.0000011}}})
finish = "pi_" + "2" * 64
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":finish,"name":"finish_step"})
send({"v":1,"type":"tool_call","request_id":2,"pi_tool_call_id":finish,"name":"finish_step","arguments":{"outcome_fact_id":published["fact"]["fact_id"]}})
finished = json.loads(sys.stdin.readline())
assert finished["status"] == "success" and finished["terminate"] is True
send({"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":finish,"name":"finish_step","is_error":False})
send({"v":1,"type":"event","event":"provider_turn","stop_category":"stop","usage":{"input":13,"output":17,"cacheRead":19,"cacheWrite":23,"cost":{"total":0.0000022}}})
send({"v":1,"type":"event","event":"agent_end","will_retry":False})
send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"domain_finished","exit_code":0})
'''.replace("TOKEN", repr(expected_token)).replace("REGISTRY", repr(smoke.DEFAULT_TOOL_REGISTRY.sha256)),
        encoding="utf-8",
    )
    return (sys.executable, str(path))


def test_cli_argument_refusal_is_status_only_and_has_no_effects(capsys) -> None:
    assert smoke.main([]) == 64
    captured = capsys.readouterr()
    assert captured.out == "preflight_refused\n" and captured.err == ""


def test_preflight_rejects_wrong_exact_caps_before_subprocess_or_creation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    options = _options(tmp_path, max_tool_calls=3)
    monkeypatch.setattr(smoke.subprocess, "Popen", lambda *_a, **_k: pytest.fail("subprocess"))
    outcome = smoke.run_actual_provider_smoke(options)
    assert (outcome.status, outcome.exit_code) == ("preflight_refused", 64)
    assert list(options.scratch_root.iterdir()) == []
    assert list(options.run_root.iterdir()) == []
    assert list(options.result_root.iterdir()) == []


def test_bearer_command_exact_argv_and_rejects_leaky_output(tmp_path: Path) -> None:
    log = tmp_path / "argv.json"
    executable = _credential(tmp_path / "pi", log, "unique-bearer-canary")
    token = smoke.acquire_oauth_bearer(
        executable=str(executable), provider="provider", model="model/x",
        wall_ms=60_001, deadline_monotonic=time.monotonic() + 5,
    )
    assert token == "unique-bearer-canary"
    assert json.loads(log.read_text()) == [
        "auth", "print-bearer-token", "--provider", "provider", "--model", "model/x",
        "--min-expiry", "7m",
    ]
    assert "PI_API_KEY" not in os.environ

    for index, invalid in enumerate(("", "two\nlines", "has space", "nul\x00byte")):
        bad = _credential(tmp_path / f"pi-{index}", tmp_path / f"argv-{index}", invalid)
        with pytest.raises(smoke.SmokeCredentialError):
            smoke.acquire_oauth_bearer(
                executable=str(bad), provider="provider", model="model",
                wall_ms=1000, deadline_monotonic=time.monotonic() + 5,
            )


def test_usage_conversion_is_conservative_and_ceil_microusd() -> None:
    bridge = PiSdkRunResult(
        agent_settled=True,
        aborted=False,
        domain_finished=True,
        outcome_fact_id="f001",
        usage={
            "input": 16, "output": 22, "cacheRead": 26, "cacheWrite": 34,
            "cost": {"total": 0.0000033},
        },
        usage_unavailable_reason=None,
        process=ProcessResult(0, "", ""),
        terminal_outcome="domain_finished",
        provider_turn_count=2,
        usage_bearing_turn_count=2,
        usage_field_counts=(("cacheRead", 2), ("cacheWrite", 2), ("cost.total", 2), ("input", 2), ("output", 2)),
    )
    audit = ToolExecutionAudit(2, 1, 1, 2, 1, 0, ())
    usage = smoke._usage_record(bridge, audit)
    assert usage.provider_input_tokens == 16
    assert usage.provider_cache_input_tokens == 60
    assert usage.provider_output_tokens == 22
    assert usage.provider_cost_microusd == 4
    assert usage.tool_call_count == 2 and usage.tool_bytes == 1
    assert usage.observed_max_concurrency is None

    incomplete = PiSdkRunResult(
        agent_settled=True, aborted=False, domain_finished=False, outcome_fact_id=None,
        usage={"input": 1}, usage_unavailable_reason=None,
        process=ProcessResult(0, "", ""), terminal_outcome="session_ended",
        provider_turn_count=2, usage_bearing_turn_count=1,
        usage_field_counts=(("input", 1),), retry_count=1,
    )
    converted = smoke._usage_record(incomplete, audit)
    assert converted.provider_input_tokens is None
    assert converted.provider_cache_input_tokens is None
    assert converted.provider_cost_microusd is None


def test_protocol_faithful_offline_runner_is_evaluator_accepted_and_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = "offline-bearer-secret-canary"
    credential_log = tmp_path / "credential-argv.json"
    credential = _credential(tmp_path / "pi", credential_log, token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code, outcome.verdict) == ("accepted", 0, "accepted")
    assert outcome.run_id is not None
    run_dir = options.run_root / outcome.run_id
    result_dir = options.result_root / outcome.run_id
    assert set(path.name for path in run_dir.iterdir()) == {"manifest.json", "trace.json", "evidence"}
    assert set(path.name for path in result_dir.iterdir()) == {
        "pins.json", "result.json", "summary.json",
    }
    summary = json.loads((result_dir / "summary.json").read_bytes())
    assert summary["configured_concurrency"] == 1
    assert summary["provider_usage_complete_for_emitted_turns"] is True
    assert summary["provider_usage_all_attempts"] is False
    assert summary["cleanup_confirmed"] is None
    assert summary["tool_call_count"] == summary["tool_start_count"] == summary["tool_end_count"] == 2
    trace = json.loads((run_dir / "trace.json").read_bytes())
    assert trace["usage"] == {
        "observed_max_concurrency": None,
        "provider_cache_input_tokens": 60,
        "provider_cost_microusd": 4,
        "provider_input_tokens": 16,
        "provider_output_tokens": 22,
        "tool_bytes": 1,
        "tool_call_count": 2,
        "tool_failure_count": 0,
        "tool_timeout_count": 0,
    }
    public = b"".join(
        path.read_bytes()
        for path in (
            run_dir / "manifest.json", run_dir / "trace.json", result_dir / "pins.json",
            result_dir / "result.json", result_dir / "summary.json",
        )
    )
    assert token.encode() not in public
    assert str(options.scratch_root).encode() not in public
    assert smoke._PROMPT.encode() not in public and b"Ug==" not in public
    assert "PI_API_KEY" not in os.environ
    assert stat.S_IMODE((options.scratch_root / outcome.run_id).stat().st_mode) == 0o700
    assert json.loads(credential_log.read_text())[0:2] == ["auth", "print-bearer-token"]
    with pytest.raises(FileExistsError):
        smoke.atomic_create_new(result_dir / "pins.json", b"replacement")


def test_finish_then_terminal_loss_is_incomplete_without_provider_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = "terminal-loss-bearer-canary"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "terminal-loss.py", token)
    sidecar = Path(adapter[1])
    launch_log = tmp_path / "launches"
    program = sidecar.read_text(encoding="utf-8")
    program = (
        f"open({str(launch_log)!r}, 'a').write('1')\n" + program.replace(
            'send({"v":1,"type":"terminal","outcome":"domain_finished","exit_code":0})\n',
            "",
        )
    )
    sidecar.write_text(program, encoding="utf-8")

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert outcome.run_id is not None and launch_log.read_text() == "1"
    assert (options.run_root / outcome.run_id / "manifest.json").is_file()
    assert not (options.run_root / outcome.run_id / "trace.json").exists()
    assert not (options.result_root / outcome.run_id).exists()
    database = options.scratch_root / outcome.run_id / "db" / "rabbit.sqlite"
    import sqlite3
    with sqlite3.connect(database) as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM steps WHERE to_fact_id IS NOT NULL"
        ).fetchone()[0] == 1
