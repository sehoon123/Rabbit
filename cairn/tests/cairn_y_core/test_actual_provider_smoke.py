from __future__ import annotations

from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import stat
import sys
import time

import pytest

import cairn.actual_provider_smoke as smoke
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.sessions.pi_sdk import PiSdkRunResult
from cairn.dispatcher.tools import (
    ArtifactDraft,
    FactRef,
    FinishStepDraft,
    ObservationDraft,
    ReadArtifactDraft,
    ToolCall,
    ToolExecutionAudit,
    ToolResult,
)
from cairn.objective_evaluator import RunBudgets
from cairn.server import db


SOURCE_ROOT = Path(__file__).resolve().parents[3]


def _private(path: Path) -> Path:
    path.mkdir(mode=0o700)
    path.chmod(0o700)
    return path.resolve()


def _options(
    tmp_path: Path,
    *,
    provider: str = "openai",
    model: str = "gpt-daybreak-blue-latest",
    **budget_changes,
) -> smoke.ActualProviderSmokeOptions:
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
        provider=provider,
        model=model,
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
        f"sys.stdout.write({(token + chr(10))!r})\n",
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
assert start["provider"] == "openai" and start["model"] == "gpt-daybreak-blue-latest"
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


@pytest.mark.parametrize(
    ("provider", "model"),
    [
        ("openai-codex", "gpt-daybreak-blue-latest"),
        ("anthropic", "gpt-daybreak-blue-latest"),
        ("openai", "other-model"),
    ],
)
def test_preflight_rejects_unreviewed_provider_model_before_credential(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, provider: str, model: str,
) -> None:
    options = _options(tmp_path, provider=provider, model=model)
    monkeypatch.setattr(smoke, "_resolve_executable", lambda *_a: pytest.fail("credential"))
    outcome = smoke.run_actual_provider_smoke(options)
    assert (outcome.status, outcome.exit_code) == ("preflight_refused", 64)
    assert all(not any(root.iterdir()) for root in (
        options.scratch_root, options.run_root, options.result_root,
    ))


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


def test_bearer_command_exact_argv_and_rejects_leaky_output(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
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
    assert capsys.readouterr().out == ""

    for index, invalid in enumerate((
        "", "two\nlines", "has space", " leading", "trailing ", "has\ttab",
        "has\rcarriage", "nul\x00byte",
    )):
        bad = _credential(tmp_path / f"pi-{index}", tmp_path / f"argv-{index}", invalid)
        with pytest.raises(smoke.SmokeCredentialError):
            smoke.acquire_oauth_bearer(
                executable=str(bad), provider="provider", model="model",
                wall_ms=1000, deadline_monotonic=time.monotonic() + 5,
            )

    no_lf = tmp_path / "pi-no-lf"
    no_lf.write_text("#!/bin/sh\nprintf token", encoding="utf-8")
    no_lf.chmod(0o700)
    with pytest.raises(smoke.SmokeCredentialError, match="credential_invalid"):
        smoke.acquire_oauth_bearer(
            executable=str(no_lf), provider="provider", model="model",
            wall_ms=1000, deadline_monotonic=time.monotonic() + 5,
        )


def test_late_credential_eof_and_exit_do_not_create_capsule(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    credential = _credential(
        tmp_path / "pi", tmp_path / "unused-credential.json", "late-token",
    )
    reads = iter((b"late-token\n", b""))
    observations = {"eof": False, "polls": 0, "waited": False}

    class Stdout:
        def fileno(self) -> int:
            return 123

        def close(self) -> None:
            pass

    class Process:
        stdout = Stdout()

        def poll(self) -> int:
            observations["polls"] += 1
            return 0

        def wait(self, timeout: float) -> int:
            assert timeout == 0.5
            observations["waited"] = True
            return 0

    class Selector:
        def register(self, fileobj, events) -> None:
            assert fileobj is Process.stdout and events == smoke.selectors.EVENT_READ

        def select(self, timeout: float):
            assert timeout == 0.1
            return ((type("Key", (), {"fd": 123})(), smoke.selectors.EVENT_READ),)

        def unregister(self, fileobj) -> None:
            assert fileobj is Process.stdout
            observations["eof"] = True

        def close(self) -> None:
            pass

    clock = iter((0.0, 0.0, 20.0))
    monkeypatch.setattr(smoke.time, "monotonic", lambda: next(clock))
    monkeypatch.setattr(smoke.subprocess, "Popen", lambda *_a, **_k: Process())
    monkeypatch.setattr(smoke.selectors, "DefaultSelector", Selector)
    monkeypatch.setattr(smoke.os, "set_blocking", lambda *_a: None)
    monkeypatch.setattr(smoke.os, "read", lambda *_a: next(reads))

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=(sys.executable, __file__),
    )

    assert (outcome.status, outcome.exit_code) == ("credential_failed", 65)
    assert outcome.run_id is not None
    assert observations == {"eof": True, "polls": 2, "waited": True}
    assert set(path.name for path in (options.run_root / outcome.run_id).iterdir()) == {
        "manifest.json",
    }
    assert not (options.scratch_root / outcome.run_id).exists()
    assert not (options.result_root / outcome.run_id).exists()


def test_bearer_nonzero_oversize_timeout_and_retained_writer_are_bounded(
    tmp_path: Path,
) -> None:
    def script(name: str, body: str) -> Path:
        path = tmp_path / name
        path.write_text("#!/usr/bin/env python3\n" + body, encoding="utf-8")
        path.chmod(0o700)
        return path

    cases = (
        (script("nonzero", "import sys\nsys.stdout.write('token\\n')\nsys.exit(7)\n"), 4096),
        (script("oversize", "import sys\nsys.stdout.write('x' * 65 + '\\n')\n"), 64),
    )
    for executable, maximum in cases:
        with pytest.raises(smoke.SmokeCredentialError):
            smoke.acquire_oauth_bearer(
                executable=str(executable), provider="provider", model="model",
                wall_ms=1000, deadline_monotonic=time.monotonic() + 2,
                max_stdout_bytes=maximum,
            )

    timeout = script("timeout", "import time\ntime.sleep(30)\n")
    started = time.monotonic()
    with pytest.raises(smoke.SmokeCredentialError, match="credential_timeout"):
        smoke.acquire_oauth_bearer(
            executable=str(timeout), provider="provider", model="model", wall_ms=1000,
            deadline_monotonic=time.monotonic() + 0.1,
        )
    assert time.monotonic() - started < 1

    descendant_pid = tmp_path / "descendant.pid"
    retained = script(
        "retained-writer",
        "import pathlib, subprocess, sys\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'], "
        "stdout=sys.stdout, stderr=subprocess.DEVNULL, start_new_session=True)\n"
        f"pathlib.Path({str(descendant_pid)!r}).write_text(str(child.pid))\n"
        "sys.stdout.write('token\\n'); sys.stdout.flush()\n",
    )
    started = time.monotonic()
    try:
        with pytest.raises(smoke.SmokeCredentialError, match="credential_timeout"):
            smoke.acquire_oauth_bearer(
                executable=str(retained), provider="provider", model="model", wall_ms=1000,
                deadline_monotonic=time.monotonic() + 0.2,
            )
        assert time.monotonic() - started < 1
    finally:
        if descendant_pid.exists():
            try:
                os.kill(int(descendant_pid.read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass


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
        usage_integral_fields=("cacheRead", "cacheWrite", "input", "output"),
        cost_microusd_lower_bound=5,
    )
    audit = ToolExecutionAudit(2, 1, 0, 2, 1, 0, ())
    usage = smoke._usage_record(bridge, audit)
    assert usage.provider_input_tokens == 16
    assert usage.provider_cache_input_tokens == 60
    assert usage.provider_output_tokens == 22
    assert usage.provider_cost_microusd == 5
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


def test_smoke_recorder_refuses_off_objective_calls_before_effect_and_closes() -> None:
    class Inner:
        context = object()

        def __init__(self) -> None:
            self.calls: list[ToolCall] = []

        def invoke(self, call: ToolCall) -> ToolResult:
            self.calls.append(call)
            return ToolResult(
                call.call_id, call.name, "success", "ok", fact=FactRef("f001", "fact-key"),
            )

    exact = ObservationDraft(
        description=smoke._DESCRIPTION,
        artifact=ArtifactDraft(
            content=smoke._EXPECTED, kind="tool_output",
            media_type="application/octet-stream", redaction="none",
        ),
    )
    for bad in (
        ToolCall("bad-publish", "publish_observation", ObservationDraft(
            description="wrong", artifact=exact.artifact,
        )),
        ToolCall("bad-read", "read_artifact", ReadArtifactDraft("a001")),
        ToolCall("bad-finish", "finish_step", FinishStepDraft("f001")),
    ):
        inner = Inner()
        recorder = smoke.RecordingToolDispatcher(inner)  # type: ignore[arg-type]
        assert recorder.invoke(bad).status == "refusal"
        assert recorder.invoke(ToolCall("later", "publish_observation", exact)).status == "refusal"
        assert inner.calls == []

    inner = Inner()
    recorder = smoke.RecordingToolDispatcher(inner)  # type: ignore[arg-type]
    assert recorder.invoke(ToolCall("publish", "publish_observation", exact)).status == "success"
    assert recorder.invoke(
        ToolCall("wrong-finish", "finish_step", FinishStepDraft("f999"))
    ).status == "refusal"
    assert recorder.invoke(
        ToolCall("later-finish", "finish_step", FinishStepDraft("f001"))
    ).status == "refusal"
    assert [call.call_id for call in inner.calls] == ["publish"]


def test_known_usage_lower_bounds_fail_caps_without_zero_fill() -> None:
    budgets = RunBudgets(
        wall_ms=1000, max_input_tokens=100, max_output_tokens=100,
        max_tool_calls=2, max_tool_bytes=1, max_cost_microusd=100,
        max_concurrency=1,
    )
    base = dict(
        agent_settled=True, aborted=False, domain_finished=True, outcome_fact_id="f001",
        usage_unavailable_reason=None, process=ProcessResult(0, "", ""),
        terminal_outcome="domain_finished", provider_turn_count=2,
        usage_bearing_turn_count=1,
    )
    overage = PiSdkRunResult(
        **base, usage={"output": 101}, usage_field_counts=(("output", 1),),
        usage_integral_fields=("output",),
    )
    with pytest.raises(smoke.SmokeRunError, match="budget_exceeded"):
        smoke._require_known_usage_within_caps(overage, budgets)

    fractional = PiSdkRunResult(
        **base, usage={"input": 1.5}, usage_field_counts=(("input", 1),),
    )
    with pytest.raises(smoke.SmokeRunError, match="provider_usage_invalid"):
        smoke._require_known_usage_within_caps(fractional, budgets)

    overflow = PiSdkRunResult(
        **base,
        usage={"input": 2**53 - 1, "cacheRead": 1},
        usage_field_counts=(("cacheRead", 1), ("input", 1)),
        usage_integral_fields=("cacheRead", "input"),
    )
    with pytest.raises(smoke.SmokeRunError, match="provider_usage_overflow"):
        smoke._require_known_usage_within_caps(overflow, budgets)


def test_protocol_faithful_offline_runner_is_evaluator_accepted_and_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    import importlib
    app_module = importlib.import_module("cairn.server.app")
    composer = importlib.import_module("cairn.server.report_composer_service")
    monkeypatch.setattr(
        app_module, "start_report_agent", lambda: pytest.fail("report agent started"),
    )
    monkeypatch.setattr(
        composer, "_candidate_config_paths", lambda: pytest.fail("report config read"),
    )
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
        "provider_cost_microusd": 5,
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


def test_smoke_recovers_one_lost_publish_and_finish_response_without_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = "response-loss-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    launch_log = tmp_path / "launches"
    sidecar = Path(adapter[1])
    sidecar.write_text(
        f"open({str(launch_log)!r}, 'a').write('1')\n" + sidecar.read_text(),
        encoding="utf-8",
    )
    real_protocol = smoke._protocol
    sends = {"facts": 0, "finish": 0}
    keys: dict[str, list[str]] = {"facts": [], "finish": []}
    replay_markers: dict[str, list[str]] = {"facts": [], "finish": []}
    captured_finish_headers: list[dict[str, str]] = []
    finish_capture_before_replay: list[dict[str, str]] = []

    def response_loss_protocol(server, finish_headers):
        captured_finish_headers.append(finish_headers)
        request = server.request

        def commit_then_drop(method, path, **kwargs):
            target = "finish" if path.endswith("/finish") else "facts" if path.endswith("/facts") else None
            if target == "finish" and sends[target] == 1:
                finish_capture_before_replay.append(dict(finish_headers))
            response = request(method, path, **kwargs)
            if target is not None:
                sends[target] += 1
                keys[target].append(kwargs["headers"]["Idempotency-Key"])
                replay_markers[target].append(
                    response.headers["X-Rabbit-Receipt-Replayed"]
                )
                if sends[target] == 1:
                    response.status_code = 599
            return response

        server.request = commit_then_drop
        return real_protocol(server, finish_headers)

    monkeypatch.setattr(smoke, "_protocol", response_loss_protocol)
    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code, outcome.verdict) == ("accepted", 0, "accepted")
    assert launch_log.read_text() == "1" and sends == {"facts": 2, "finish": 2}
    assert keys["facts"][0] == keys["facts"][1]
    assert keys["finish"][0] == keys["finish"][1]
    assert replay_markers == {"facts": ["false", "true"], "finish": ["false", "true"]}
    assert finish_capture_before_replay == [{}]
    assert len(captured_finish_headers) == 1
    assert captured_finish_headers[0]["x-rabbit-receipt-replayed"] == "true"
    recovery = options.scratch_root / outcome.run_id / "db" / "tool-recovery.sqlite"
    database = options.scratch_root / outcome.run_id / "db" / "rabbit.sqlite"
    import sqlite3
    with sqlite3.connect(recovery) as connection:
        counters = connection.execute(
            "SELECT charged_calls, charged_artifact_bytes, charged_result_bytes "
            "FROM tool_executions"
        ).fetchone()
        logical_calls = connection.execute("SELECT COUNT(*) FROM tool_calls").fetchone()[0]
        stages = connection.execute(
            "SELECT stage, state FROM tool_stages ORDER BY stage"
        ).fetchall()
    with sqlite3.connect(database) as connection:
        effects = connection.execute(
            "SELECT (SELECT COUNT(*) FROM artifacts), "
            "(SELECT COUNT(*) FROM facts WHERE producer_execution_id IS NOT NULL), "
            "(SELECT COUNT(*) FROM steps WHERE to_fact_id IS NOT NULL)"
        ).fetchone()
    assert logical_calls == 2 and tuple(counters) == (2, 1, 0)
    assert tuple(effects) == (1, 1, 1)
    assert stages == [("artifact", "confirmed"), ("fact", "confirmed"), ("finish", "confirmed")]


@pytest.mark.parametrize("bad_call", ["publish", "read", "finish"])
def test_off_objective_smoke_has_no_new_effect_or_evaluator_acceptance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_call: str,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = f"off-objective-{bad_call}-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    sidecar = Path(adapter[1])
    launch_log = tmp_path / "launches"
    program = f"open({str(launch_log)!r}, 'a').write('1')\n" + sidecar.read_text()
    if bad_call == "publish":
        program = program.replace(
            '"description":"one-byte structural evidence"', '"description":"wrong"', 1,
        )
    elif bad_call == "read":
        prefix = program.split('publish = "pi_"', 1)[0]
        program = prefix + '''publish = "pi_" + "1" * 64
send({"v":1,"type":"event","event":"tool_execution_start","pi_tool_call_id":publish,"name":"read_artifact"})
send({"v":1,"type":"tool_call","request_id":1,"pi_tool_call_id":publish,"name":"read_artifact","arguments":{"artifact_id":"a001"}})
assert json.loads(sys.stdin.readline())["status"] == "refusal"
send({"v":1,"type":"event","event":"tool_execution_end","pi_tool_call_id":publish,"name":"read_artifact","is_error":True})
send({"v":1,"type":"event","event":"agent_settled","aborted":False})
send({"v":1,"type":"terminal","outcome":"session_ended","exit_code":0})
'''
    else:
        program = program.replace(
            '"outcome_fact_id":published["fact"]["fact_id"]',
            '"outcome_fact_id":"f999"',
        )
    sidecar.write_text(program, encoding="utf-8")

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert launch_log.read_text() == "1" and outcome.run_id is not None
    assert not (options.result_root / outcome.run_id / "result.json").exists()
    database = options.scratch_root / outcome.run_id / "db" / "rabbit.sqlite"
    import sqlite3
    with sqlite3.connect(database) as connection:
        artifacts = connection.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]
        facts = connection.execute(
            "SELECT COUNT(*) FROM facts WHERE producer_execution_id IS NOT NULL"
        ).fetchone()[0]
        finished = connection.execute(
            "SELECT COUNT(*) FROM steps WHERE to_fact_id IS NOT NULL"
        ).fetchone()[0]
    assert (artifacts, facts, finished) == ((1, 1, 0) if bad_call == "finish" else (0, 0, 0))


@pytest.mark.parametrize(
    "usage_case", ["missing_overage", "fractional", "cache_overflow", "cost_overflow"],
)
def test_smoke_rejects_known_usage_overage_invalidity_and_overflow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, usage_case: str,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = f"usage-{usage_case}-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    sidecar = Path(adapter[1])
    launch_log = tmp_path / "launches"
    program = f"open({str(launch_log)!r}, 'a').write('1')\n" + sidecar.read_text()
    if usage_case == "missing_overage":
        program = program.replace('"output":5', '"output":1001', 1)
        program = program.replace('"output":17,', '', 1)
    elif usage_case == "fractional":
        program = program.replace('"input":3', '"input":3.5', 1)
    elif usage_case == "cache_overflow":
        program = program.replace('"cacheRead":7', f'"cacheRead":{2**53 - 1}', 1)
        program = program.replace('"cacheRead":19', '"cacheRead":1', 1)
    else:
        program = program.replace('"total":0.0000011', '"total":9007199254.740992', 1)
    sidecar.write_text(program, encoding="utf-8")

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert launch_log.read_text() == "1" and outcome.run_id is not None
    assert not (options.run_root / outcome.run_id / "trace.json").exists()
    assert not (options.result_root / outcome.run_id / "result.json").exists()


@pytest.mark.parametrize("token", ["openai", "evidence_match"])
def test_secret_collision_is_rejected_before_public_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, token: str,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert outcome.run_id is not None
    assert not (options.result_root / outcome.run_id / "result.json").exists()
    if token == "openai":
        assert not (options.scratch_root / outcome.run_id).exists()


def test_root_literal_scan_and_summary_failure_precede_result_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(smoke.SmokeRunError, match="public_leakage"):
        smoke._scan_public_bytes(b'{"path":"/private/root"}', (b"/private/root",))

    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = "summary-failure-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    create = smoke.atomic_create_new

    def fail_summary(path, raw, **kwargs):
        if Path(path).name == "summary.json":
            raise OSError("injected summary failure")
        return create(path, raw, **kwargs)

    monkeypatch.setattr(smoke, "atomic_create_new", fail_summary)
    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    result_dir = options.result_root / outcome.run_id
    assert (result_dir / "pins.json").exists()
    assert not (result_dir / "summary.json").exists()
    assert not (result_dir / "result.json").exists()


@pytest.mark.parametrize("mismatch", ["key", "step_ref", "stage"])
def test_post_run_key_ref_and_stage_mismatch_never_reaches_evaluator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mismatch: str,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = f"mismatch-{mismatch}-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    launch_log = tmp_path / "launches"
    sidecar = Path(adapter[1])
    sidecar.write_text(
        f"open({str(launch_log)!r}, 'a').write('1')\n" + sidecar.read_text(),
        encoding="utf-8",
    )
    if mismatch in {"key", "step_ref"}:
        invoke = smoke.ToolDispatcher.invoke

        def mismatched_invoke(self, call):
            result = invoke(self, call)
            if mismatch == "key" and result.artifact is not None:
                return replace(result, artifact=replace(result.artifact, key=""))
            if mismatch == "step_ref" and result.step is not None:
                return replace(result, step=replace(result.step, step_id="s999"))
            return result

        monkeypatch.setattr(smoke.ToolDispatcher, "invoke", mismatched_invoke)
    else:
        audit_execution = smoke.ToolRecoveryStore.audit_execution

        def mismatched_audit(self, context):
            audit = audit_execution(self, context)
            calls = tuple(
                replace(call, stages=(("artifact", "possibly_sent"),))
                if call.tool_name == "publish_observation" else call
                for call in audit.calls
            )
            return replace(audit, calls=calls)

        monkeypatch.setattr(smoke.ToolRecoveryStore, "audit_execution", mismatched_audit)

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert launch_log.read_text() == "1" and outcome.run_id is not None
    assert not (options.result_root / outcome.run_id / "result.json").exists()


def test_finish_callback_failure_has_no_provider_rerun_or_evaluator_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(db, "_db_path", None)
    _clean_source(monkeypatch)
    options = _options(tmp_path)
    token = "callback-failure-token"
    credential = _credential(tmp_path / "pi", tmp_path / "credential.json", token)
    adapter = _sidecar(tmp_path / "sidecar.py", token)
    launch_log = tmp_path / "launches"
    sidecar = Path(adapter[1])
    sidecar.write_text(
        f"open({str(launch_log)!r}, 'a').write('1')\n" + sidecar.read_text(),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        smoke.CairnClient, "claim_decision",
        lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("injected callback failure")),
    )

    outcome = smoke.run_actual_provider_smoke(
        options, credential_executable=str(credential), adapter_argv=adapter,
    )

    assert (outcome.status, outcome.exit_code) == ("run_incomplete", 70)
    assert launch_log.read_text() == "1" and outcome.run_id is not None
    assert not (options.result_root / outcome.run_id / "result.json").exists()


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
