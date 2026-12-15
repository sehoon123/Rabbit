from __future__ import annotations

import os
import sys
import time
from types import SimpleNamespace

from cairn.dispatcher.runtime import local_process as local_process_module
from cairn.dispatcher.runtime import process as process_module
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.process import ManagedProcess


def test_local_process_heartbeats_during_silent_output_and_stops_after_communicate(
    monkeypatch, tmp_path,
) -> None:
    monkeypatch.setattr(local_process_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    heartbeats: list[float] = []
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(0.08)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        heartbeat_callback=lambda: heartbeats.append(time.monotonic()),
    )

    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert len(heartbeats) >= 2
    heartbeat_count = len(heartbeats)
    time.sleep(0.03)
    assert len(heartbeats) == heartbeat_count


class _SilentExecApi:
    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-1"}

    def exec_start(self, *args, **kwargs):
        time.sleep(0.08)
        if False:
            yield None

    def exec_inspect(self, exec_id):
        return {"Running": False, "ExitCode": 0}


def test_local_process_watchdog_allows_jsonl_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    watch_dir = tmp_path / "sessions"
    watch_dir.mkdir()
    script = (
        "import pathlib,time\n"
        f"p=pathlib.Path({str(watch_dir / 'session.jsonl')!r})\n"
        "for _ in range(6):\n"
        "    with p.open('a') as stream:\n"
        "        stream.write('event\\n')\n"
        "    time.sleep(0.03)\n"
    )
    process = LocalProcess(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.1,
        watch_dir=str(watch_dir),
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.returncode == 0
    assert not result.timed_out


def test_local_process_watchdog_allows_stream_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    script = (
        "import time\n"
        "for _ in range(6):\n"
        "    print('event', flush=True)\n"
        "    time.sleep(0.03)\n"
    )
    process = LocalProcess(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.1,
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.returncode == 0
    assert not result.timed_out
    assert result.stdout.count("event") == 6


def test_local_process_watchdog_terminates_after_no_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    watch_dir = tmp_path / "sessions"
    watch_dir.mkdir()
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.03,
        watch_dir=str(watch_dir),
    )

    process.start()
    result = process.communicate(timeout=None)

    assert result.timed_out
    assert result.returncode != 0


def test_managed_process_heartbeats_during_silent_output_and_stops_after_communicate(
    monkeypatch,
) -> None:
    monkeypatch.setattr(process_module, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
    api = _SilentExecApi()
    container = SimpleNamespace(id="container-1", client=SimpleNamespace(api=api))
    heartbeats: list[float] = []
    process = ManagedProcess(
        container,
        ["silent-worker"],
        {},
        heartbeat_callback=lambda: heartbeats.append(time.monotonic()),
    )

    process.start()
    result = process.communicate(timeout=1)

    assert result.returncode == 0
    assert len(heartbeats) >= 2
    heartbeat_count = len(heartbeats)
    time.sleep(0.03)
    assert len(heartbeats) == heartbeat_count


class _StreamingExecApi:
    def __init__(self, *, chunks: int, delay: float) -> None:
        self.chunks = chunks
        self.delay = delay
        self.killed = False

    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-stream"}

    def exec_start(self, *args, **kwargs):
        for idx in range(self.chunks):
            if self.killed:
                return
            yield (f"event-{idx}\n".encode("utf-8"), None)
            time.sleep(self.delay)

    def exec_inspect(self, exec_id):
        if self.killed:
            return {"Running": False, "ExitCode": 137}
        return {"Running": False, "ExitCode": 0}


class _StalledExecApi:
    def __init__(self) -> None:
        self.killed = False

    def exec_create(self, *args, **kwargs):
        return {"Id": "exec-stalled"}

    def exec_start(self, *args, **kwargs):
        deadline = time.monotonic() + 2.0
        while not self.killed and time.monotonic() < deadline:
            time.sleep(0.005)
        if False:
            yield None

    def exec_inspect(self, exec_id):
        if self.killed:
            return {"Running": False, "ExitCode": 137}
        return {"Running": True, "Pid": 4242, "ExitCode": None}


def test_managed_process_watchdog_allows_stream_progress(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    api = _StreamingExecApi(chunks=5, delay=0.02)
    container = SimpleNamespace(id="container-1", name="c1", client=SimpleNamespace(api=api))
    process = ManagedProcess(container, ["streaming-worker"], {}, no_progress_seconds=0.08)

    process.start()
    result = process.communicate(timeout=2.0)

    assert result.returncode == 0
    assert not result.timed_out
    assert not result.no_progress
    assert result.stdout.count("event-") == 5


def test_managed_process_watchdog_terminates_after_no_progress(monkeypatch) -> None:
    monkeypatch.setattr(process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    api = _StalledExecApi()

    def _exec_run(cmd, **kwargs):
        api.killed = True
        return SimpleNamespace(exit_code=0)

    container = SimpleNamespace(
        id="container-1", name="c1", exec_run=_exec_run, client=SimpleNamespace(api=api),
    )
    process = ManagedProcess(container, ["stalled-worker"], {}, no_progress_seconds=0.03)

    process.start()
    result = process.communicate(timeout=2.0)

    assert api.killed is True
    assert result.timed_out is True
    assert result.no_progress is True
    assert result.returncode != 0


def test_managed_process_cancel_kills_tagged_tree_and_wakes_immediately() -> None:
    import threading

    created_envs: list[dict] = []
    exec_commands: list[list[str]] = []
    started = threading.Event()
    killed = threading.Event()

    class _CancellableExecApi:
        def exec_create(self, container_id, cmd, **kwargs):
            created_envs.append(dict(kwargs.get("environment") or {}))
            return {"Id": "exec-cancel"}

        def exec_start(self, *args, **kwargs):
            started.set()
            killed.wait(timeout=5.0)
            if False:
                yield None

        def exec_inspect(self, exec_id):
            if killed.is_set():
                return {"Running": False, "ExitCode": 137}
            return {"Running": True, "Pid": 999999, "ExitCode": None}

    api = _CancellableExecApi()

    def _exec_run(cmd, **kwargs):
        exec_commands.append(list(cmd))
        killed.set()
        return SimpleNamespace(exit_code=0)

    container = SimpleNamespace(
        id="container-1", name="c1", exec_run=_exec_run, client=SimpleNamespace(api=api),
    )
    process = ManagedProcess(container, ["slow-worker"], {"FOO": "bar"}, no_progress_seconds=60.0)
    process.start()
    assert started.wait(timeout=1.0)

    t0 = time.monotonic()
    canceller = threading.Timer(0.02, lambda: process.cancel("project completed"))
    canceller.start()
    try:
        result = process.communicate(timeout=60.0)
    finally:
        canceller.cancel()
    elapsed = time.monotonic() - t0

    assert elapsed < 1.0
    assert result.cancelled is True
    assert result.cancel_reason == "project completed"
    assert len(created_envs) == 1
    tag = created_envs[0]["CAIRN_EXEC_TAG"]
    assert tag
    assert any(tag in cmd for cmd in exec_commands)
    assert all("999999" not in " ".join(cmd) for cmd in exec_commands)


def test_kill_tagged_tree_uses_stdout_true_skips_redundant_scan_and_omits_host_pid_kill(caplog) -> None:
    import logging

    assert not hasattr(ManagedProcess, "_kill_pid")

    calls: list[dict] = []
    inspect_states = [{"Running": True, "Pid": 55555}, {"Running": False, "ExitCode": 0}]

    class _RaceApi:
        def exec_inspect(self, exec_id):
            return inspect_states.pop(0) if inspect_states else {"Running": False, "ExitCode": 0}

    def _exec_run(cmd, **kwargs):
        calls.append(dict(kwargs))
        return SimpleNamespace(exit_code=1)

    container = SimpleNamespace(
        id="ctr-race", name="ctr-race", exec_run=_exec_run, client=SimpleNamespace(api=_RaceApi()),
    )
    proc = ManagedProcess(container, ["cmd"], {})
    proc._exec_id = "exec-race"

    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        proc.kill()

    # stdout=True so docker-py returns integer exit_code; exit_code==1 stops without redundant fallback scan.
    assert len(calls) == 1
    assert calls[0]["stdout"] is True
    assert calls[0]["stderr"] is False
    assert calls[0]["user"] == "0"
    # Post-kill exec_inspect saw Running=False -> no spurious warning.
    assert "tagged kill found no running container processes" not in caplog.text

    # When exec is genuinely still Running after exit_code==1, warning IS emitted.
    still_running_api = SimpleNamespace(exec_inspect=lambda eid: {"Running": True, "Pid": 55555})
    container2 = SimpleNamespace(
        id="ctr-stuck", name="ctr-stuck", exec_run=_exec_run, client=SimpleNamespace(api=still_running_api),
    )
    proc2 = ManagedProcess(container2, ["cmd"], {})
    proc2._exec_id = "exec-stuck"
    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        proc2.kill()
    assert "tagged kill found no running container processes" in caplog.text


def test_managed_process_reaps_tagged_orphans_on_normal_and_timeout_exit(caplog) -> None:
    import logging

    for exit_code, reap_exit_code, expect_log in (
        (0, 0, True),    # Normal exit with surviving orphan -> reaped + INFO logged
        (124, 0, True),  # Container-side timeout(1) exit 124 -> reaped + INFO logged
        (0, 1, False),   # Normal clean exit with no orphans -> no INFO noise
    ):
        reap_cmds: list[list[str]] = []
        created_tags: list[str] = []

        class _ExitApi:
            def exec_create(self, container_id, cmd, **kwargs):
                created_tags.append(kwargs["environment"]["CAIRN_EXEC_TAG"])
                return {"Id": f"exec-{exit_code}"}

            def exec_start(self, *args, **kwargs):
                yield (b"done\n", None)

            def exec_inspect(self, exec_id):
                return {"Running": False, "ExitCode": exit_code}

        def _exec_run(cmd, **kwargs):
            reap_cmds.append(list(cmd))
            return SimpleNamespace(exit_code=reap_exit_code)

        container = SimpleNamespace(
            id="ctr-reap", name="ctr-reap", exec_run=_exec_run, client=SimpleNamespace(api=_ExitApi()),
        )
        proc = ManagedProcess(container, ["worker"], {})
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=process_module.__name__):
            proc.start()
            result = proc.communicate(timeout=5.0)

        assert result.returncode == exit_code
        assert len(reap_cmds) == 1
        assert created_tags[0] in reap_cmds[0]
        assert "is_in_tmux" in reap_cmds[0][2]
        assert ("reaped residual container processes" in caplog.text) is expect_log

    # Non-DockerException transport error during post-exit cleanup must NOT discard ProcessResult
    # and must NOT retry a second time on the {} fallback.
    err_calls = {"count": 0}

    class _OkApi:
        def exec_create(self, *args, **kwargs):
            return {"Id": "exec-ok"}

        def exec_start(self, *args, **kwargs):
            yield (b'{"accepted": true}\n', None)

        def exec_inspect(self, exec_id):
            return {"Running": False, "ExitCode": 0}

    def _failing_exec_run(cmd, **kwargs):
        err_calls["count"] += 1
        raise ConnectionError("docker socket reset")

    err_container = SimpleNamespace(
        id="ctr-err", name="ctr-err", exec_run=_failing_exec_run, client=SimpleNamespace(api=_OkApi()),
    )
    proc_err = ManagedProcess(err_container, ["worker"], {})
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=process_module.__name__):
        proc_err.start()
        res_err = proc_err.communicate(timeout=5.0)
    assert res_err.returncode == 0
    assert res_err.stdout == '{"accepted": true}\n'
    assert err_calls["count"] == 1
    assert "failed to kill tagged container exec tree" in caplog.text


def test_local_process_reaps_residual_group_safely(monkeypatch, tmp_path) -> None:
    # Verify POSIX residual-group reaping contract deterministically on all platforms.
    signals_sent: list[tuple[int, int]] = []
    alive_checks = {"count": 0}

    def _fake_killpg(pgid: int, sig: int) -> None:
        signals_sent.append((pgid, sig))
        if sig == 0:
            alive_checks["count"] += 1
            if alive_checks["count"] >= 3:
                raise ProcessLookupError()

    monkeypatch.setattr(local_process_module.os, "name", "posix", raising=False)
    monkeypatch.setattr(local_process_module.os, "getpgrp", lambda: 100, raising=False)
    monkeypatch.setattr(local_process_module.os, "killpg", _fake_killpg, raising=False)
    monkeypatch.setattr(local_process_module.time, "sleep", lambda _s: None)

    proc = LocalProcess(["true"], cwd=str(tmp_path), env={})
    # Safety guard: refuses to signal own dispatcher process group or invalid pgid.
    proc._pgid = 100
    assert proc._reap_residual_group() is False
    proc._pgid = 1
    assert proc._reap_residual_group() is False
    assert signals_sent == []

    # Active orphan in child pgid -> probe(0), SIGTERM, exits on follow-up probe(0) without SIGKILL.
    sigkill = getattr(local_process_module.signal, "SIGKILL", None)
    if sigkill is None:
        monkeypatch.setattr(local_process_module.signal, "SIGKILL", 9, raising=False)
        sigkill = 9
    proc._pgid = 4242
    assert proc._reap_residual_group() is True
    assert signals_sent[0] == (4242, 0)
    assert signals_sent[1] == (4242, local_process_module.signal.SIGTERM)
    assert (4242, sigkill) not in signals_sent

    # Stubborn orphan ignoring SIGTERM -> escalates to SIGKILL.
    signals_sent.clear()
    monkeypatch.setattr(
        local_process_module.os,
        "killpg",
        lambda pgid, sig: signals_sent.append((pgid, sig)),
        raising=False,
    )
    ticks = iter([0.0, 0.2, 0.6])
    monkeypatch.setattr(local_process_module.time, "monotonic", lambda: next(ticks, 1.0))
    assert proc._reap_residual_group() is True
    assert (4242, local_process_module.signal.SIGTERM) in signals_sent
    assert (4242, sigkill) in signals_sent


def test_stdout_stream_buffer_drops_pi_deltas_across_chunks_and_preserves_needed_events() -> None:
    import json
    import threading
    from cairn.dispatcher.runtime.process import StdoutStreamBuffer
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    session_line = json.dumps({"type": "session", "id": "sess-oom-1"}) + "\n"
    huge_delta = json.dumps({"type": "message_update", "message": {"text": "X" * 200_000}}) + "\n"
    tool_delta = '  { "type" : "tool_execution_update" , "partialResult": "' + ("Y" * 50_000) + '"}\r\n'
    large_kept = json.dumps({"type": "tool_execution_end", "toolName": "bash", "result": "K" * 80_000}) + "\n"
    final_msg = json.dumps({
        "type": "message_end",
        "message": {
            "role": "assistant",
            "stopReason": "stop",
            "content": [{"type": "text", "text": '{"accepted": true, "data": {"description": "TOKEN_RAW_123"}}'}],
        },
    }) + "\n"
    truncated_delta_no_nl = '{"type":"message_update","partial":"cut-off'

    # Feed in awkward small chunks that split right through JSON keys, delimiters, CRLF, and >64KB kept lines.
    stream = session_line + huge_delta + tool_delta + large_kept + final_msg + truncated_delta_no_nl
    for step in (7, 13, 19, 65536):
        b = StdoutStreamBuffer()
        for i in range(0, len(stream), step):
            b.feed(stream[i : i + step])
        out = b.getvalue()
        assert "message_update" not in out
        assert "tool_execution_update" not in out
        assert b.dropped_lines == 2
        assert b.dropped_chars >= 250_000
        assert ("K" * 80_000) in out
        assert len(out) < 85_000
        driver = PiDriver(local=False)
        assert driver.extract_session(None, out, "") == "sess-oom-1"
        assert "TOKEN_RAW_123" in driver.extract_response_text(out, "")

    # Plain non-JSON stdout without trailing newline is preserved verbatim.
    plain = StdoutStreamBuffer()
    plain.feed('{"accepted": true}')
    assert plain.getvalue() == '{"accepted": true}'

    # Concurrent feed() + getvalue()/snapshot() must never duplicate prefixes or corrupt JSONL lines.
    race_buf = StdoutStreamBuffer()
    kept_line = '{"type":"message_end","payload":"' + ("Q" * 150) + '"}\n'
    done = threading.Event()

    def _writer() -> None:
        for _ in range(200):
            for i in range(0, len(kept_line), 32):
                race_buf.feed(kept_line[i : i + 32])
        done.set()

    t = threading.Thread(target=_writer)
    t.start()
    while not done.is_set():
        snap = race_buf.getvalue()
        # Every completed line in any mid-flight snapshot must match kept_line verbatim.
        for ln in snap.splitlines(keepends=True):
            if ln.endswith("\n"):
                assert ln == kept_line
    t.join()
    assert race_buf.getvalue().count(kept_line) == 200


def test_managed_and_local_process_drop_deltas_while_keeping_watchdog_alive(
    monkeypatch, tmp_path,
) -> None:
    import json
    from cairn.dispatcher.workers.adapters.pi import PiDriver

    monkeypatch.setattr(process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)
    monkeypatch.setattr(local_process_module, "WATCHDOG_POLL_INTERVAL_SECONDS", 0.005)

    # 1) ManagedProcess: streaming message_update chunks keep no_progress watchdog alive
    #    while keeping final result.stdout tiny and parseable by PiDriver.
    class _DeltaStreamApi:
        def exec_create(self, *args, **kwargs):
            return {"Id": "exec-delta"}

        def exec_start(self, *args, **kwargs):
            yield (b'{"type":"session","id":"sess-ctr"}\n', None)
            delta = ('{"type":"message_update","msg":"' + ("Z" * 100_000) + '"}\n').encode("utf-8")
            for _ in range(6):
                yield (delta, None)
                time.sleep(0.025)
            end = (
                json.dumps({
                    "type": "message_end",
                    "message": {
                        "role": "assistant",
                        "stopReason": "stop",
                        "content": [{"type": "text", "text": "CTR_OK"}],
                    },
                })
                + "\n"
            ).encode("utf-8")
            yield (end, None)

        def exec_inspect(self, exec_id):
            return {"Running": False, "ExitCode": 0}

    container = SimpleNamespace(id="ctr-delta", name="ctr-delta", client=SimpleNamespace(api=_DeltaStreamApi()))
    mproc = ManagedProcess(container, ["pi"], {}, no_progress_seconds=0.08)
    mproc.start()
    mres = mproc.communicate(timeout=5.0)
    assert mres.returncode == 0
    assert not mres.timed_out and not mres.no_progress
    assert "message_update" not in mres.stdout
    assert len(mres.stdout) < 1_000
    assert PiDriver(local=False).extract_session(None, mres.stdout, "") == "sess-ctr"
    assert PiDriver(local=False).extract_response_text(mres.stdout, "") == "CTR_OK"

    # 2) LocalProcess: real subprocess streaming huge message_update lines keeps watchdog alive
    #    and drops deltas from result.stdout.
    script = (
        "import json, time\n"
        "print(json.dumps({'type': 'session', 'id': 'sess-loc'}), flush=True)\n"
        "delta = json.dumps({'type': 'message_update', 'msg': 'A' * 50000})\n"
        "for _ in range(6):\n"
        "    print(delta, flush=True)\n"
        "    time.sleep(0.025)\n"
        "print(json.dumps({'type': 'message_end', 'message': {'role': 'assistant', 'stopReason': 'stop', 'content': [{'type': 'text', 'text': 'LOC_OK'}]}}), flush=True)\n"
    )
    lproc = LocalProcess(
        [sys.executable, "-c", script],
        cwd=str(tmp_path),
        env=os.environ.copy(),
        no_progress_seconds=0.08,
    )
    lproc.start()
    lres = lproc.communicate(timeout=5.0)
    assert lres.returncode == 0
    assert not lres.timed_out and not lres.no_progress
    assert "message_update" not in lres.stdout
    assert len(lres.stdout) < 1_000
    assert PiDriver(local=True).extract_session(None, lres.stdout, "") == "sess-loc"
    assert PiDriver(local=True).extract_response_text(lres.stdout, "") == "LOC_OK"
