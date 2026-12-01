from __future__ import annotations

import copy
import hashlib
import json
import os
import select
import signal
from pathlib import Path
import subprocess
import sys
import time

import pytest

from cairn.dispatcher.runtime.linux_supervisor import (
    LINUX_SUPERVISOR_ID,
    LinuxCompletionRecord,
    LinuxSupervisorStore,
    LinuxSupervisorHandle,
)
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.sessions import pi_sdk
from cairn.dispatcher.sessions.pi_sdk import InteractiveJsonlProcess
from cairn.dispatcher.runtime.runtime_terminal import (
    CleanupAttempt,
    begin_cleanup_observation,
    cleanup_payload,
    record_cleanup_observation,
    validate_cleanup_observation,
)


@pytest.mark.parametrize("boundary", ["local", "sdk"])
@pytest.mark.parametrize(
    "inputs", ["token_only", "store_only", "malformed_token", "invalid_store"],
)
def test_linux_process_boundaries_reject_invalid_supervision_before_spawn(
    tmp_path: Path, monkeypatch, boundary: str, inputs: str,
) -> None:
    import cairn.dispatcher.runtime.local_process as local_process_module
    import cairn.dispatcher.sessions.pi_sdk as pi_sdk_module

    monkeypatch.setattr(local_process_module.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk_module.sys, "platform", "linux")
    store = LinuxSupervisorStore(tmp_path / "supervision")
    token = CleanupAttempt("1" * 32, "2" * 64, None)
    if inputs == "token_only":
        token_arg, store_arg = token, None
    elif inputs == "store_only":
        token_arg, store_arg = None, store
    elif inputs == "malformed_token":
        token_arg, store_arg = CleanupAttempt("INVALID", "2" * 64, None), store
    else:
        token_arg, store_arg = token, object()
    if boundary == "local":
        constructor = lambda: LocalProcess(
            [sys.executable, "-c", "raise AssertionError('spawned')"], str(tmp_path), {},
            platform_name="posix", cleanup_attempt=token_arg,
            linux_supervisor_store=store_arg,
        )
    else:
        constructor = lambda: InteractiveJsonlProcess(
            [sys.executable, "-c", "raise AssertionError('spawned')"], tmp_path, {},
            cleanup_attempt=token_arg, linux_supervisor_store=store_arg,
        )

    with pytest.raises((TypeError, ValueError, RuntimeError)):
        constructor()


@pytest.mark.parametrize("boundary", ["local", "sdk"])
def test_linux_process_boundaries_accept_structural_supervisor_store(
    tmp_path: Path, monkeypatch, boundary: str,
) -> None:
    import cairn.dispatcher.runtime.local_process as local_process_module
    import cairn.dispatcher.sessions.pi_sdk as pi_sdk_module

    class StructuralStore:
        @staticmethod
        def spec(*_args):
            raise AssertionError("start was not requested")

        @staticmethod
        def launch(*_args, **_kwargs):
            raise AssertionError("start was not requested")

    monkeypatch.setattr(local_process_module.sys, "platform", "linux")
    monkeypatch.setattr(pi_sdk_module.sys, "platform", "linux")
    token = CleanupAttempt("1" * 32, "2" * 64, None)
    if boundary == "local":
        process = LocalProcess(
            [sys.executable, "-c", "pass"], str(tmp_path), {},
            platform_name="posix", cleanup_attempt=token,
            linux_supervisor_store=StructuralStore(),
        )
    else:
        process = InteractiveJsonlProcess(
            [sys.executable, "-c", "pass"], tmp_path, {},
            cleanup_attempt=token, linux_supervisor_store=StructuralStore(),
        )
    assert process is not None


def _complete_record(attempt_id: str, owner_digest: str) -> dict[str, object]:
    return {
        "version": 1,
        "attempt_id": attempt_id,
        "owner_digest": owner_digest,
        "supervisor_id": LINUX_SUPERVISOR_ID,
        "state": "complete",
        "boot_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "helper_pid": 123,
        "helper_start_ticks": 456,
        "target_started": True,
        "target_pid": 124,
        "target_start_ticks": 457,
        "target_returncode": 0,
        "shutdown_reason": "normal_exit",
        "root_reaped": True,
        "adopted_reaped": 0,
        "processes_remaining": 0,
        "completed_at_unix_ns": 1,
        "failure": None,
    }


def test_v2_attempt_ledger_is_identity_bound_and_preserves_windows_v1() -> None:
    runtime: dict = {}
    attempt = begin_cleanup_observation(runtime, owner_digest="a" * 64)
    assert isinstance(attempt, CleanupAttempt)
    observation = runtime["cleanup_observation"]
    assert observation["version"] == 2
    assert observation["attempts"][0]["attempt_id"] == attempt.attempt_id
    assert observation["attempts"][0]["owner_digest"] == "a" * 64
    assert cleanup_payload(observation) is None

    class Result:
        cleanup_supervisor_id = "windows-job-object-v1"
        processes_remaining = 0
        reaped = True
        pipes_drained = True

    record_cleanup_observation(runtime, Result(), attempt=attempt, attempt_recorded=True)
    assert cleanup_payload(observation)["supervisor_id"] == "windows-job-object-v1"
    assert cleanup_payload({
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
        "supervisor_id": "windows-job-object-v1",
    }) is not None


def test_cleanup_payload_never_heals_corrupt_v2_observation() -> None:
    runtime: dict = {}
    attempt = begin_cleanup_observation(runtime, owner_digest="a" * 64)
    assert isinstance(attempt, CleanupAttempt)

    class Result:
        cleanup_supervisor_id = "windows-job-object-v1"
        cleanup_evidence_sha256 = None
        processes_remaining = 0
        reaped = True
        pipes_drained = True

    record_cleanup_observation(runtime, Result(), attempt=attempt, attempt_recorded=True)
    valid = runtime["cleanup_observation"]
    corruptions = []
    for mutate in (
        lambda item: item.update(process_count=9),
        lambda item: item["attempts"].append(copy.deepcopy(item["attempts"][0])),
        lambda item: item["attempts"][0].update(owner_digest="A" * 64),
        lambda item: item["attempts"][0].update(state="pending"),
        lambda item: item["attempts"][0].update(processes_remaining=None),
        lambda item: item["attempts"][0].update(supervisor_id="linux-subreaper-v1"),
    ):
        candidate = copy.deepcopy(valid)
        mutate(candidate)
        corruptions.append(candidate)
    for candidate in corruptions:
        before = copy.deepcopy(candidate)
        assert cleanup_payload(candidate) is None
        assert candidate == before
        with pytest.raises(ValueError):
            validate_cleanup_observation(candidate)


@pytest.mark.parametrize("wrong_field", ["attempt_id", "owner_digest"])
def test_completion_record_rejects_wrong_identity_with_valid_marker(
    tmp_path: Path, wrong_field: str,
) -> None:
    attempt_id = "1" * 32
    owner_digest = "2" * 64
    record = _complete_record(attempt_id, owner_digest)
    record[wrong_field] = "3" * (32 if wrong_field == "attempt_id" else 64)
    encoded = json.dumps(
        record, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    path = tmp_path / "record.json"
    path.write_bytes(encoded)
    Path(str(path) + ".durable").write_text(
        hashlib.sha256(encoded).hexdigest(), encoding="ascii",
    )

    expected = (
        "completion record attempt mismatch"
        if wrong_field == "attempt_id"
        else "completion record owner mismatch"
    )
    with pytest.raises(ValueError, match=expected):
        LinuxCompletionRecord.load_strict(
            path,
            expected_attempt_id=attempt_id,
            expected_owner_digest=owner_digest,
        )

    # Positive control: the same durable bytes are accepted for their exact owner.
    parsed = LinuxCompletionRecord.load_strict(
        path,
        expected_attempt_id=record["attempt_id"],
        expected_owner_digest=record["owner_digest"],
    )
    assert parsed.proves_empty()


def test_completion_record_parser_is_strict_and_owner_bound(tmp_path: Path) -> None:
    attempt_id = "1" * 32
    owner_digest = "2" * 64
    path = tmp_path / "record.json"
    record = _complete_record(attempt_id, owner_digest)
    encoded = json.dumps(
        record, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    path.write_bytes(encoded)
    Path(str(path) + ".durable").write_text(
        hashlib.sha256(encoded).hexdigest(), encoding="ascii",
    )
    parsed = LinuxCompletionRecord.load_strict(
        path, expected_attempt_id=attempt_id, expected_owner_digest=owner_digest,
    )
    assert parsed.proves_empty()
    assert len(parsed.evidence_sha256) == 64

    record["argv"] = ["secret"]
    path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(ValueError):
        LinuxCompletionRecord.load_strict(
            path, expected_attempt_id=attempt_id, expected_owner_digest=owner_digest,
        )

    path.write_text('{"version":1,"version":1}', encoding="utf-8")
    with pytest.raises(ValueError):
        LinuxCompletionRecord.load_strict(
            path, expected_attempt_id=attempt_id, expected_owner_digest=owner_digest,
        )


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
@pytest.mark.parametrize(
    "source",
    [
        "print('normal', flush=True)",
        (
            "import subprocess,sys; "
            "subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); "
            "print('root-first', flush=True)"
        ),
        (
            "import os,sys,time; pid=os.fork(); "
            "(sys.exit(0) if pid else None); "
            "os.setsid() if pid == 0 else None; "
            "pid2=os.fork() if pid == 0 else 1; "
            "sys.exit(0) if pid == 0 and pid2 else None; "
            "time.sleep(30) if pid == 0 and pid2 == 0 else None"
        ),
        (
            "import subprocess,sys; subprocess.Popen([sys.executable,'-c',"
            "'import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(30)']); "
            "print('term-ignore', flush=True)"
        ),
    ],
)
def test_native_linux_helper_reaps_root_and_descendants(tmp_path: Path, source: str) -> None:
    attempt = CleanupAttempt("3" * 32, "4" * 64, None)
    store = LinuxSupervisorStore(tmp_path / "supervision")
    process = LocalProcess(
        [sys.executable, "-c", source],
        cwd=str(tmp_path),
        env=dict(os.environ),
        term_grace_seconds=1,
        cleanup_attempt=attempt,
        linux_supervisor_store=store,
    )
    process.start(lambda: True)
    result = process.communicate(timeout=8)
    assert result.processes_remaining == 0
    assert result.reaped is True
    assert result.cleanup_supervisor_id == LINUX_SUPERVISOR_ID
    assert result.pipes_drained is True


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_native_linux_target_stdio_eof_precedes_long_lived_helper_cleanup(
    tmp_path: Path,
) -> None:
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("4" * 32, "5" * 64, 1.5)
    ready = tmp_path / "descendant-ready"
    descendant = (
        "import signal,time; from pathlib import Path; "
        "signal.signal(signal.SIGTERM,signal.SIG_IGN); "
        f"Path({str(ready)!r}).write_text('ready'); time.sleep(30)"
    )
    source = f"""import subprocess, sys, time
from pathlib import Path
ready = Path({str(ready)!r})
subprocess.Popen(
    [sys.executable, "-c", {descendant!r}],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
)
deadline = time.monotonic() + 5
while not ready.exists() and time.monotonic() < deadline:
    time.sleep(0.01)
assert ready.exists()
print("target-complete", flush=True)
"""
    handle = store.launch(
        spec, [sys.executable, "-c", source], cwd=tmp_path,
        env=dict(os.environ), stdin=subprocess.DEVNULL,
    )
    try:
        handle.authorize_start(5)
        assert handle.process.stdout is not None
        started = time.monotonic()
        deadline = started + 1.0
        output = bytearray()
        reached_eof = False
        while time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            if not select.select([handle.process.stdout], [], [], remaining)[0]:
                break
            chunk = os.read(handle.process.stdout.fileno(), 4096)
            if not chunk:
                reached_eof = True
                break
            output.extend(chunk)
        assert reached_eof
        assert bytes(output) == b"target-complete\n"
        assert time.monotonic() - started < 1.0
        assert handle.process.poll() is None
        record = handle.wait_record(8)
        assert record is not None and record.proves_empty()
    finally:
        handle.close()
        if handle.process.poll() is None:
            handle.process.kill()
            handle.process.wait(timeout=3)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_native_linux_helper_escalates_after_term_acknowledged_without_exit(tmp_path: Path) -> None:
    ready = tmp_path / "target-ready"
    term = tmp_path / "target-term"
    source = (
        "import os,signal,time; from pathlib import Path; "
        f"term=Path({str(term)!r}); tmp=term.with_suffix('.tmp'); "
        "signal.signal(signal.SIGTERM, lambda *_: (tmp.write_text('term'), os.replace(tmp, term))); "
        f"Path({str(ready)!r}).write_text('ready'); "
        "time.sleep(30)"
    )
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("5" * 32, "6" * 64, 0.2)
    handle = store.launch(
        spec, [sys.executable, "-c", source], cwd=tmp_path,
        env=dict(os.environ), stdin=subprocess.DEVNULL,
    )
    try:
        handle.authorize_start(5)
        deadline = time.monotonic() + 5
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert ready.exists()
        assert handle.request_terminate("cancel")
        deadline = time.monotonic() + 5
        while not term.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert term.read_text() == "term"
        record = handle.wait_record(8)
        assert record is not None and record.proves_empty()
        assert record.raw["shutdown_reason"] == "cancel"
        assert record.raw["target_returncode"] == -signal.SIGKILL
    finally:
        handle.close()
        if handle.process.poll() is None:
            handle.process.kill()
            handle.process.wait(timeout=3)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_native_linux_interactive_process_drains_clean_eof_while_helper_cleans_descendant(
    tmp_path: Path,
) -> None:
    attempt = CleanupAttempt("7" * 32, "8" * 64, None)
    store = LinuxSupervisorStore(tmp_path / "supervision")
    ready = tmp_path / "sdk-descendant-ready"
    descendant = (
        "import signal,time; from pathlib import Path; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        f"Path({str(ready)!r}).write_text('ready'); time.sleep(30)"
    )
    source = (
        "import subprocess,sys,time; from pathlib import Path; "
        f"ready=Path({str(ready)!r}); "
        f"subprocess.Popen([sys.executable,'-c',{descendant!r}],"
        "stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL); "
        "deadline=time.monotonic()+5; "
        "\nwhile not ready.exists() and time.monotonic()<deadline: time.sleep(.01)\n"
        "assert ready.exists(); print('{\"v\":1,\"type\":\"probe\"}', flush=True)"
    )
    process = InteractiveJsonlProcess(
        [sys.executable, "-c", source], tmp_path, dict(os.environ),
        cleanup_attempt=attempt, linux_supervisor_store=store,
    )
    process.start()
    assert process.next_frame(2) == {"v": 1, "type": "probe"}
    assert process.next_frame(2, allow_eof=True) is pi_sdk._EOF
    assert process._process is not None and process._process.poll() is None
    result = process.finish()
    assert result.cleanup_supervisor_id == LINUX_SUPERVISOR_ID
    assert result.processes_remaining == 0
    assert result.pipes_drained is True


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_control_eof_cleans_tree_and_writes_completion(tmp_path: Path) -> None:
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("5" * 32, "6" * 64, 0.2)
    handle = store.launch(
        spec,
        [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=tmp_path,
        env=dict(os.environ),
        stdin=subprocess.DEVNULL,
    )
    handle.authorize_start(5)
    handle.close()
    deadline = time.monotonic() + 8
    record = None
    while time.monotonic() < deadline:
        record = store.load_complete(spec.attempt_id, spec.owner_digest)
        if record is not None:
            break
        time.sleep(0.05)
    assert record is not None and record.proves_empty()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_dispatcher_parent_sigkill_control_eof_finishes_cleanup(tmp_path: Path) -> None:
    root = tmp_path / "supervision"
    ready = tmp_path / "ready"
    script = (
        "import os,sys,time; from pathlib import Path; "
        "from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorStore; "
        f"s=LinuxSupervisorStore(Path({str(root)!r})); "
        "x=s.spec('9'*32,'a'*64,.2); "
        "h=s.launch(x,[sys.executable,'-c','import time; time.sleep(30)'],"
        f"cwd=Path({str(tmp_path)!r}),env=dict(os.environ)); "
        "h.authorize_start(5); "
        f"Path({str(ready)!r}).write_text('ready'); time.sleep(30)"
    )
    parent = subprocess.Popen([sys.executable, "-c", script], env=dict(os.environ))
    try:
        deadline = time.monotonic() + 8
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert ready.exists()
        os.kill(parent.pid, signal.SIGKILL)
        parent.wait(timeout=3)
        store = LinuxSupervisorStore(root)
        deadline = time.monotonic() + 8
        record = None
        while time.monotonic() < deadline:
            record = store.load_complete("9" * 32, "a" * 64)
            if record is not None:
                break
            time.sleep(0.05)
        assert record is not None and record.proves_empty()
    finally:
        if parent.poll() is None:
            parent.kill()
            parent.wait(timeout=3)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_helper_sigkill_never_creates_complete_evidence(tmp_path: Path) -> None:
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("b" * 32, "c" * 64, 0.2)
    handle = store.launch(
        spec, [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=tmp_path, env=dict(os.environ), stdin=subprocess.DEVNULL,
    )
    handle.authorize_start(5)
    started = handle.load_record()
    assert started is not None and started.raw["target_pid"] is not None
    target_pid = int(started.raw["target_pid"])
    try:
        handle.process.kill()
        handle.process.wait(timeout=3)
        time.sleep(0.2)
        assert store.load_complete(spec.attempt_id, spec.owner_digest) is None
    finally:
        handle.close()
        try:
            os.killpg(target_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_record_failure_after_release_cleans_but_never_trusts(tmp_path: Path) -> None:
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("d" * 32, "e" * 64, 0.2)
    pid_path = tmp_path / "target-pids"
    env = dict(os.environ)
    env["CAIRN_TEST_FAIL_LINUX_RECORD_AFTER_START"] = "1"
    source = (
        "from pathlib import Path; import os,subprocess,sys,time; "
        "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(30)']); "
        f"Path({str(pid_path)!r}).write_text(str(os.getpid())+','+str(child.pid)); "
        "time.sleep(30)"
    )
    handle = store.launch(
        spec, [sys.executable, "-c", source],
        cwd=tmp_path, env=env, stdin=subprocess.DEVNULL,
    )
    try:
        with pytest.raises(RuntimeError):
            handle.authorize_start(5)
        handle.close()
        handle.process.wait(timeout=8)
        assert store.load_complete(spec.attempt_id, spec.owner_digest) is None
        if pid_path.exists():
            for pid in (int(value) for value in pid_path.read_text().split(",")):
                with pytest.raises(ProcessLookupError):
                    os.kill(pid, 0)
    finally:
        handle.close()
        if handle.process.poll() is None:
            handle.process.kill()
            handle.process.wait(timeout=3)


def test_completion_record_rejects_noninteger_and_unsafe_inputs(tmp_path: Path) -> None:
    attempt_id = "1" * 32
    owner_digest = "2" * 64
    path = tmp_path / "record.json"
    for field, value in (
        ("version", True),
        ("helper_pid", 1.5),
        ("processes_remaining", False),
        ("shutdown_reason", 1),
        ("shutdown_reason", "unsupported"),
        ("boot_id", "not-a-boot-id"),
    ):
        record = _complete_record(attempt_id, owner_digest)
        record[field] = value
        path.write_text(json.dumps(record), encoding="utf-8")
        with pytest.raises(ValueError):
            LinuxCompletionRecord.load_strict(
                path, expected_attempt_id=attempt_id,
                expected_owner_digest=owner_digest,
            )
    target = tmp_path / "target.json"
    target.write_text(json.dumps(_complete_record(attempt_id, owner_digest)), encoding="utf-8")
    path.unlink()
    try:
        path.symlink_to(target)
    except (NotImplementedError, OSError):
        pytest.skip("symlink creation is unavailable")
    with pytest.raises(ValueError):
        LinuxCompletionRecord.load_strict(
            path, expected_attempt_id=attempt_id, expected_owner_digest=owner_digest,
        )


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_post_rename_directory_fsync_failure_leaves_no_acceptable_proof(
    tmp_path: Path,
) -> None:
    attempt = CleanupAttempt("f" * 32, "1" * 64, None)
    store = LinuxSupervisorStore(tmp_path / "supervision")
    env = dict(os.environ)
    env["CAIRN_TEST_FAIL_LINUX_DIRECTORY_FSYNC_AFTER_COMPLETE"] = "1"
    process = LocalProcess(
        [sys.executable, "-c", "print('done', flush=True)"],
        cwd=str(tmp_path), env=env, term_grace_seconds=0.2,
        cleanup_attempt=attempt, linux_supervisor_store=store,
    )
    process.start(lambda: True)
    result = process.communicate(timeout=5)
    assert result.cleanup_supervisor_id is None
    assert result.reaped is False
    assert store.load_complete(attempt.attempt_id, attempt.owner_digest) is None
    assert not store.spec(attempt.attempt_id, attempt.owner_digest, 1).record_path.exists()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_lost_unread_started_acknowledgement_still_cleans_tree(tmp_path: Path) -> None:
    store = LinuxSupervisorStore(tmp_path / "supervision")
    spec = store.spec("2" * 32, "3" * 64, 0.2)
    handle = store.launch(
        spec, [sys.executable, "-c", "import time; time.sleep(30)"],
        cwd=tmp_path, env=dict(os.environ), stdin=subprocess.DEVNULL,
    )
    handle.release_start()
    assert select.select([handle.control], [], [], 5)[0]
    handle.close()
    handle.process.wait(timeout=8)
    record = store.load_complete(spec.attempt_id, spec.owner_digest)
    assert record is not None and record.proves_empty()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux only")
def test_localprocess_unread_started_ack_preserves_transient_state(tmp_path, monkeypatch):
    store = LinuxSupervisorStore(tmp_path / "supervision")
    attempt = CleanupAttempt("4" * 32, "5" * 64, None)
    process = LocalProcess(
        [sys.executable, "-c", "import time; time.sleep(30)"], cwd=str(tmp_path),
        env=dict(os.environ), term_grace_seconds=0.2, cleanup_attempt=attempt,
        linux_supervisor_store=store,
    )
    transient = tmp_path / "transient-credentials"
    transient.write_text("test credential")

    def lose_started_ack(handle, timeout):
        assert select.select([handle.control], [], [], timeout)[0]
        assert process.transient_state_cleanup_safe() is False
        handle.close()  # Reset a connection with the started frame still unread.
        raise ConnectionError("started ACK was not read")

    monkeypatch.setattr(LinuxSupervisorHandle, "wait_started", lose_started_ack)
    with pytest.raises(RuntimeError, match="target launch may have begun"):
        process.start(lambda: True)
    if process.transient_state_cleanup_safe():
        transient.unlink()
    assert transient.exists()
    assert store.load_complete(attempt.attempt_id, attempt.owner_digest) is not None


@pytest.mark.parametrize("kind", ["oversize", "symlink", "directory"])
def test_completion_marker_must_be_bounded_regular_file(tmp_path, kind):
    store = LinuxSupervisorStore(tmp_path)
    spec = store.spec("6" * 32, "7" * 64, 0.2)
    encoded = json.dumps(_complete_record(spec.attempt_id, spec.owner_digest),
                         sort_keys=True, separators=(",", ":")).encode()
    spec.record_path.write_bytes(encoded)
    digest = hashlib.sha256(encoded).hexdigest()
    marker = Path(str(spec.record_path) + ".durable")
    if kind == "oversize":
        marker.write_text(digest * 1024)
    elif kind == "directory":
        marker.mkdir()
    else:
        target = tmp_path / "outside-marker"
        target.write_text(digest)
        try:
            marker.symlink_to(target)
        except (NotImplementedError, OSError):
            pytest.skip("symlink creation is unavailable")
    assert store.load_complete(spec.attempt_id, spec.owner_digest) is None


@pytest.mark.skipif(os.name != "posix", reason="POSIX fchmod/fsync publication path")
def test_marker_publication_witnesses_only_completed_record_fsync(tmp_path, monkeypatch):
    import errno
    import stat
    from cairn.dispatcher.runtime import linux_subreaper_helper as helper

    store = LinuxSupervisorStore(tmp_path)
    spec = store.spec("6" * 32, "7" * 64, 0.2)
    marker = Path(str(spec.record_path) + ".durable")
    fsync = os.fsync
    cuts = []

    def inspect_directory_cuts(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            has_marker = marker.exists()
            is_proof = store.load_complete(spec.attempt_id, spec.owner_digest) is not None
            cuts.append((has_marker, is_proof))
            if has_marker:
                raise OSError(errno.EIO, "injected marker directory fsync failure")
        fsync(fd)

    monkeypatch.setattr(helper.os, "fsync", inspect_directory_cuts)
    with pytest.raises(OSError, match="marker directory fsync failure"):
        helper._atomic_write(str(spec.record_path), _complete_record(spec.attempt_id, spec.owner_digest))
    assert cuts == [(False, False), (True, True), (False, False)]
    assert not marker.exists() and not spec.record_path.exists()
    assert store.load_complete(spec.attempt_id, spec.owner_digest) is None
