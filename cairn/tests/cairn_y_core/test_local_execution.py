from __future__ import annotations

import copy
import json
import logging
import os
import shlex
import shutil
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from pydantic import ValidationError

from cairn.dispatcher.config import DispatchConfig, LocalConfig, WorkerConfig
from cairn.dispatcher.protocol.client import ApiResult
from cairn.dispatcher.runtime.cleanup_delivery import CleanupDeliveryStore
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.linux_supervisor import LinuxSupervisorHandle
from cairn.dispatcher.runtime.local_process import LocalProcess
from cairn.dispatcher.runtime.runtime_terminal import (
    LegacyCleanupAttempt,
    cleanup_owner_digest,
    cleanup_payload,
)
from cairn.dispatcher.runtime.step_recovery import StepRecoveryStore, worker_identity
from cairn.dispatcher.runtime import local_process_absence, startup_healthcheck
from cairn.dispatcher.scheduler import loop as loop_module
from cairn.dispatcher.sessions.pi_sdk import PiSdkBridgeError
from cairn.dispatcher.tasks import common, execute
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.workers.adapters.codex import CodexDriver
from cairn.dispatcher.workers.adapters.pi import PiDriver
from cairn.dispatcher.workers.base import WorkerProcessState
from cairn.dispatcher.workers.registry import get_driver

from conftest import FakeClient, make_config, make_execute_identity, make_step, make_project


REPO_ROOT = Path(__file__).resolve().parents[2]


# --------------------------------------------------------------------------- LocalProcess


def test_process_absence_rechecks_lsof_only_worker_outside_workspace(tmp_path, monkeypatch) -> None:
    scope = local_process_absence.LocalProcessAbsenceScope(
        uid=os.geteuid(), runtime_root=tmp_path, workspaces=(tmp_path / "workspace",),
        commands=(("pi",),),
    )
    worker_pid = 990001 if os.getpid() != 990001 else 990002
    scans = iter([{}, {worker_pid: "/usr/local/bin/pi --print"}])
    monkeypatch.setattr(local_process_absence, "_live_commands", lambda _uid: next(scans))
    monkeypatch.setattr(local_process_absence, "_current_directories", lambda _uid: {worker_pid: "/"})

    with pytest.raises(ValueError, match=f"matching live worker/workspace processes: PIDs {worker_pid}"):
        local_process_absence.observe_local_process_absence(scope)


def test_process_absence_rechecks_original_pids_without_extending_observation(tmp_path, monkeypatch) -> None:
    scope = local_process_absence.LocalProcessAbsenceScope(
        uid=os.geteuid(), runtime_root=tmp_path, workspaces=(tmp_path / "workspace",),
        commands=(("pi",),),
    )
    observed_pid = 990000 + os.getpid()
    later_pid = observed_pid + 1
    scans = iter([{}, {observed_pid: "sleep 1", later_pid: "sleep 1"}])
    monkeypatch.setattr(local_process_absence, "_live_commands", lambda _uid: next(scans))
    monkeypatch.setattr(local_process_absence, "_current_directories", lambda _uid: {observed_pid: "/"})

    observation = local_process_absence.observe_local_process_absence(scope)

    assert observation["inspected_count"] == 1
    assert observation["matching_pids"] == []


def test_local_process_captures_stdout_and_exit_code() -> None:
    process = LocalProcess(
        ["python3", "-c", "import sys; print('hello'); sys.exit(3)"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=10,
    )
    process.start()
    result = process.communicate(timeout=20)

    assert result.stdout.strip() == "hello"
    assert result.returncode == 3
    assert not result.timed_out


def test_cancelled_local_worker_result_is_recorded_in_diagnostic_trace(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    workdir = backend.ensure_running("p1")
    cancellation = TaskCancellation()
    recorded = []

    class _Recorder:
        def record(self, phase, result):
            recorded.append((phase, result))

    timer = threading.Timer(0.2, lambda: cancellation.cancel("project_stopped"))
    timer.start()
    try:
        result = common.run_worker_process(
            backend,
            workdir,
            _bare_worker("mock"),
            [sys.executable, "-c", "import time; time.sleep(30)"],
            phase="execute",
            timeout_seconds=60,
            cancellation=cancellation,
            trace_recorder=_Recorder(),
        )
    finally:
        timer.cancel()

    assert result.cancelled is True
    assert result.cancel_reason == "project_stopped"
    assert recorded == [("execute", result)]


def test_local_process_inherits_cwd(tmp_path: Path) -> None:
    process = LocalProcess(
        ["python3", "-c", "import os; print(os.getcwd())"],
        cwd=str(tmp_path),
        env=dict(os.environ),
        timeout_seconds=10,
    )
    process.start()
    result = process.communicate(timeout=20)

    assert Path(result.stdout.strip()).resolve() == tmp_path.resolve()


def test_local_process_times_out_and_kills_within_grace() -> None:
    process = LocalProcess(
        ["sh", "-c", "sleep 30"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=1,
        term_grace_seconds=2,
    )
    process.start()
    started = time.monotonic()
    result = process.communicate(timeout=30)
    elapsed = time.monotonic() - started

    assert result.timed_out
    assert elapsed < 10  # killed on its own timeout, not the 30s outer backstop


def test_local_process_kill_terminates_child_process_group(tmp_path: Path) -> None:
    stopped_file = tmp_path / "child.stopped"
    stop_file = tmp_path / "child.stop"
    child_script = (
        "trap 'printf stopped > \"$STOP_MARKER\"; exit 0' TERM; "
        "count=0; while [ ! -e \"$STOP_REQUEST\" ] && [ $count -lt 100 ]; do "
        "count=$((count + 1)); sleep 0.1; done"
    )
    script = f"sh -c {shlex.quote(child_script)} & wait"
    env = {
        **os.environ,
        "STOP_MARKER": str(stopped_file),
        "STOP_REQUEST": str(stop_file),
    }
    process = LocalProcess(
        ["sh", "-c", script],
        cwd=str(tmp_path),
        env=env,
        timeout_seconds=1,
        term_grace_seconds=2,
    )
    process.start()

    try:
        result = process.communicate(timeout=30)

        assert result.timed_out
        deadline = time.monotonic() + 3
        while not stopped_file.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert stopped_file.read_text() == "stopped"
    finally:
        stop_file.write_text("stop", encoding="utf-8")


def test_local_process_cancel_records_reason() -> None:
    process = LocalProcess(
        ["sh", "-c", "sleep 30"],
        cwd=os.getcwd(),
        env=dict(os.environ),
        timeout_seconds=30,
        term_grace_seconds=2,
    )
    process.start()
    process.cancel("project stopped")
    result = process.communicate(timeout=30)

    assert result.cancelled
    assert result.cancel_reason == "project stopped"


# --------------------------------------------------------------------------- LocalBackend


def test_local_backend_creates_isolated_project_dir(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    handle = backend.ensure_running("proj_001")

    assert backend.workspace_root == tmp_path
    assert Path(handle) == tmp_path / "proj_001"
    assert Path(handle).is_dir()
    assert backend.container_name("proj_001") == str(tmp_path / "proj_001")


def test_local_backend_exposes_expanded_and_default_effective_workspace_root(
    tmp_path: Path, monkeypatch,
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    expanded = LocalBackend(LocalConfig(workspace_root="~/workers"))
    assert expanded.workspace_root == tmp_path / "workers"

    monkeypatch.chdir(tmp_path)
    defaulted = LocalBackend(LocalConfig())
    assert defaulted.workspace_root == tmp_path


def test_local_backend_merges_host_env_with_worker_env(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("CAIRN_HOST_VAR", "host")
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", "server-secret")
    monkeypatch.setenv("CAIRN_DISPATCHER_INTERNAL_TOKEN", "dispatcher-secret")
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    handle = backend.ensure_running("proj_001")

    process = backend.build_exec_process(
        handle,
        {"CAIRN_WORKER_VAR": "worker"},
        ["sh", "-c", 'printf "%s-%s" "$CAIRN_HOST_VAR" "$CAIRN_WORKER_VAR"'],
        timeout_seconds=10,
    )
    assert "CAIRN_INTERNAL_TOKEN" not in process.env
    assert "CAIRN_DISPATCHER_INTERNAL_TOKEN" not in process.env
    process.start()
    result = process.communicate(timeout=20)

    assert result.stdout == "host-worker"


def test_local_common_env_reaches_worker_subprocess(tmp_path: Path, monkeypatch) -> None:
    # common_env (e.g. an outbound proxy) merges into every worker's env and must survive
    # all the way to the host subprocess in local mode.
    payload = _local_payload()
    payload["local"] = {"workspace_root": str(tmp_path)}
    payload["common_env"] = {
        "https_proxy": "http://127.0.0.1:7897",
        "http_proxy": "http://127.0.0.1:7897",
        "all_proxy": "http://127.0.0.1:7897",
    }
    config = DispatchConfig.model_validate(payload)
    worker = next(w for w in config.workers if w.type == "claudecode")
    assert worker.env["https_proxy"] == "http://127.0.0.1:7897"

    assert config.local is not None
    backend = LocalBackend(config.local)
    handle = backend.ensure_running("proj_001")
    process = backend.build_exec_process(
        handle,
        dict(worker.env),
        ["sh", "-c", 'printf "%s|%s|%s" "$https_proxy" "$http_proxy" "$all_proxy"'],
        timeout_seconds=10,
    )
    process.start()
    result = process.communicate(timeout=20)

    proxy = "http://127.0.0.1:7897"
    assert result.stdout == f"{proxy}|{proxy}|{proxy}"


def test_local_backend_write_text_file_writes_to_host(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    target = tmp_path / "snapshots" / "graph.yaml"

    backend.write_text_file("ignored", str(target), "facts: []\n")

    assert target.read_text() == "facts: []\n"


def test_local_backend_keep_leaves_dir_and_reports_no_cleanup(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path), completed_action="keep"))
    handle = backend.ensure_running("proj_001")

    assert backend.needs_completed_cleanup("proj_001") is False
    assert backend.cleanup_completed("proj_001") is True
    assert Path(handle).is_dir()


def test_local_backend_remove_deletes_dir_on_completion(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path), completed_action="remove"))
    handle = backend.ensure_running("proj_001")

    assert backend.needs_completed_cleanup("proj_001") is True
    assert backend.cleanup_completed("proj_001") is True
    assert not Path(handle).exists()


def test_local_backend_stopped_cleanup_is_noop(tmp_path: Path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    backend.ensure_running("proj_001")

    assert backend.needs_stopped_cleanup("proj_001") is False
    assert backend.cleanup_stopped("proj_001") is True


# --------------------------------------------------------------------------- config


def _local_payload() -> dict:
    return {
        "server": "http://127.0.0.1:8000",
        "runtime": {
            "execution": "local",
            "worker_healthcheck": "disabled",
            "interval": 3,
            "max_workers": 2,
            "max_running_projects": 1,
            "max_project_workers": 2,
            "healthcheck_timeout": 5,
            "prompt_group": "default",
        },
        "tasks": {
            "decide": {"timeout": 10, "max_steps": 3},
            "execute": {"timeout": 10, "conclude_timeout": 5},
        },
        "workers": [
            {"name": "local-claude", "type": "claudecode", "task_types": ["execute"], "max_running": 1, "priority": 0},
            {"name": "local-codex", "type": "codex", "task_types": ["execute"], "max_running": 1, "priority": 1},
            {"name": "local-pi", "type": "pi", "task_types": ["decide", "execute"], "max_running": 1, "priority": 2},
        ],
    }


def test_local_execution_needs_no_container_or_worker_env() -> None:
    config = DispatchConfig.model_validate(_local_payload())

    assert config.container is None
    assert config.local is not None
    assert config.local.completed_action == "keep"
    assert all(worker.env == {} for worker in config.workers)


def test_local_pi_byok_requires_complete_effective_routing() -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_MODEL": "model",
            "PI_API_KEY": "secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    }]

    with pytest.raises(ValidationError) as error:
        DispatchConfig.model_validate(payload)

    message = str(error.value)
    assert "PI_BASE_URL" in message
    assert "secret" not in message


def test_local_pi_byok_validation_hides_common_env_credentials() -> None:
    payload = _local_payload()
    credential = "DISTINCTIVE-COMMON-ENV-CREDENTIAL-DO-NOT-RENDER"
    payload["common_env"] = {"PI_API_KEY": credential}
    payload["workers"] = [{
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_MODEL": "model"},
    }]

    with pytest.raises(ValidationError) as error:
        DispatchConfig.model_validate(payload)

    assert credential not in str(error.value)
    assert credential not in repr(error.value)


def test_local_pi_byok_accepts_split_merged_quartet() -> None:
    payload = _local_payload()
    payload["common_env"] = {
        "PI_MODEL": "model",
        "PI_BASE_URL": "https://provider.invalid",
    }
    payload["workers"] = [{
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_API_KEY": "secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    }]

    worker = DispatchConfig.model_validate(payload).workers[0]

    assert worker.env["PI_MODEL"] == "model"
    assert worker.env["PI_BASE_URL"] == "https://provider.invalid"


def test_local_pi_byok_rejects_unexpanded_yaml_placeholder(tmp_path: Path, monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_MODEL": "model",
            "PI_BASE_URL": "https://${RABBIT_TEST_MISSING}/v1",
            "PI_API_KEY": "${RABBIT_TEST_MISSING}",
            "PI_PROVIDER_API": "openai-completions",
        },
    }]
    monkeypatch.delenv("RABBIT_TEST_MISSING", raising=False)
    config_path = tmp_path / "dispatch.yaml"
    config_path.write_text(yaml.safe_dump(payload), encoding="utf-8")

    with pytest.raises(ValidationError) as error:
        DispatchConfig.load(config_path)

    message = str(error.value)
    assert "PI_BASE_URL" in message
    assert "PI_API_KEY" in message
    assert "${RABBIT_TEST_MISSING}" not in message


def test_local_pi_byok_rejects_any_unexpanded_placeholder_spelling() -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "local-pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_MODEL": "model",
            "PI_BASE_URL": "https://${missing_lowercase}/v1",
            "PI_API_KEY": "secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    }]

    with pytest.raises(ValidationError) as error:
        DispatchConfig.model_validate(payload)

    message = str(error.value)
    assert "PI_BASE_URL" in message
    assert "missing_lowercase" not in message
    assert "secret" not in message


def test_local_workspace_root_is_optional_and_defaults_null() -> None:
    payload = _local_payload()
    payload["local"] = {"completed_action": "remove"}
    config = DispatchConfig.model_validate(payload)

    assert config.local is not None
    assert config.local.workspace_root is None
    assert config.local.completed_action == "remove"


def test_container_execution_requires_container_block() -> None:
    payload = make_config().model_dump()
    payload["container"] = None

    with pytest.raises(ValidationError, match="container config is required"):
        DispatchConfig.model_validate(payload)


def test_container_execution_still_requires_worker_env() -> None:
    payload = _local_payload()
    payload["runtime"]["execution"] = "container"
    payload["runtime"]["worker_healthcheck"] = "startup_only"
    payload["container"] = {"image": "img", "network_mode": "host", "completed_action": "stop"}

    with pytest.raises(ValidationError, match="missing env keys"):
        DispatchConfig.model_validate(payload)


def test_shipped_local_example_config_is_valid() -> None:
    config = DispatchConfig.load(REPO_ROOT / "dispatch.local.example.yaml")

    assert config.runtime.execution == "local"
    assert config.container is None
    assert config.local is not None
    assert config.local.completed_action == "keep"


# --------------------------------------------------------------------------- startup CLI check


def _bare_loop(config: DispatchConfig) -> loop_module.DispatcherLoop:
    loop = loop_module.DispatcherLoop.__new__(loop_module.DispatcherLoop)
    loop.config = config
    return loop


def test_local_cli_check_passes_when_cli_present() -> None:
    payload = _local_payload()
    payload["workers"] = [{"name": "m", "type": "mock", "task_types": ["decide", "execute"], "max_running": 1, "priority": 0}]
    config = DispatchConfig.model_validate(payload)

    _bare_loop(config)._run_local_binary_check()  # mock -> python3 --help runs; must not raise


def test_local_cli_check_exits_when_no_cli_installed(monkeypatch) -> None:
    monkeypatch.setattr(shutil, "which", lambda _binary, **_kwargs: None)
    config = DispatchConfig.model_validate(_local_payload())

    with pytest.raises(RuntimeError, match="none of the configured worker CLIs"):
        _bare_loop(config)._run_local_binary_check()


def test_local_pi_startup_probes_full_configured_command(monkeypatch, tmp_path) -> None:
    entry_point = tmp_path / "pi-cli.js"
    entry_point.write_text("// test entry point\n", encoding="utf-8")
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CLI_COMMAND_JSON": json.dumps(["node-test", str(entry_point)]),
            "PROBE_SENTINEL": "effective-worker-environment",
        },
    }]
    config = DispatchConfig.model_validate(payload)
    calls: list[tuple[list[str], dict]] = []
    monkeypatch.setattr(shutil, "which", lambda _binary, **_kwargs: "/usr/bin/node-test")

    class ProbeProcess:
        def __init__(self, command, *, cwd, env, **_kwargs):
            calls.append((command, {"cwd": cwd, "env": env}))

        def start(self):
            pass

        def communicate(self, *, timeout):
            assert timeout == 30
            return SimpleNamespace(returncode=0, timed_out=False, cancelled=False)

        def transient_state_cleanup_safe(self):
            return True

        def kill(self):
            pass

    monkeypatch.setattr(loop_module, "LocalProcess", ProbeProcess)
    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_startup_probe_requires_attempt_state",
        staticmethod(lambda: False),
    )
    monkeypatch.setattr(
        PiDriver,
        "prepare_process_state",
        lambda *_args: (_ for _ in ()).throw(
            AssertionError("POSIX startup probe must not stage provider credentials")
        ),
    )

    _bare_loop(config)._run_local_binary_check()

    assert calls[0][0] == ["/usr/bin/node-test", str(entry_point.resolve()), "--help"]
    assert calls[0][1]["env"]["PROBE_SENTINEL"] == "effective-worker-environment"
    assert calls[0][1]["cwd"] != os.getcwd()
    assert get_driver("pi", "local").local_command(config.workers[0])[:2] == [
        "/usr/bin/node-test", str(entry_point.resolve()),
    ]


def test_local_pi_startup_rejects_workspace_relative_prefix_paths(
    monkeypatch, tmp_path,
) -> None:
    directory_entry = tmp_path / "pi-package"
    directory_entry.mkdir()
    missing_entry = tmp_path / "missing-pi.js"
    monkeypatch.setattr(
        shutil,
        "which",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            AssertionError("relative prefix must fail before resolution")
        ),
    )

    assert loop_module.DispatcherLoop._probe_local_cli(
        ("node", "relative/pi-cli.js"),
        cwd="/tmp/project",
        env={"PATH": "/usr/bin:/bin"},
    ) == (None, False, True)
    assert loop_module.DispatcherLoop._probe_local_cli(
        ("node", str(missing_entry)),
        cwd="/tmp/project",
        env={"PATH": "/usr/bin:/bin"},
    ) == (None, False, True)
    assert loop_module.DispatcherLoop._probe_local_cli(
        ("node", str(directory_entry)),
        cwd="/tmp/project",
        env={"PATH": "/usr/bin:/bin"},
    ) == (None, False, True)
    assert loop_module.DispatcherLoop._probe_local_cli(
        ("python", "-m", "pi_cli"),
        cwd="/tmp/project",
        env={"PATH": "/usr/bin:/bin"},
    ) == (None, False, True)
    assert loop_module.DispatcherLoop._probe_local_cli(
        ("python", "workspace_module"),
        cwd="/tmp/project",
        env={"PATH": "/usr/bin:/bin"},
    ) == (None, False, True)
    assert loop_module.DispatcherLoop._probe_local_cli(
        "pi",
        cwd="/tmp/project",
        env={"PATH": "relative-bin:/usr/bin"},
    ) == (None, False, True)


def test_local_pi_startup_uses_attempt_environment_and_cleans_it(monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-test"},
    }]
    config = DispatchConfig.model_validate(payload)
    cleaned: list[bool] = []
    seen_env: list[dict[str, str]] = []

    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_startup_probe_requires_attempt_state",
        staticmethod(lambda: True),
    )
    monkeypatch.setattr(
        PiDriver,
        "prepare_process_state",
        lambda _self, _worker: WorkerProcessState(
            env={"PI_CODING_AGENT_DIR": "/private/attempt"},
            cleanup_callback=lambda: cleaned.append(True),
        ),
    )

    def probe(_prefix, **kwargs):
        seen_env.append(kwargs["env"])
        return ("/resolved/pi-test",), True, True

    monkeypatch.setattr(
        loop_module.DispatcherLoop, "_probe_local_cli", staticmethod(probe),
    )

    _bare_loop(config)._run_local_binary_check()

    assert seen_env[0]["PI_CODING_AGENT_DIR"] == "/private/attempt"
    assert cleaned == [True]


def test_local_pi_startup_preserves_credentials_when_process_tree_is_unconfirmed(
    monkeypatch,
) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-test"},
    }]
    cleaned: list[bool] = []
    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_startup_probe_requires_attempt_state",
        staticmethod(lambda: True),
    )
    monkeypatch.setattr(
        PiDriver,
        "prepare_process_state",
        lambda _self, _worker: WorkerProcessState(
            env={"PI_CODING_AGENT_DIR": "/private/attempt"},
            cleanup_callback=lambda: cleaned.append(True),
        ),
    )
    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_probe_local_cli",
        staticmethod(lambda *_args, **_kwargs: (("/resolved/pi-test",), True, False)),
    )

    with pytest.raises(RuntimeError, match="process-tree cleanup unconfirmed"):
        _bare_loop(DispatchConfig.model_validate(payload))._run_local_binary_check()

    assert cleaned == []


def test_live_local_worker_edit_reprobes_changed_signature(monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-test", "PI_MODEL_CONTEXT_WINDOW": "100000"},
    }]
    config = DispatchConfig.model_validate(payload)
    loop = _bare_loop(config)
    loop._config_lock = threading.RLock()
    loop._local_ready_sdk = False
    loop._local_ready_probe_prefixes = {("pi-test",)}
    loop._local_ready_worker_signatures = {loop._local_probe_signature(config.workers[0])}
    loop.local_startup_unready_workers = set()
    changed_worker = config.workers[0].model_copy(
        update={
            "env": config.workers[0].env
            | {"PI_MODEL_CONTEXT_WINDOW": "200000"},
        },
    )
    changed = config.model_copy(update={"workers": [changed_worker]})
    probes = []

    def reprobe():
        probes.append(changed_worker.env["PI_MODEL_CONTEXT_WINDOW"])
        loop._local_ready_worker_signatures = {
            loop._local_probe_signature(changed_worker),
        }
        loop.local_startup_unready_workers = set()

    monkeypatch.setattr(loop, "_run_local_binary_check", reprobe)

    loop.apply_config(changed)

    assert probes == ["200000"]
    assert loop.local_startup_unready_workers == set()


def test_worker_selection_waits_for_changed_cli_reprobe(monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-old"},
    }]
    loop = _bare_loop(DispatchConfig.model_validate(payload))
    loop._config_lock = threading.RLock()
    loop.futures = {}
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    loop.local_startup_unready_workers = set()
    changed_worker = loop.config.workers[0].model_copy(
        update={"env": {"PI_CLI": "pi-new"}},
    )
    changed = loop.config.model_copy(update={"workers": [changed_worker]})
    probe_started = threading.Event()
    release_probe = threading.Event()
    selection_done = threading.Event()
    selected = []

    def reprobe():
        probe_started.set()
        assert release_probe.wait(timeout=2)
        loop.local_startup_unready_workers = {"pi"}

    monkeypatch.setattr(loop, "_run_local_binary_check", reprobe)
    apply_thread = threading.Thread(target=lambda: loop.apply_config(changed))
    apply_thread.start()
    assert probe_started.wait(timeout=2)

    def select():
        selected.append(loop._select_worker("project", "execute"))
        selection_done.set()

    selection_thread = threading.Thread(target=select)
    selection_thread.start()
    assert not selection_done.wait(timeout=0.05)
    release_probe.set()
    apply_thread.join(timeout=2)
    selection_thread.join(timeout=2)

    assert selected[0].worker is None
    assert selected[0].blocked_unhealthy == ["pi(startup)"]


def test_enabling_identical_disabled_pi_worker_requires_its_own_probe(monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [
        {
            "name": "pi-enabled-readiness",
            "type": "pi",
            "enabled": True,
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {"PI_CLI": "pi-shared-readiness"},
        },
        {
            "name": "pi-disabled-readiness",
            "type": "pi",
            "enabled": False,
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 1,
            "env": {"PI_CLI": "pi-shared-readiness"},
        },
    ]
    config = DispatchConfig.model_validate(payload)
    loop = _bare_loop(config)
    loop._config_lock = threading.RLock()
    probes = []

    def probe(prefix, **_kwargs):
        probes.append(prefix)
        return ("/trusted/pi-shared-readiness",), True, True

    monkeypatch.setattr(
        loop_module.DispatcherLoop, "_probe_local_cli", staticmethod(probe),
    )
    loop._run_local_binary_check()
    driver = get_driver("pi", "local")

    assert driver.resolved_local_command(config.workers[0]) == (
        "/trusted/pi-shared-readiness",
    )
    assert driver.resolved_local_command(config.workers[1]) is None

    enabled_second = config.workers[1].model_copy(update={"enabled": True})
    loop.apply_config(config.model_copy(update={"workers": [config.workers[0], enabled_second]}))

    assert probes == [
        "pi-shared-readiness",
        "pi-shared-readiness",
        "pi-shared-readiness",
    ]
    assert driver.resolved_local_command(enabled_second) == (
        "/trusted/pi-shared-readiness",
    )
    assert loop.local_startup_unready_workers == set()

    disabled_again = enabled_second.model_copy(update={"enabled": False})
    loop.apply_config(config.model_copy(update={"workers": [config.workers[0], disabled_again]}))
    assert loop._local_probe_signature(disabled_again) not in loop._local_ready_worker_signatures
    loop.apply_config(config.model_copy(update={"workers": [config.workers[0], enabled_second]}))
    assert probes[-2:] == ["pi-shared-readiness", "pi-shared-readiness"]


@pytest.mark.skipif(os.name == "nt", reason="symlink repoint regression is POSIX-only")
def test_reenabled_pi_worker_publishes_new_canonical_entry_point(tmp_path) -> None:
    old_entry = tmp_path / "pi-old.py"
    new_entry = tmp_path / "pi-new.py"
    configured_entry = tmp_path / "pi-current.py"
    old_entry.write_text("raise SystemExit(0)\n", encoding="utf-8")
    new_entry.write_text("raise SystemExit(0)\n", encoding="utf-8")
    configured_entry.symlink_to(old_entry)
    payload = _local_payload()
    payload["workers"] = [
        {
            "name": "pi-repointed-entry",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_CLI_COMMAND_JSON": json.dumps(
                    [sys.executable, str(configured_entry)]
                ),
            },
        },
        {
            "name": "mock-fallback",
            "type": "mock",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 1,
        },
    ]
    config = DispatchConfig.model_validate(payload)
    worker = config.workers[0]
    loop = _bare_loop(config)
    loop._config_lock = threading.RLock()
    loop._run_local_binary_check()
    admitted_before_disable = loop._frozen_local_pi_command(worker)
    assert admitted_before_disable[1] == str(old_entry.resolve())

    disabled_worker = worker.model_copy(update={"enabled": False})
    loop.apply_config(config.model_copy(
        update={"workers": [disabled_worker, config.workers[1]]},
    ))
    configured_entry.unlink()
    old_entry.unlink()
    configured_entry.symlink_to(new_entry)
    loop.apply_config(config)

    admitted_after_reprobe = loop._frozen_local_pi_command(worker)
    assert admitted_before_disable[1].endswith("pi-old.py")
    assert admitted_after_reprobe[1] == str(new_entry.resolve())


def test_admitted_pi_command_stays_frozen_during_blocked_reprobe(monkeypatch) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi-frozen-reprobe",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-frozen-reprobe"},
    }]
    config = DispatchConfig.model_validate(payload)
    worker = config.workers[0]
    loop = _bare_loop(config)
    loop._config_lock = threading.RLock()
    loop.local_startup_unready_workers = set()
    driver = get_driver("pi", "local")
    prefix = driver.local_probe_prefix(worker)
    driver.bind_local_probe_resolution(
        worker, prefix, ("/trusted/pi-before-reprobe",),
    )
    loop._local_ready_worker_signatures = {loop._local_probe_signature(worker)}
    loop._local_ready_probe_prefixes = {prefix}
    loop._local_ready_sdk = False
    admitted_command = loop._frozen_local_pi_command(worker)
    started = threading.Event()
    release = threading.Event()

    def blocked_probe(_prefix, **_kwargs):
        started.set()
        assert release.wait(timeout=2)
        return ("/trusted/pi-after-reprobe",), True, True

    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_probe_local_cli",
        staticmethod(blocked_probe),
    )
    reprobe = threading.Thread(target=loop._run_local_binary_check)
    reprobe.start()
    assert started.wait(timeout=2)

    frozen_driver = driver.with_frozen_local_command(admitted_command)
    argv = frozen_driver.build_execute(worker, "PROMPT", None).argv
    assert argv[0] == "/trusted/pi-before-reprobe"

    release.set()
    reprobe.join(timeout=2)
    assert not reprobe.is_alive()
    assert driver.resolved_local_command(worker) == (
        "/trusted/pi-after-reprobe",
    )
    assert frozen_driver.build_execute(worker, "PROMPT", None).argv[0] == (
        "/trusted/pi-before-reprobe"
    )
    assert driver.with_frozen_local_command(
        loop._frozen_local_pi_command(worker)
    ).build_execute(worker, "PROMPT", None).argv[0] == "/trusted/pi-after-reprobe"


def test_initial_probe_and_live_reprobe_publish_readiness_under_one_lock() -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI": "pi-old"},
    }]
    loop = _bare_loop(DispatchConfig.model_validate(payload))
    loop._config_lock = threading.RLock()
    loop._local_ready_sdk = False
    loop._local_ready_probe_prefixes = set()
    loop._local_ready_worker_signatures = set()
    loop.local_startup_unready_workers = {"pi"}
    changed_worker = loop.config.workers[0].model_copy(
        update={"env": {"PI_CLI": "pi-new"}},
    )
    changed = loop.config.model_copy(update={"workers": [changed_worker]})
    first_started = threading.Event()
    release_first = threading.Event()
    calls = []

    def probe_with_stable_config():
        calls.append(loop.config.workers[0].env["PI_CLI"])
        if len(calls) == 1:
            first_started.set()
            assert release_first.wait(timeout=2)
            loop._local_ready_worker_signatures = {
                loop._local_probe_signature(loop.config.workers[0]),
            }
            loop.local_startup_unready_workers = set()
        else:
            loop._local_ready_worker_signatures = set()
            loop.local_startup_unready_workers = {"pi"}

    loop._run_local_binary_check_with_stable_config = probe_with_stable_config
    initial = threading.Thread(target=loop._run_local_binary_check)
    initial.start()
    assert first_started.wait(timeout=2)
    update = threading.Thread(target=lambda: loop.apply_config(changed))
    update.start()
    assert loop.config.workers[0].env["PI_CLI"] == "pi-old"
    release_first.set()
    initial.join(timeout=2)
    update.join(timeout=2)

    assert calls == ["pi-old", "pi-new"]
    assert loop.local_startup_unready_workers == {"pi"}


def test_local_pi_help_failure_is_not_startup_ready(monkeypatch, tmp_path) -> None:
    entry_point = tmp_path / "pi-cli.js"
    entry_point.write_text("// test entry point\n", encoding="utf-8")
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI_COMMAND_JSON": json.dumps(["node-test", str(entry_point)])},
    }]
    config = DispatchConfig.model_validate(payload)
    monkeypatch.setattr(shutil, "which", lambda _binary, **_kwargs: "/usr/bin/node-test")
    class FailedProbeProcess:
        def __init__(self, *_args, **_kwargs):
            pass

        def start(self):
            pass

        def communicate(self, *, timeout):
            return SimpleNamespace(returncode=1, timed_out=False, cancelled=False)

        def transient_state_cleanup_safe(self):
            return True

        def kill(self):
            pass

    monkeypatch.setattr(loop_module, "LocalProcess", FailedProbeProcess)

    with pytest.raises(RuntimeError, match="none of the configured worker CLIs"):
        _bare_loop(config)._run_local_binary_check()


def test_local_startup_veto_excludes_only_failed_worker(monkeypatch, tmp_path) -> None:
    bad_entry = tmp_path / "bad-pi-cli.js"
    good_entry = tmp_path / "good-pi-cli.js"
    bad_entry.write_text("// bad test entry point\n", encoding="utf-8")
    good_entry.write_text("// good test entry point\n", encoding="utf-8")
    payload = _local_payload()
    payload["workers"] = [
        {
            "name": "bad-pi",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 10,
            "env": {"PI_CLI_COMMAND_JSON": json.dumps(["node-test", str(bad_entry)])},
        },
        {
            "name": "good-pi",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {"PI_CLI_COMMAND_JSON": json.dumps(["node-test", str(good_entry)])},
        },
    ]
    loop = _bare_loop(DispatchConfig.model_validate(payload))
    loop.futures = {}
    loop.worker_unhealthy_until = {}
    loop.worker_rejected_until = {}
    loop.worker_failed_until = {}
    monkeypatch.setattr(shutil, "which", lambda _binary, **_kwargs: "/usr/bin/node-test")

    class SelectiveProbeProcess:
        def __init__(self, command, **_kwargs):
            self.command = command

        def start(self):
            pass

        def communicate(self, *, timeout):
            return SimpleNamespace(
                returncode=0 if str(good_entry.resolve()) in self.command else 1,
                timed_out=False,
                cancelled=False,
            )

        def transient_state_cleanup_safe(self):
            return True

        def kill(self):
            pass

    monkeypatch.setattr(loop_module, "LocalProcess", SelectiveProbeProcess)

    loop._run_local_binary_check()
    selection = loop._select_worker("project", "execute")

    assert selection.worker is not None
    assert selection.worker.name == "good-pi"
    assert any(item.startswith("bad-pi") for item in selection.blocked_unhealthy)


def _local_sdk_config() -> DispatchConfig:
    payload = _local_payload()
    payload["workers"] = [
        {
            "name": "mock-decide", "type": "mock", "task_types": ["decide"],
            "max_running": 1, "priority": 0,
        },
        {
            "name": "pi-sdk", "type": "pi", "pi_execute_backend": "sdk",
            "task_types": ["execute"], "max_running": 1, "priority": 0,
            "env": {"PI_PROVIDER": "anthropic", "PI_MODEL": "model", "PI_API_KEY": "secret"},
        },
    ]
    return DispatchConfig.model_validate(payload)


def test_local_sdk_startup_uses_shared_adapter_preflight(monkeypatch) -> None:
    monkeypatch.setattr(
        startup_healthcheck, "default_adapter_argv",
        lambda: ("/usr/bin/node", "/app/adapter.mjs"),
    )
    monkeypatch.setattr(
        loop_module.DispatcherLoop, "_probe_local_cli",
        staticmethod(lambda _binary, **_kwargs: (("/usr/bin/python3",), True, True)),
    )

    _bare_loop(_local_sdk_config())._run_local_binary_check()


def test_local_sdk_startup_fails_when_adapter_preflight_is_unavailable(monkeypatch) -> None:
    def unavailable():
        raise PiSdkBridgeError("node_unavailable")

    monkeypatch.setattr(startup_healthcheck, "default_adapter_argv", unavailable)
    monkeypatch.setattr(shutil, "which", lambda _binary, **_kwargs: None)

    with pytest.raises(RuntimeError, match="node_unavailable"):
        _bare_loop(_local_sdk_config())._run_local_binary_check()


def test_local_startup_deduplicates_sdk_preflight_and_skips_disabled(
    monkeypatch, caplog,
) -> None:
    config = _local_sdk_config()
    config.workers[0] = WorkerConfig.model_validate({
        "name": "pi-cli-decide", "type": "pi", "task_types": ["decide"],
        "max_running": 1, "priority": 0, "env": {"PI_CLI": "/opt/pi-cli"},
    })
    sdk = config.workers[1]
    config.workers.extend([
        sdk.model_copy(update={"name": "pi-sdk-2"}),
        sdk.model_copy(update={"name": "pi-sdk-disabled", "enabled": False}),
    ])
    sdk_calls = 0
    cli_calls = []

    def adapter_argv():
        nonlocal sdk_calls
        sdk_calls += 1
        return "/usr/bin/node", "/app/adapter.mjs"

    def probe(binary, **_kwargs):
        cli_calls.append(binary)
        return (binary,), True, True

    monkeypatch.setattr(startup_healthcheck, "default_adapter_argv", adapter_argv)
    monkeypatch.setattr(loop_module.DispatcherLoop, "_probe_local_cli", staticmethod(probe))

    with caplog.at_level(logging.INFO):
        _bare_loop(config)._run_local_binary_check()

    report = "\n".join(record.getMessage() for record in caplog.records)
    assert sdk_calls == 1
    assert cli_calls == ["/opt/pi-cli"]
    assert "pi-sdk" in report and "pi-sdk-2" in report
    assert "pi-sdk-disabled" not in report
    assert "/opt/pi-cli" in report


@pytest.mark.parametrize(
    "mutation", [
        "env_mapping", "missing_key", "blank_key", "sdk_cli_command",
        "pi_cli_type", "nul_api_key", "surrogate_env",
    ],
)
def test_local_startup_quarantines_mutated_sdk_worker_and_probes_healthy_peer(
    monkeypatch,
    mutation: str,
) -> None:
    config = _local_sdk_config()
    healthy = config.workers[1].model_copy(
        update={"name": "healthy-sdk", "env": dict(config.workers[1].env)},
    )
    malformed = healthy.model_copy(update={"name": "malformed-sdk"})
    if mutation == "env_mapping":
        malformed.env = None
    elif mutation == "missing_key":
        malformed.env = {
            key: value for key, value in malformed.env.items() if key != "PI_API_KEY"
        }
    elif mutation == "blank_key":
        malformed.env = {**malformed.env, "PI_API_KEY": " \t "}
    elif mutation == "sdk_cli_command":
        malformed.env = {**malformed.env, "PI_CLI_COMMAND_JSON": '["pi"]'}
    elif mutation == "pi_cli_type":
        malformed.env = {**malformed.env, "PI_CLI": 1}
    elif mutation == "nul_api_key":
        malformed.env = {**malformed.env, "PI_API_KEY": "secret\x00suffix"}
    else:
        malformed.env = {**malformed.env, "HOME": "invalid\ud800home"}
    config.workers = [config.workers[0], malformed, healthy]
    sdk_calls = 0

    def adapter_argv():
        nonlocal sdk_calls
        sdk_calls += 1
        return "/usr/bin/node", "/app/adapter.mjs"

    monkeypatch.setattr(startup_healthcheck, "default_adapter_argv", adapter_argv)
    monkeypatch.setattr(
        loop_module.DispatcherLoop,
        "_probe_local_cli",
        staticmethod(lambda binary, **_kwargs: ((binary,), True, True)),
    )
    loop = _bare_loop(config)

    loop._run_local_binary_check()

    assert sdk_calls == 1
    assert loop.local_startup_unready_workers == {"malformed-sdk"}
    assert loop._local_ready_sdk is True
    assert loop._local_ready_worker_signatures == {
        loop._local_probe_signature(healthy),
        loop._local_probe_signature(config.workers[0]),
    }


# --------------------------------------------------------------------------- drivers


def _bare_worker(worker_type: str) -> WorkerConfig:
    return WorkerConfig.model_validate(
        {"name": worker_type, "type": worker_type, "task_types": ["execute"], "max_running": 1, "priority": 0}
    )


@pytest.mark.parametrize(
    ("provider", "thinking"),
    [
        pytest.param("ica-se-opensource", "max", id="ica-max"),
        pytest.param("another-provider", "off", id="other-off"),
    ],
)
def test_pi_local_argv_overflow_uses_retained_jsonl_for_metrics_and_response(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    thinking: str,
) -> None:
    emitter = tmp_path / "pi-jsonl-emitter.py"
    emitter.write_text(
        """
import json

print(json.dumps({"type": "session", "id": "fixture-session"}))
noise = json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "thinking_delta", "delta": "x" * 64}})
for _ in range(900):
    print(noise)
answer = json.dumps({"accepted": True, "data": {}}, separators=(",", ":"))
print(json.dumps({
    "type": "message_end",
    "message": {
        "role": "assistant",
        "stopReason": "stop",
        "usage": {"input": 101, "output": 17, "cacheRead": 5, "cacheWrite": 0},
        "content": [{"type": "text", "text": answer}],
    },
}))
for _ in range(900):
    print(noise)
""".lstrip(),
        encoding="utf-8",
    )
    prefix = (
        sys.executable, str(emitter), "--provider", provider, "--thinking", thinking,
    )
    worker = WorkerConfig.model_validate({
        "name": "pi-overflow",
        "type": "pi",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CODING_AGENT_DIR": str(tmp_path / "pi-agent")},
    })
    driver = PiDriver(local=True, frozen_local_command=prefix)
    argv = driver._local_argv(worker, "fixture prompt", None, tools="read")
    assert argv[:6] == [*prefix]

    observed_metrics: list[tuple[str, dict]] = []
    parse_metrics = common.pi_run_metrics

    def record_metrics(stdout: str) -> dict:
        metrics = parse_metrics(stdout)
        observed_metrics.append((stdout, metrics))
        return metrics

    monkeypatch.setattr(common, "pi_run_metrics", record_metrics)
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "workspaces")))
    result = common.run_worker_process(
        backend,
        backend.ensure_running("p1"),
        worker,
        argv,
        phase="decide",
        timeout_seconds=10,
        driver=driver,
    )

    assert result.returncode == 0
    assert result.stdout_truncated
    assert parse_metrics(result.stdout)["assistant_turns"] == 0
    assert observed_metrics == [(result.retained_response_stdout, {
        "assistant_turns": 1,
        "tools": {},
        "errors": {},
        "stop_reasons": {"stop": 1},
        "token_usage": {"input": 101, "output": 17, "cacheRead": 5, "cacheWrite": 0},
    })]
    assert json.loads(
        driver.extract_response_text(result.stdout_for_response(), result.stderr)
    ) == {"accepted": True, "data": {}}


def test_codex_local_driver_omits_provider_injection() -> None:
    worker = _bare_worker("codex")
    argv = CodexDriver(local=True).build_execute(worker, "PROMPT", None).argv

    assert argv == ["codex", "exec", "--dangerously-bypass-approvals-and-sandbox", "--", "PROMPT"]
    assert not any("model_providers" in part for part in argv)
    assert "--model" not in argv

    conclude = CodexDriver(local=True).build_conclude(worker, "PROMPT", "sess-1")
    assert conclude[:4] == ["codex", "exec", "resume", "sess-1"]
    assert conclude[-2:] == ["--", "PROMPT"]
    assert not any("model_providers" in part for part in conclude)


@pytest.mark.parametrize(
    "command",
    [
        '["python", "-m", "pi_cli"]',
        '["python", "workspace_module"]',
    ],
)
def test_pi_command_json_rejects_workspace_dependent_entry_points(command) -> None:
    payload = _local_payload()
    payload["workers"] = [{
        "name": "pi-local",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {"PI_CLI_COMMAND_JSON": command},
    }]

    with pytest.raises(ValidationError, match="PI_CLI_COMMAND_JSON"):
        DispatchConfig.model_validate(payload)


def test_pi_command_json_is_normalized_into_recovery_identity() -> None:
    base = {
        "name": "pi-local",
        "type": "pi",
        "task_types": ["decide", "execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_MODEL": "model",
            "PI_BASE_URL": "https://provider.invalid",
            "PI_API_KEY": "key",
            "PI_PROVIDER_API": "openai-completions",
        },
    }
    first = WorkerConfig.model_validate({
        **base,
        "env": {**base["env"], "PI_CLI_COMMAND_JSON": '["/opt/node", "/opt/pi.js"]'},
    })
    equivalent = WorkerConfig.model_validate({
        **base,
        "env": {
            **base["env"],
            "PI_CLI": "ignored.exe",
            "PI_CLI_COMMAND_JSON": '[ "/opt/node" , "/opt/pi.js" ]',
        },
    })
    changed = WorkerConfig.model_validate({
        **base,
        "env": {**base["env"], "PI_CLI_COMMAND_JSON": '["/other/node", "/opt/pi.js"]'},
    })

    assert worker_identity(first) == worker_identity(equivalent)
    assert worker_identity(first) != worker_identity(changed)

    with pytest.raises(ValidationError, match="does not support PI_CLI_COMMAND_JSON"):
        WorkerConfig.model_validate({
            "name": "pi-sdk",
            "type": "pi",
            "task_types": ["execute"],
            "max_running": 1,
            "priority": 0,
            "pi_execute_backend": "sdk",
            "env": {
                "PI_PROVIDER": "openai",
                "PI_MODEL": "model",
                "PI_API_KEY": "key",
                "PI_CLI_COMMAND_JSON": '["/opt/node", "/opt/pi.js"]',
            },
        })


def test_pi_local_driver_omits_models_json_and_provider() -> None:
    worker = _bare_worker("pi")
    argv = PiDriver(local=True).build_execute(worker, "PROMPT", None).argv

    assert argv[0] == "pi"
    assert "--provider" not in argv
    assert "--model" not in argv
    assert argv[-2:] == ["-p", "PROMPT"]


def test_local_pi_prompt_is_staged_outside_windows_command_line(tmp_path: Path) -> None:
    private_root = tmp_path / "protected-private"
    backend = LocalBackend(LocalConfig(
        workspace_root=str(tmp_path / "workspaces"),
        private_root=str(private_root),
    ))
    worker = _bare_worker("pi")
    prompt = "한글 Windows prompt & value\n" * 4_000

    with common.stage_worker_prompt(backend, worker, prompt) as prompt_reference:
        prompt_path = Path(prompt_reference[1:])
        argv = PiDriver(local=True).build_execute(worker, prompt_reference, None).argv
        assert prompt_reference.startswith("@")
        assert prompt_path.is_relative_to(private_root)
        assert prompt_path.read_text(encoding="utf-8") == prompt
        assert prompt not in argv
        assert argv[-2:] == ["-p", prompt_reference]
        assert len(" ".join(argv)) < 4_096

    assert not prompt_path.exists()
    assert not prompt_path.parent.exists()


def test_pi_local_driver_honors_explicit_cli_and_writes_provider_config(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(PiDriver, "_agent_dir", staticmethod(lambda _worker: str(tmp_path / "agent")))
    worker = WorkerConfig.model_validate(
        {
            "name": "pi-custom",
            "type": "pi",
            "task_types": ["decide", "execute"],
            "max_running": 1,
            "priority": 0,
            "env": {
                "PI_CLI": "/real/pi",
                "PI_MODEL": "model",
                "PI_BASE_URL": "http://api",
                "PI_API_KEY": "top-secret",
                "PI_PROVIDER_API": "openai-completions",
            },
        }
    )

    driver = PiDriver(local=True)
    argv = driver.build_decide(worker, "PROMPT", None).argv

    assert driver.local_binary(worker) == "/real/pi"
    assert "/real/pi" in argv
    assert "top-secret" not in " ".join(argv)
    assert not (tmp_path / "agent" / "models.json").exists()
    process_state = driver.prepare_process_state(worker)
    attempt_dir = Path(process_state.env["PI_CODING_AGENT_DIR"])
    assert attempt_dir.parent == tmp_path / "agent" / "attempts"
    assert "top-secret" in (attempt_dir / "models.json").read_text()
    assert argv[argv.index("--tools") + 1] == "read"
    assert (attempt_dir / "models.json").stat().st_mode & 0o777 == 0o600
    assert attempt_dir.stat().st_mode & 0o777 == 0o700

    execute_argv = driver.build_execute(worker, "PROMPT", None).argv
    assert execute_argv[execute_argv.index("--tools") + 1] == "read,write,edit,bash,grep,find,ls"


def test_custom_pi_credentials_are_removed_when_admission_fails_before_spawn(
    tmp_path: Path,
) -> None:
    agent_dir = tmp_path / "private-agent"
    worker = WorkerConfig.model_validate({
        "name": "pi-custom",
        "type": "pi",
        "task_types": ["decide"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CODING_AGENT_DIR": str(agent_dir),
            "PI_MODEL": "model",
            "PI_BASE_URL": "http://api",
            "PI_API_KEY": "top-secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    })
    driver = PiDriver(local=True)
    argv = driver.build_decide(worker, "PROMPT", None).argv
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "workspaces")))
    workdir = backend.ensure_running("p1")
    assert not (agent_dir / "models.json").exists()

    with pytest.raises(common.WorkerProcessAdmissionError):
        common.run_worker_process(
            backend,
            workdir,
            worker,
            argv,
            phase="decide",
            timeout_seconds=30,
            pre_start_admission=lambda: False,
            driver=driver,
        )

    assert list(agent_dir.rglob("models.json")) == []


def test_custom_pi_uses_new_attempt_path_after_unconfirmed_cleanup(
    tmp_path: Path,
) -> None:
    agent_dir = tmp_path / "private-agent"
    worker = WorkerConfig.model_validate({
        "name": "pi-custom",
        "type": "pi",
        "task_types": ["execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CODING_AGENT_DIR": str(agent_dir),
            "PI_MODEL": "model",
            "PI_BASE_URL": "http://api",
            "PI_API_KEY": "top-secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    })
    driver = PiDriver(local=True)

    first_state = driver.prepare_process_state(worker)
    first_dir = Path(first_state.env["PI_CODING_AGENT_DIR"])
    first_bytes = (first_dir / "models.json").read_bytes()
    # No cleanup call: the prior process tree was not confirmed empty.
    second_state = driver.prepare_process_state(worker)
    second_dir = Path(second_state.env["PI_CODING_AGENT_DIR"])

    assert second_dir != first_dir
    assert (first_dir / "models.json").read_bytes() == first_bytes
    assert (second_dir / "models.json").read_bytes() == first_bytes
    second_state.cleanup()
    assert (first_dir / "models.json").read_bytes() == first_bytes
    assert not second_dir.exists()


def test_failed_later_pi_setup_cannot_delete_retained_attempt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent_dir = tmp_path / "private-agent"
    worker = WorkerConfig.model_validate({
        "name": "pi-custom",
        "type": "pi",
        "task_types": ["execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CODING_AGENT_DIR": str(agent_dir),
            "PI_MODEL": "model",
            "PI_BASE_URL": "http://api",
            "PI_API_KEY": "top-secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    })
    driver = PiDriver(local=True)
    retained_state = driver.prepare_process_state(worker)
    retained_dir = Path(retained_state.env["PI_CODING_AGENT_DIR"])
    retained_bytes = (retained_dir / "models.json").read_bytes()

    monkeypatch.setattr(
        driver,
        "_write_custom_provider_config",
        lambda *_args: (_ for _ in ()).throw(OSError("setup failed")),
    )
    with pytest.raises(OSError, match="setup failed"):
        driver.prepare_process_state(worker)

    assert (retained_dir / "models.json").read_bytes() == retained_bytes
    assert [path for path in (agent_dir / "attempts").iterdir()] == [retained_dir]


def test_pi_attempt_cleanup_keeps_shared_parent_stable(tmp_path: Path) -> None:
    agent_dir = tmp_path / "private-agent"
    worker = WorkerConfig.model_validate({
        "name": "pi-custom",
        "type": "pi",
        "task_types": ["execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CODING_AGENT_DIR": str(agent_dir),
            "PI_MODEL": "model",
            "PI_BASE_URL": "http://api",
            "PI_API_KEY": "top-secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    })
    state = PiDriver(local=True).prepare_process_state(worker)
    attempts_root = agent_dir / "attempts"

    state.cleanup()

    assert attempts_root.is_dir()
    assert list(attempts_root.iterdir()) == []


def test_pi_attempt_acl_failure_rolls_back_exclusive_child(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cairn.dispatcher.workers.adapters import pi as pi_module

    agent_dir = tmp_path / "private-agent"
    attempts_root = agent_dir / "attempts"
    attempts_root.mkdir(parents=True)
    worker = WorkerConfig.model_validate({
        "name": "pi-custom",
        "type": "pi",
        "task_types": ["execute"],
        "max_running": 1,
        "priority": 0,
        "env": {
            "PI_CODING_AGENT_DIR": str(agent_dir),
            "PI_MODEL": "model",
            "PI_BASE_URL": "http://api",
            "PI_API_KEY": "top-secret",
            "PI_PROVIDER_API": "openai-completions",
        },
    })
    original = pi_module.restrict_private_directory

    def fail_attempt_child(path):
        candidate = Path(path)
        if candidate.parent == attempts_root:
            raise OSError("ACL setup failed")
        return original(path)

    monkeypatch.setattr(pi_module, "restrict_private_directory", fail_attempt_child)
    with pytest.raises(OSError, match="ACL setup failed"):
        PiDriver(local=True).prepare_process_state(worker)

    assert list(attempts_root.iterdir()) == []


def test_run_worker_process_rejects_invalid_cleanup_value_before_process_construction(
    tmp_path: Path,
) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    workdir = backend.ensure_running("p1")
    constructed = False

    def forbidden_build(*_args, **_kwargs):
        nonlocal constructed
        constructed = True
        raise AssertionError("process construction must not occur")

    backend.build_exec_process = forbidden_build  # type: ignore[method-assign]
    with pytest.raises(
        TypeError,
        match="cleanup_attempt must be None, LegacyCleanupAttempt, or CleanupAttempt",
    ):
        common.run_worker_process(
            backend, workdir, _bare_worker("mock"), [sys.executable, "-c", "pass"],
            phase="execute", timeout_seconds=5, cleanup_attempt=object(),
        )
    assert constructed is False


def test_run_worker_process_legacy_accounting_omits_supervision_token(
    tmp_path: Path,
) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    workdir = backend.ensure_running("p1")
    received: dict[str, object] = {}

    class Process:
        @staticmethod
        def start(_admission):
            return None

        @staticmethod
        def communicate(timeout):
            assert timeout == common.communicate_timeout(5)
            return common.ProcessResult(0, "", "")

    def build(*_args, **kwargs):
        received.update(kwargs)
        return Process()

    backend.build_exec_process = build  # type: ignore[method-assign]
    result = common.run_worker_process(
        backend, workdir, _bare_worker("mock"), [sys.executable, "-c", "pass"],
        phase="execute", timeout_seconds=5,
        cleanup_attempt=LegacyCleanupAttempt({}, 1),
    )
    assert result.returncode == 0
    assert "cleanup_attempt" not in received


def test_transient_credentials_survive_unconfirmed_post_start_failure(tmp_path: Path) -> None:
    credential_path = tmp_path / "models.json"
    credential_path.write_text("secret", encoding="utf-8")

    class Process:
        @staticmethod
        def start(_admission):
            raise RuntimeError("reader setup failed after target release")

        @staticmethod
        def transient_state_cleanup_safe():
            return False

        @staticmethod
        def kill():
            pass

        @staticmethod
        def cancel(_reason):
            pass

    class Backend:
        @staticmethod
        def build_exec_process(*_args, **_kwargs):
            return Process()

    class Driver:
        @staticmethod
        def prepare_process_state(_worker):
            return WorkerProcessState(
                env={},
                cleanup_callback=lambda: credential_path.unlink(),
            )

    with pytest.raises(RuntimeError, match="reader setup failed"):
        common.run_worker_process(
            Backend(),
            "workdir",
            _bare_worker("pi"),
            ["pi"],
            phase="execute",
            timeout_seconds=30,
            driver=Driver(),
        )

    assert credential_path.read_text(encoding="utf-8") == "secret"


def test_get_driver_selects_local_or_container_variant() -> None:
    assert get_driver("codex", "local").local is True
    assert get_driver("codex").local is False
    assert get_driver("pi", "local").local is True
    assert get_driver("claudecode", "local").local is True
    assert get_driver("claudecode").local is False
    assert get_driver("mock", "local") is get_driver("mock")


# --------------------------------------------------------------------------- end to end


def _local_config_for_worker(name: str, worker_type: str) -> DispatchConfig:
    return DispatchConfig.model_validate(
        {
            "server": "in-process",
            "runtime": {
                "execution": "local",
                "worker_healthcheck": "disabled",
                "interval": 60,
                "max_workers": 1,
                "max_running_projects": 1,
                "max_project_workers": 1,
                "healthcheck_timeout": 5,
                "prompt_group": "default",
            },
            "tasks": {
                "decide": {"timeout": 30, "max_steps": 3},
                "execute": {"timeout": 30, "conclude_timeout": 10},
            },
            "workers": [
                {"name": name, "type": worker_type, "task_types": ["decide", "execute"], "max_running": 1, "priority": 0}
            ],
        }
    )


def _install_fake_cli(tmp_path: Path, monkeypatch, name: str, body: str) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    script = bin_dir / name
    script.write_text(f"#!/bin/sh\n{body}\n")
    script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ['PATH']}")


def _run_cleanup_scheduler_sweep(
    tmp_path: Path,
    config: DispatchConfig,
    client,
    backend: LocalBackend,
    recovery_store: StepRecoveryStore,
) -> bool:
    scheduler = loop_module.DispatcherLoop.__new__(loop_module.DispatcherLoop)
    scheduler.config = config
    scheduler.client = client
    scheduler.container_manager = backend
    scheduler.step_recovery = recovery_store
    scheduler.decision_recovery = DecisionRecoveryStore(tmp_path / "decision-recovery")
    scheduler.cleanup_delivery = CleanupDeliveryStore(tmp_path / "cleanup-delivery")
    scheduler.futures = {}
    return scheduler._reconcile_linux_cleanup()


@pytest.mark.skipif(os.name != "posix", reason="shell-based CLI fixture requires POSIX")
def test_explore_runs_real_local_cli_end_to_end(tmp_path: Path, monkeypatch) -> None:
    # A fake `claude` on PATH stands in for the real CLI: the whole local path is exercised
    # for real — driver argv -> LocalBackend -> LocalProcess subprocess -> stdout parsing.
    _install_fake_cli(
        tmp_path,
        monkeypatch,
        "claude",
        "echo '{\"accepted\":true,\"data\":{\"description\":\"local fake fact\"}}'",
    )
    monkeypatch.setattr(common, "GRAPH_SNAPSHOT_ROOT", str(tmp_path / "prompts"))

    config = _local_config_for_worker("test-worker", "claudecode")
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    recovery_store = StepRecoveryStore(tmp_path / "recovery")
    step = make_step()
    project = make_project(steps=[make_step()])
    client = FakeClient(project)
    identity = make_execute_identity()
    runtime_events = []

    def record_runtime_event(
        project_id, used_identity, runtime_seq, event_type, payload,
        idempotency_key, *, single_attempt=False,
    ):
        runtime_events.append({
            "project_id": project_id,
            "identity": used_identity,
            "runtime_seq": runtime_seq,
            "type": event_type,
            "payload": copy.deepcopy(payload),
            "key": idempotency_key,
            "single_attempt": single_attempt,
        })
        return ApiResult(200)

    client.record_runtime_event = record_runtime_event  # type: ignore[method-assign]
    released_attempts = []
    if sys.platform.startswith("linux"):
        original_release_start = LinuxSupervisorHandle.release_start

        def release_start(handle):
            journal = recovery_store.load(project.project.id, step.id)
            attempts = journal["cleanup_observation"]["attempts"]
            assert len(attempts) == 1
            pending = attempts[0]
            assert pending["state"] == "pending"
            assert pending["attempt_id"] == handle.spec.attempt_id
            assert pending["owner_digest"] == handle.spec.owner_digest
            released_attempts.append((pending["attempt_id"], pending["owner_digest"]))
            return original_release_start(handle)

        monkeypatch.setattr(LinuxSupervisorHandle, "release_start", release_start)

    outcome = execute.run_execute_task(
        config,
        client,
        backend,
        project,
        "facts:\n- id: f001\n",
        step,
        config.workers[0],
        identity,
        "release-key",
        "commit-key",
        TaskCancellation(),
        recovery_store=recovery_store,
    )

    assert outcome == "success"
    assert client.concluded == [("proj_001", "s001", "test-worker", "local fake fact")]
    # Local snapshots use the protected backend root and are attempt-scoped.
    snapshot_root = tmp_path / "prompts"
    assert not snapshot_root.exists()
    assert backend.private_root == tmp_path / "work" / ".cairn-private"
    private_entries = list(backend.private_root.iterdir())
    if sys.platform.startswith("linux"):
        supervision = backend.private_root / "linux-supervision"
        assert private_entries == [supervision]
        assert not supervision.is_symlink() and supervision.is_dir()
        retained = set(supervision.iterdir())
        # A journaled supervised run must retain both exact helper evidence and
        # its durable marker; an empty directory is not acceptable proof.
        record, = supervision.glob("*.json")
        marker = record.with_suffix(".json.durable")
        assert retained == {record, marker}
        owner = cleanup_owner_digest(
            "execute", project.project.id, project.project.created_at,
            step.id, step.created_at, identity.execution_id,
            identity.project_epoch, identity.generation, "execute",
        )
        store = backend.linux_supervisor_store
        journal = recovery_store.load(project.project.id, step.id)
        attempts = journal["cleanup_observation"]["attempts"]
        assert len(released_attempts) == 1
        assert [attempt["attempt_id"] for attempt in attempts] == [record.stem]
        assert released_attempts == [(record.stem, attempts[0]["owner_digest"])]
        assert attempts[0]["owner_digest"] == str(owner)
        evidence = store.load_complete(
            record.stem,
            attempts[0]["owner_digest"],
            evidence_sha256=attempts[0]["evidence_sha256"],
        ) if store is not None else None
        assert evidence is not None
        assert attempts[0]["state"] == "complete"
        assert attempts[0]["supervisor_id"] == "linux-subreaper-v1"
        assert journal["status"] == "done" and journal["cleanup_confirmed"] is False
        assert runtime_events == [{
            "project_id": project.project.id, "identity": identity,
            "runtime_seq": 1, "type": "runtime_terminal",
            "payload": journal["runtime_event"]["payload"],
            "key": journal["runtime_terminal_key"], "single_attempt": False,
        }]

        # The first scan imports/freezes helper proof but cannot publish from
        # the same inventory snapshot.
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, client, backend, recovery_store,
        ) is True
        frozen = recovery_store.load(project.project.id, step.id)
        assert frozen["status"] == "cleanup_event_pending"
        assert frozen["cleanup_confirmed"] is False
        assert runtime_events == [runtime_events[0]]

        # A later complete scan publishes the exact frozen sequence-2 request.
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, client, backend, recovery_store,
        ) is True
        reconciled = recovery_store.load(project.project.id, step.id)
        assert reconciled["status"] == "done" and reconciled["cleanup_confirmed"] is True
        frozen_cleanup = {
            "project_id": project.project.id, "identity": identity,
            "runtime_seq": 2, "type": "cleanup_confirmed",
            "payload": frozen["cleanup_event"]["payload"],
            "key": frozen["cleanup_event_key"], "single_attempt": True,
        }
        assert reconciled["cleanup_event"] == frozen["cleanup_event"]
        assert runtime_events == [runtime_events[0], frozen_cleanup]
        assert _run_cleanup_scheduler_sweep(
            tmp_path, config, client, backend, recovery_store,
        ) is True
        assert runtime_events == [runtime_events[0], frozen_cleanup]
    else:
        assert private_entries == []
        journal = recovery_store.load(project.project.id, step.id)
        assert journal["status"] == "done" and journal["cleanup_confirmed"] is True
        assert runtime_events == [
            {
                "project_id": project.project.id, "identity": identity,
                "runtime_seq": 1, "type": "runtime_terminal",
                "payload": journal["runtime_event"]["payload"],
                "key": journal["runtime_terminal_key"], "single_attempt": False,
            },
            {
                "project_id": project.project.id, "identity": identity,
                "runtime_seq": 2, "type": "cleanup_confirmed",
                "payload": journal["cleanup_event"]["payload"],
                "key": journal["cleanup_event_key"], "single_attempt": False,
            },
        ]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="native Linux recovery")
def test_legacy_v1_cleanup_recovery_quarantines_without_native_launch(
    tmp_path: Path, monkeypatch,
) -> None:
    marker = tmp_path / "launched"
    _install_fake_cli(tmp_path, monkeypatch, "claude", f"touch {shlex.quote(str(marker))}")
    monkeypatch.setattr(common, "GRAPH_SNAPSHOT_ROOT", str(tmp_path / "prompts"))
    config = _local_config_for_worker("test-worker", "claudecode")
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    recovery_store = StepRecoveryStore(tmp_path / "recovery")
    step = make_step()
    project = make_project(steps=[step])
    identity = make_execute_identity()
    legacy = {
        "process_count": 1,
        "confirmed_count": 1,
        "confirmed_empty": True,
        "pipes_drained": True,
        "supervisor_id": "linux-subreaper-v1",
    }
    recovery_store.save({
        "project_id": project.project.id,
        "step_id": step.id,
        "status": "running",
        "instance": [project.project.created_at, step.created_at],
        "execution_id": identity.execution_id,
        "project_epoch": identity.project_epoch,
        "generation": identity.generation,
        "lease_expires_at": identity.lease_expires_at,
        "worker": config.workers[0].name,
        "worker_identity": worker_identity(config.workers[0]),
        "release_key": "release-key",
        "commit_key": "commit-key",
        "runtime_seq": 0,
        "runtime_terminal_recorded": False,
        "runtime_terminal_key": "terminal-key",
        "cleanup_confirmed": False,
        "cleanup_event_key": "cleanup-key",
        "cleanup_observation": legacy,
        "cleanup_payload": cleanup_payload(legacy),
        "session": None,
        "graph_yaml": "facts: []",
        "summary_attempts": 0,
        "commit_attempts": 0,
        "created_at": time.time(),
    })
    client = FakeClient(project)

    for _ in range(2):
        assert execute.run_execute_task(
            config, client, backend, project, "facts: []", step, config.workers[0],
            identity, "release-key", "commit-key", TaskCancellation(),
            recovery_store=recovery_store,
        ) == "needs_attention"
    saved = recovery_store.load(project.project.id, step.id)
    assert saved["reason"] == "legacy_cleanup_observation_unresolved"
    assert saved["cleanup_observation"] == legacy
    assert saved["cleanup_delivery_blocked"] is True
    assert not marker.exists()
    supervision = backend.private_root / "linux-supervision"
    assert not supervision.exists() or not list(supervision.iterdir())


def test_explore_local_cli_rejection_releases_intent(tmp_path: Path, monkeypatch) -> None:
    _install_fake_cli(
        tmp_path,
        monkeypatch,
        "claude",
        "echo '{\"accepted\":false,\"reason\":\"policy_refusal\"}'",
    )
    monkeypatch.setattr(common, "GRAPH_SNAPSHOT_ROOT", str(tmp_path / "prompts"))

    config = _local_config_for_worker("test-worker", "claudecode")
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "work")))
    recovery_store = StepRecoveryStore(tmp_path / "recovery")
    step = make_step()
    project = make_project(steps=[make_step()])
    client = FakeClient(project)

    outcome = execute.run_execute_task(
        config,
        client,
        backend,
        project,
        "facts:\n- id: f001\n",
        step,
        config.workers[0],
        make_execute_identity(),
        "release-key",
        "commit-key",
        TaskCancellation(),
        recovery_store=recovery_store,
    )

    checkpoint = recovery_store.load(project.project.id, step.id)
    assert checkpoint is not None and checkpoint["execution_id"] is not None
    assert outcome == "rejected"
    assert client.concluded == []
    assert client.released == [("proj_001", "s001", "test-worker")]
