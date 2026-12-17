from __future__ import annotations

import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import pytest
import requests
import yaml

from cairn.dispatcher.scheduler.loop import DispatcherLoop


def _unused_local_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _dispatch_config(server_url: str, workspace_root: Path, *, execute_delay: int = 0) -> dict:
    worker_env: dict[str, str] = {}
    if execute_delay:
        worker_env["MOCK_EXECUTE"] = (
            f'{{"delay":[{execute_delay},{execute_delay}],'
            '"outcomes":{"fact":"1.0"}}'
        )
    return {
        "server": server_url,
        "runtime": {
            "execution": "local",
            "max_workers": 1,
            "max_running_projects": 1,
            "max_project_workers": 1,
            "interval": 1,
            "prompt_group": "mock",
        },
        "tasks": {
            "decide": {"timeout": 30, "max_steps": 1},
            "execute": {"timeout": 60},
        },
        "local": {
            "workspace_root": str(workspace_root),
            "completed_action": "remove",
        },
        "workers": [
            {
                "name": "mock-1",
                "type": "mock",
                "enabled": True,
                "task_types": ["decide", "execute"],
                "max_running": 1,
                "priority": 0,
                "env": worker_env,
            }
        ],
    }


@pytest.fixture
def live_server(tmp_path: Path):
    port = _unused_local_port()
    server_url = f"http://127.0.0.1:{port}"
    dispatch_path = tmp_path / "dispatch.yaml"
    dispatch_path.write_text(
        yaml.safe_dump(_dispatch_config(server_url, tmp_path / "workspaces"), sort_keys=False),
        encoding="utf-8",
    )
    env = os.environ.copy()
    env.pop("CAIRN_INTERNAL_TOKEN", None)
    env["CAIRN_DISPATCH_CONFIG"] = str(dispatch_path)
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "from cairn.cli import main; main()",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--db-path",
            str(tmp_path / "rabbit.db"),
            "--no-access-log",
            "--log-level",
            "warning",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            output = process.stdout.read() if process.stdout else ""
            pytest.fail(f"test server exited during startup:\n{output}")
        try:
            if requests.get(f"{server_url}/projects", timeout=0.2).status_code == 200:
                break
        except requests.RequestException:
            pass
        time.sleep(0.05)
    else:
        process.terminate()
        output, _ = process.communicate(timeout=5)
        pytest.fail(f"test server did not become ready:\n{output}")

    try:
        yield server_url, dispatch_path, tmp_path / "workspaces"
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def test_ui_product_path_over_real_http(live_server) -> None:
    server_url, _, _ = live_server

    created = requests.post(
        f"{server_url}/projects",
        json={"title": "Smoke project", "origin": "Authorized target", "goal": "Verify target"},
        timeout=2,
    )
    assert created.status_code == 201
    project_id = created.json()["project"]["id"]

    listed = requests.get(f"{server_url}/projects", timeout=2)
    assert listed.status_code == 200
    assert [item["id"] for item in listed.json()] == [project_id]

    detail = requests.get(f"{server_url}/projects/{project_id}", timeout=2)
    assert detail.status_code == 200
    assert detail.json()["project"]["title"] == "Smoke project"

    child_goal = requests.post(
        f"{server_url}/projects/{project_id}/goals",
        json={"description": "Record a completed goal", "parent_goal_id": "g001"},
        timeout=2,
    )
    assert child_goal.status_code == 201
    child_goal_id = child_goal.json()["id"]
    completed_goal = requests.post(
        f"{server_url}/projects/{project_id}/goals/{child_goal_id}/complete",
        json={"from": ["origin"], "description": "Recorded", "worker": "test"},
        timeout=2,
    )
    assert completed_goal.status_code == 200

    timeline = requests.get(f"{server_url}/api/projects/{project_id}/timeline", timeout=2)
    assert timeline.status_code == 200
    events = timeline.json()["events"]
    assert events
    expected_event_fields = {"event_type", "description", "timestamp", "actor", "node_id"}
    assert all(expected_event_fields <= event.keys() for event in events)
    assert all(not ({"kind", "action", "target", "created_at"} & event.keys()) for event in events)
    goal_completion = next(event for event in events if event["id"] == f"goal-{child_goal_id}-status")
    assert goal_completion["event_type"] == "goal_completed"
    assert goal_completion["node_id"] == child_goal_id

    campaign = requests.get(f"{server_url}/api/projects/{project_id}/campaign", timeout=2)
    assert campaign.status_code == 200
    assert campaign.json()["project_status"] == "active"

    stopped = requests.put(
        f"{server_url}/projects/{project_id}/status", params={"status": "stopped"}, timeout=2
    )
    assert stopped.status_code == 200
    assert stopped.json()["status"] == "stopped"

    resumed = requests.put(
        f"{server_url}/projects/{project_id}/status", params={"status": "active"}, timeout=2
    )
    assert resumed.status_code == 200
    assert resumed.json()["status"] == "active"

    deleted = requests.delete(f"{server_url}/projects/{project_id}", timeout=2)
    assert deleted.status_code == 204

    workers = requests.get(f"{server_url}/api/workers", timeout=2)
    assert workers.status_code == 200
    assert [worker["name"] for worker in workers.json()] == ["mock-1"]

    worker_config = requests.get(f"{server_url}/api/workers/config", timeout=2)
    assert worker_config.status_code == 200
    assert worker_config.json()["workers"][0]["enabled"] is True

    updated = requests.put(
        f"{server_url}/api/workers/config",
        json={
            "workers": [
                {
                    "name": "mock-1",
                    "type": "mock",
                    "enabled": True,
                    "task_types": ["decide", "execute"],
                    "max_running": 2,
                    "priority": 0,
                    "env": {},
                },
                {
                    "name": "mock-disabled",
                    "type": "mock",
                    "enabled": False,
                    "task_types": ["decide", "execute"],
                    "max_running": 1,
                    "priority": 1,
                    "env": {},
                },
            ]
        },
        timeout=2,
    )
    assert updated.status_code == 200
    assert updated.json()["accepted"] is True
    assert updated.json()["workers"][0]["max_running"] == 2
    assert updated.json()["workers"][1]["enabled"] is False

    vulnerabilities = requests.get(f"{server_url}/api/vulnerabilities", timeout=2)
    assert vulnerabilities.status_code == 200
    assert isinstance(vulnerabilities.json(), list)

    audit = requests.get(f"{server_url}/api/audit", timeout=2)
    assert audit.status_code == 200
    assert isinstance(audit.json(), list)


def test_stopping_project_cancels_execution_and_releases_step(live_server) -> None:
    server_url, dispatch_path, workspace_root = live_server
    dispatch_path.write_text(
        yaml.safe_dump(
            _dispatch_config(server_url, workspace_root, execute_delay=30),
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    created = requests.post(
        f"{server_url}/projects",
        json={"title": "Stop project", "origin": "Authorized target", "goal": "Stop safely"},
        timeout=2,
    )
    assert created.status_code == 201
    project_id = created.json()["project"]["id"]
    # Keep the ready queue at LOW_WATER (3 steps) so no level-triggered top-up
    # decide fires before the execute dispatch under test.
    step_ids = []
    for index in range(3):
        step = requests.post(
            f"{server_url}/projects/{project_id}/steps",
            json={"from": ["origin"], "description": f"Blocking mock task {index}", "creator": "test"},
            timeout=2,
        )
        assert step.status_code == 201
        step_ids.append(step.json()["id"])

    loop = DispatcherLoop(dispatch_path)
    try:
        # Already-baselined evidence state: no restart-review decide on the first tick.
        loop._seen_fact_ids[project_id] = {"origin"}
        loop._dispatch()
        assert len(loop.futures) == 1
        running_task = next(iter(loop.futures.values()))
        assert running_task.task_type == "execute"
        step_id = running_task.step_id
        assert step_id in step_ids

        stopped = requests.put(
            f"{server_url}/projects/{project_id}/status",
            params={"status": "stopped"},
            timeout=2,
        )
        assert stopped.status_code == 200
        loop._dispatch()

        future = next(iter(loop.futures))
        assert future.result(timeout=5) == "failed"
        assert running_task.cancellation.is_cancelled
        loop._reap()

        detail = requests.get(f"{server_url}/projects/{project_id}", timeout=2).json()
        released_step = next(item for item in detail["steps"] if item["id"] == step_id)
        assert released_step["worker"] is None
        assert detail["project"]["status"] == "stopped"

        traces = requests.get(
            f"{server_url}/projects/{project_id}/execution-traces", timeout=2
        )
        assert traces.status_code == 200
        execution = next(item for item in traces.json() if item["step_id"] == step_id)
        assert execution["status"] == "cancelled"
        assert execution["execution_kind"] == "execute"
        assert execution["trace_created_at"]
        assert "kind" not in execution
        assert "created_at" not in execution

        trace = requests.get(
            f"{server_url}/projects/{project_id}/executions/{execution['execution_id']}/trace",
            timeout=2,
        )
        assert trace.status_code == 200
        document = trace.json()
        assert document["execution_kind"] == execution["execution_kind"]
        assert document["trace_created_at"] == execution["trace_created_at"]
        assert document["summary"]["tool_count"] is None
        assert document["summary"]["parse_errors"] is None
        assert isinstance(document["phases"], list)
        assert all(isinstance(phase["tools"], list) for phase in document["phases"])
    finally:
        for task in loop.futures.values():
            task.cancellation.cancel("test cleanup")
        loop.close()
