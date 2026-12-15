from __future__ import annotations

import json
import logging
from pathlib import Path
import re
from types import SimpleNamespace

import pytest

from cairn.dispatcher.config import DispatchConfig, ExecuteTaskConfig, LocalConfig
from cairn.dispatcher.contracts import validate_execute_payload
from cairn.dispatcher.output_parser import (
    extract_json_object,
    required_closing_delimiters,
    serialization_diagnostic,
)
from cairn.dispatcher.protocol.client import ExecuteIdentity
from cairn.dispatcher.runtime.containers import ContainerManager
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.tasks import execute as execute_task
from cairn.dispatcher.workers.adapters.pi import PiDriver


CAIRN_ROOT = Path(__file__).resolve().parents[1]


def test_finding_sibling_acquired_is_normalized_into_data() -> None:
    kind, data = validate_execute_payload(
        {
            "description": "Synthetic observation.",
            "finding": {
                "title": "Synthetic finding",
                "description": "Synthetic description.",
                "acquired": {"type": "credential"},
            },
        }
    )

    assert kind == "fact"
    assert data["finding"]["data"]["acquired"] == {"type": "credential"}


def test_finding_extra_keys_are_absorbed_into_data() -> None:
    kind, data = validate_execute_payload(
        {
            "description": "Synthetic observation.",
            "finding": {
                "title": "Synthetic finding",
                "description": "Synthetic description.",
                "severity": "HIGH",
                "endpoint": "/api/admin",
                "poc": "curl /api/admin",
            },
        }
    )

    assert kind == "fact"
    assert data["finding"]["severity"] == "high"
    assert data["finding"]["data"]["endpoint"] == "/api/admin"
    assert data["finding"]["data"]["poc"] == "curl /api/admin"


def test_test_identity_extra_keys_are_tolerated_without_discarding_fact() -> None:
    kind, data = validate_execute_payload(
        {
            "description": "Synthetic check.",
            "test_result": "supported",
            "test": {
                "key": "synthetic-check",
                "question": "Was the synthetic behavior observed?",
                "condition_fact_ids": [],
                "expected": "extra metadata ignored gracefully",
            },
        }
    )

    assert kind == "fact"
    assert data["test_result"] == "supported"
    assert data["test"]["key"] == "synthetic-check"


def test_delimiter_completion_preserves_nested_acquired_redacted_korean_shape() -> None:
    complete = json.dumps(
        {
            "accepted": True,
            "data": {
                "description": "합성 환경에서 관찰한 결과입니다.",
                "finding": {
                    "title": "Redacted synthetic finding",
                    "description": "실제 대상 자격 증명은 포함하지 않습니다.",
                    "data": {
                        "acquired": {
                            "type": "credential",
                            "scope": "example.invalid",
                            "value_ref": "fact_redacted_001",
                        }
                    },
                },
            },
        },
        ensure_ascii=False,
    )
    missing_outer_delimiter = complete[:-1]

    with pytest.raises(
        ValueError,
        match=rf"invalid JSON response at line 1, column {len(missing_outer_delimiter) + 1}$",
    ):
        extract_json_object(missing_outer_delimiter)
    assert "1 object/array closing delimiters are missing" in serialization_diagnostic(
        missing_outer_delimiter
    )

    suffix = required_closing_delimiters(missing_outer_delimiter)
    assert suffix == "}"
    kind, data = validate_execute_payload(
        extract_json_object(missing_outer_delimiter + suffix)
    )
    assert kind == "fact"
    assert data["finding"]["data"]["acquired"] == {
        "type": "credential",
        "scope": "example.invalid",
        "value_ref": "fact_redacted_001",
    }


def test_delimiter_completion_rejects_mid_string_and_mismatched_delimiter() -> None:
    cut_mid_string = '{"accepted":true,"data":{"description":"합성 결과'
    mismatched = '{"accepted":true,"data":[}'

    assert required_closing_delimiters(cut_mid_string) is None
    assert "unterminated string" in serialization_diagnostic(cut_mid_string)
    assert required_closing_delimiters(mismatched) is None
    assert "invalid syntax or schema" in serialization_diagnostic(mismatched)


def test_local_dispatch_example_loads_execute_recovery_settings() -> None:
    config = DispatchConfig.load(CAIRN_ROOT / "dispatch.local.example.yaml")

    assert not hasattr(config.tasks.execute, "format_retries")
    assert config.tasks.execute.recovery_attempts == 3


@pytest.mark.parametrize("prompt_group", ["default", "v2", "elite"])
def test_execute_prompt_has_one_complete_acquired_envelope(prompt_group: str) -> None:
    from cairn.dispatcher.config import validate_prompt_resources
    from cairn.dispatcher.prompting import load_prompt

    validate_prompt_resources(prompt_group)
    prompt = load_prompt(prompt_group, "execute.md")
    acquired_examples = [
        block
        for block in re.findall(r"```json\n(.*?)\n```", prompt, flags=re.DOTALL)
        if '"acquired"' in block
    ]

    assert len(acquired_examples) == 1
    envelope = json.loads(acquired_examples[0])
    finding = envelope["data"]["findings"][0]
    assert "location" in finding
    assert "verification" in finding
    assert "verification_detail" in finding
    assert "data" not in finding
    acquired = envelope["data"]["acquired"]
    assert isinstance(acquired, list) and len(acquired) == 1
    assert "value_ref" not in acquired[0]
    assert "```" not in prompt.split("## Context", 1)[1]


@pytest.mark.parametrize("prompt_group", ["default", "v2", "elite"])
def test_execute_prompt_requires_a_terminated_single_line_envelope(prompt_group: str) -> None:
    from cairn.dispatcher.prompting import load_prompt

    prompt = load_prompt(prompt_group, "execute.md")

    assert "single-line" in prompt.lower()
    assert "Escape newlines" in prompt
    assert "closing `}` the last byte" in prompt


class _OutputProcess:
    def __init__(self, output: str | ProcessResult) -> None:
        self.output = output

    def start(self) -> None:
        pass

    def communicate(self, timeout: float | None) -> ProcessResult:
        if isinstance(self.output, ProcessResult):
            return self.output
        return ProcessResult(returncode=0, stdout=self.output, stderr="")


class _OutputManager:
    def __init__(self, *outputs: str | ProcessResult) -> None:
        self.outputs = list(outputs)
        self.timeouts: list[int | None] = []

    def ensure_running(self, project_id: str) -> str:
        return project_id

    def build_exec_process(self, *args, **kwargs):
        self.timeouts.append(kwargs["timeout_seconds"])
        return _OutputProcess(self.outputs.pop(0))


class _ExecuteDriver:
    def prepare_session(self) -> str:
        return "same-session"

    def build_execute(self, worker, prompt, session):
        return SimpleNamespace(argv=["execute"], session=session)

    def extract_response_text(self, stdout: str, stderr: str) -> str:
        return stdout


class _RecoveryClient:
    def __init__(self, failure_count: int = 0) -> None:
        self.failure_count = failure_count
        self.releases: list[str | None] = []

    def release_step(self, *args):
        self.releases.append(args[-1])
        return SimpleNamespace(ok=True)

    def publish_fact(self, *args, **kwargs):
        return SimpleNamespace(ok=True, data=SimpleNamespace(id="fact-1"))

    def finish_step(self, *args, **kwargs):
        return SimpleNamespace(ok=True)

    def create_finding(self, *args, **kwargs):
        return SimpleNamespace(ok=True)

    def create_capability(self, *args, **kwargs):
        return SimpleNamespace(ok=True, status_code=201)


def _execute_config(*, recovery_attempts: int):
    return SimpleNamespace(
        runtime=SimpleNamespace(prompt_group="mock", execution="local"),
        tasks=SimpleNamespace(
            execute=SimpleNamespace(timeout=300, recovery_attempts=recovery_attempts)
        ),
    )


def _execute_args():
    return (
        SimpleNamespace(project=SimpleNamespace(id="project-1")),
        "facts: []\n",
        SimpleNamespace(id="step-1", description="Synthetic step", failure_count=2),
        SimpleNamespace(type="mock", env={}, name="worker-1"),
    )


def _run_execute(
    monkeypatch, answer: str, client, manager: _OutputManager | None = None,
) -> tuple[str, _OutputManager]:
    if manager is None:
        manager = _OutputManager(answer)
    monkeypatch.setattr(execute_task, "get_driver", lambda *args: _ExecuteDriver())
    project, graph, step, worker = _execute_args()
    outcome = execute_task.run_execute_task(
        _execute_config(recovery_attempts=3),
        client,
        manager,
        project,
        graph,
        step,
        worker,
        identity=ExecuteIdentity("execution-1", 1, 1, "2099-01-01T00:00:00Z"),
    )
    return outcome, manager


def test_nonzero_execute_process_logs_bounded_diagnostics(
    monkeypatch, caplog: pytest.LogCaptureFixture,
) -> None:
    sentinel_secret = "https://admin:hunter2@example.invalid/?token=sentinel-secret"
    stderr = "subprocess failed: " + sentinel_secret
    result = ProcessResult(
        returncode=143,
        stdout="",
        stderr=stderr,
        timed_out=False,
        cancelled=False,
    )

    with caplog.at_level(logging.WARNING, logger=execute_task.__name__):
        outcome, _ = _run_execute(
            monkeypatch,
            "",
            _RecoveryClient(),
            _OutputManager(result),
        )

    diagnostics = [
        record for record in caplog.records
        if record.message.startswith("worker subprocess failed")
    ]
    assert outcome == "failed"
    assert len(diagnostics) == 1
    message = diagnostics[0].getMessage()
    assert "task=execute project=project-1 step=step-1 returncode=143" in message
    assert "timed_out=False cancelled=False" in message
    assert f"stderr_len={len(stderr)}" in message
    assert sentinel_secret not in message


class _ArtifactClient(_RecoveryClient):
    def __init__(self) -> None:
        super().__init__()
        self.artifacts: dict[str, str] = {}
        self.published_description: str | None = None
        self.published_artifact_ids: list[str] = []

    def register_artifact(self, project_id, kind, media_type, content, *args):
        artifact_id = f"art_{len(self.artifacts) + 1:032x}"
        self.artifacts[artifact_id] = content.decode("utf-8")
        return SimpleNamespace(ok=True, data=SimpleNamespace(artifact_id=artifact_id))

    def publish_fact(
        self, project_id, step_id, description, kind, source_ids, artifact_ids,
        *args, **kwargs,
    ):
        self.published_description = description
        self.published_artifact_ids = artifact_ids
        return super().publish_fact()


class _WorkspaceOutputManager(_OutputManager):
    def __init__(self, output: str, workspace: Path, *, fail_writes: bool = False) -> None:
        super().__init__(output)
        self.workspace = workspace
        self.fail_writes = fail_writes

    def ensure_running(self, project_id: str) -> str:
        return str(self.workspace)

    def workspace_file_path(self, container_name: str, relative_path: str) -> str:
        return str(self.workspace / relative_path)

    def write_text_file(self, container_name: str, path: str, content: str) -> None:
        if self.fail_writes:
            raise OSError("synthetic write failure")
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


def test_long_description_artifact_is_materialized_at_referenced_path(
    monkeypatch, tmp_path,
) -> None:
    description = "full-output:" + "A" * (execute_task.MAX_FACT_DESCRIPTION + 100)
    answer = json.dumps({"accepted": True, "data": {"description": description}})
    client = _ArtifactClient()
    manager = _WorkspaceOutputManager(answer, tmp_path)

    outcome, _ = _run_execute(monkeypatch, answer, client, manager)

    assert outcome == "success"
    artifact_id = client.published_artifact_ids[0]
    assert client.published_description is not None
    assert client.published_description.endswith(f"[Full output: artifact/{artifact_id}]")
    assert (tmp_path / "artifact" / artifact_id).read_text(encoding="utf-8") == description
    assert client.artifacts[artifact_id] == description


def test_credentials_stay_verbatim_without_secret_masking(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("CAIRN_SCRUB_SECRETS", "1")
    secret = "hunter2"
    description = f"Extracted password: {secret} for user carlos"
    answer = json.dumps({"accepted": True, "data": {"description": description}})
    client = _ArtifactClient()
    manager = _WorkspaceOutputManager(answer, tmp_path)

    outcome, _ = _run_execute(monkeypatch, answer, client, manager)

    assert outcome == "success"
    assert client.published_description == description
    assert client.published_artifact_ids == []


def test_artifact_materialization_failure_does_not_prevent_fact_publish(
    monkeypatch, tmp_path, caplog,
) -> None:
    description = "full-output:" + "A" * (execute_task.MAX_FACT_DESCRIPTION + 100)
    answer = json.dumps({"accepted": True, "data": {"description": description}})
    client = _ArtifactClient()
    manager = _WorkspaceOutputManager(answer, tmp_path, fail_writes=True)

    with caplog.at_level("WARNING", logger=execute_task.__name__):
        outcome, _ = _run_execute(monkeypatch, answer, client, manager)

    assert outcome == "success"
    artifact_id = client.published_artifact_ids[0]
    assert client.published_description is not None
    assert client.published_description.endswith(f"[Full output: artifact id {artifact_id}]")
    assert f"artifact/{artifact_id}" not in client.published_description
    assert "artifact workspace materialization failed" in caplog.text
    assert not (tmp_path / "artifact" / artifact_id).exists()


def test_artifact_materialization_rejects_parent_traversal_id(tmp_path, caplog) -> None:
    manager = _WorkspaceOutputManager("", tmp_path)
    malformed_id = "../art_" + "0" * 32

    with caplog.at_level(logging.WARNING, logger=execute_task.__name__):
        materialized = execute_task._materialize_artifact(
            manager, str(tmp_path), "project-1", malformed_id, "must not escape",
        )

    assert not materialized
    assert list(tmp_path.iterdir()) == []
    assert "artifact id does not match the server format" in caplog.text


def test_local_artifact_materialization_refuses_symlinked_directory(
    tmp_path, caplog,
) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path / "workspaces")))
    workspace = Path(backend.ensure_running("project-1"))
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        (workspace / "artifact").symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        if getattr(exc, "winerror", None) != 1314:
            raise
        pytest.skip("Windows denied directory symlink creation (WinError 1314)")
    artifact_id = "art_" + "1" * 32

    with caplog.at_level(logging.WARNING, logger=execute_task.__name__):
        materialized = execute_task._materialize_artifact(
            backend, str(workspace), "project-1", artifact_id, "must not escape",
        )

    assert not materialized
    assert not (outside / artifact_id).exists()
    assert "artifact workspace materialization failed" in caplog.text


def test_container_artifact_materialization_writes_into_workspace_and_blocks_traversal() -> None:
    import io
    import tarfile

    uploads: list[tuple[str, bytes]] = []

    class _FakeContainer:
        attrs = {"Config": {"WorkingDir": "/home/kali/workspace"}}

        def put_archive(self, archive_path: str, archive_bytes: bytes) -> bool:
            uploads.append((archive_path, archive_bytes))
            return True

    fake_container = _FakeContainer()
    manager = ContainerManager.__new__(ContainerManager)
    manager._config = SimpleNamespace(workspace_dir=None)
    manager._client = SimpleNamespace(
        containers=SimpleNamespace(get=lambda name: fake_container)
    )
    artifact_id = "art_" + "2" * 32

    assert (
        manager.workspace_file_path("container-1", f"artifact/{artifact_id}")
        == f"/home/kali/workspace/artifact/{artifact_id}"
    )
    with pytest.raises(ValueError, match="must stay inside the workspace"):
        manager.workspace_file_path("container-1", "../etc/passwd")
    with pytest.raises(ValueError, match="must stay inside the workspace"):
        manager.workspace_file_path("container-1", "/etc/passwd")

    materialized = execute_task._materialize_artifact(
        manager, "container-1", "project-1", artifact_id, "container-output",
    )

    assert materialized is True
    assert len(uploads) == 1
    archive_path, archive_bytes = uploads[0]
    assert archive_path == "/home/kali/workspace"
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r") as tar:
        member = tar.getmember(f"artifact/{artifact_id}")
        assert member.mode == 0o600
        assert tar.extractfile(member).read() == b"container-output"


def test_container_write_text_file_sets_non_root_uid_gid_and_custom_workdir() -> None:
    import io
    import tarfile

    uploads: list[tuple[str, bytes]] = []

    class _KaliContainer:
        id = "kali-container"
        attrs = {"Config": {"User": "kali", "WorkingDir": "/opt/custom/work"}}

        def exec_run(self, cmd, **kwargs):
            return SimpleNamespace(exit_code=0, output=b"1000\n1000\n")

        def put_archive(self, archive_path: str, archive_bytes: bytes) -> bool:
            uploads.append((archive_path, archive_bytes))
            return True

    kali = _KaliContainer()
    manager = ContainerManager.__new__(ContainerManager)
    manager._config = SimpleNamespace(workspace_dir=None)
    manager._client = SimpleNamespace(containers=SimpleNamespace(get=lambda name: kali))

    manager.write_text_file("kali-container", "/opt/custom/work/artifact/art_a", "data")
    manager.write_text_file("kali-container", "/tmp/rabbit-pi/w1/models.json", "{}")

    assert uploads[0][0] == "/opt/custom/work"
    with tarfile.open(fileobj=io.BytesIO(uploads[0][1]), mode="r") as tar:
        member = tar.getmember("artifact/art_a")
        assert (member.uid, member.gid, member.mode) == (1000, 1000, 0o600)

    assert uploads[1][0] == "/tmp"
    with tarfile.open(fileobj=io.BytesIO(uploads[1][1]), mode="r") as tar:
        dir_member = tar.getmember("rabbit-pi/w1")
        file_member = tar.getmember("rabbit-pi/w1/models.json")
        assert (dir_member.uid, dir_member.gid, dir_member.mode) == (1000, 1000, 0o700)
        assert (file_member.uid, file_member.gid, file_member.mode) == (1000, 1000, 0o600)


def test_local_artifact_materialization_preserves_registered_utf8_bytes(tmp_path) -> None:
    backend = LocalBackend(LocalConfig(workspace_root=str(tmp_path)))
    workspace = Path(backend.ensure_running("project-1"))
    artifact_id = "art_" + "3" * 32
    content = "first line\nsecond line\nUnicode: 한글\n"

    materialized = execute_task._materialize_artifact(
        backend, str(workspace), "project-1", artifact_id, content,
    )

    assert materialized
    assert (workspace / "artifact" / artifact_id).read_bytes() == content.encode("utf-8")


def test_execute_completes_missing_delimiter_without_another_process(monkeypatch) -> None:
    client = _RecoveryClient()
    outcome, manager = _run_execute(
        monkeypatch,
        '{"accepted":true,"data":{"description":"synthetic"}',
        client,
    )

    assert outcome == "success"
    assert manager.timeouts == [300]
    assert manager.outputs == []
    assert client.releases == []


def test_completed_finding_without_top_level_description_is_preserved(monkeypatch) -> None:
    client = _RecoveryClient(failure_count=1)
    outcome, _ = _run_execute(
        monkeypatch,
        '{"accepted":true,"data":{"finding":{"title":"synthetic"}}',
        client,
    )

    assert outcome == "success"
    assert client.releases == []


def test_invalid_output_release_has_no_abandonment_parameter(monkeypatch) -> None:
    client = _RecoveryClient(failure_count=3)
    outcome, _ = _run_execute(monkeypatch, '{"accepted":true', client)

    assert outcome == "failed"
    assert client.releases == ["invalid_output"]


def test_pi_preserves_usable_text_on_length_stop() -> None:
    stdout = json.dumps(
        {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "length",
                "content": [{"type": "text", "text": '{"accepted":true,"data":{"description":"partial"}'}],
            },
        }
    )

    text = PiDriver(local=True).extract_response_text(stdout, "")
    assert text == '{"accepted":true,"data":{"description":"partial"}'


class _MalformedPersistenceClient(_RecoveryClient):
    def publish_fact(self, *args, **kwargs):
        raise ValueError("malformed API response")


def test_persistence_value_error_does_not_consume_invalid_output_budget(monkeypatch) -> None:
    client = _MalformedPersistenceClient(failure_count=3)
    outcome, _ = _run_execute(
        monkeypatch,
        '{"accepted":true,"data":{"description":"valid worker answer"}}',
        client,
    )

    assert outcome == "failed"
    assert client.releases == ["result_persist_failed"]


def test_format_retries_is_ignored_with_deprecation_warning(caplog) -> None:
    with caplog.at_level("WARNING", logger="cairn.dispatcher.config"):
        config = ExecuteTaskConfig.model_validate(
            {"timeout": 300, "format_retries": 0, "recovery_attempts": 3}
        )

    assert not hasattr(config, "format_retries")
    assert config.recovery_attempts == 3
    assert "deprecated execute task config keys: format_retries" in caplog.text
    assert all(record.levelno < logging.ERROR for record in caplog.records)


def test_unknown_execute_config_key_logs_error_with_effective_default(caplog) -> None:
    with caplog.at_level("ERROR", logger="cairn.dispatcher.config"):
        config = ExecuteTaskConfig.model_validate(
            {"timeout": 300, "recovery_attemps": 7}
        )

    assert config.recovery_attempts == 3
    assert "recovery_attemps" in caplog.text
    assert "recovery_attempts=3" in caplog.text
