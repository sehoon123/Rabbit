from __future__ import annotations

from pathlib import Path
import shutil
import subprocess

import pytest

from cairn.dispatcher import config as config_module
from cairn.dispatcher.config import DispatchConfig


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
LAUNCHER = REPOSITORY_ROOT / "tools" / "run-rabbit.ps1"
EXAMPLE_CONFIG = REPOSITORY_ROOT / "cairn" / "dispatch.windows.example.yaml"


def test_windows_example_is_one_local_pi_worker_for_both_phases(
    monkeypatch,
) -> None:
    monkeypatch.setenv("PI_API_KEY", "offline-placeholder")
    monkeypatch.setattr(config_module, "_HOST_OS_NAME", "nt")
    config = DispatchConfig.load(EXAMPLE_CONFIG)

    assert config.runtime.execution == "local"
    assert config.runtime.max_workers == 1
    assert config.runtime.max_running_projects == 1
    assert config.runtime.max_project_workers == 1
    assert config.local is not None
    assert config.local.private_root == ".rabbit/private"
    assert len(config.workers) == 1
    worker = config.workers[0]
    assert worker.name == "local-pi"
    assert worker.type == "pi"
    assert worker.task_types == ["decide", "execute"]
    assert worker.max_running == 1
    assert worker.env["PI_API_KEY"] == "offline-placeholder"
    assert worker.env["PI_CLI_COMMAND_JSON"].startswith('["C:\\\\Program Files')
    assert worker.env["PI_CODING_AGENT_DIR"].endswith(r".rabbit\pi-agent\local-pi")


def test_single_launcher_keeps_api_key_out_of_files_and_argv() -> None:
    scripts = list((REPOSITORY_ROOT / "tools").glob("*.ps1"))
    assert scripts == [LAUNCHER]
    raw = LAUNCHER.read_bytes()
    text = raw.decode("utf-8-sig")

    assert raw.startswith(b"\xef\xbb\xbf")
    assert "[switch]$Setup" in text
    assert "Read-Host \"모델 API 키" in text
    assert "-AsSecureString" in text
    assert 'PI_API_KEY: "`${PI_API_KEY}"' in text
    assert "PI_CLI_COMMAND_JSON" in text
    assert "piCliCommand = @($nodeTools.Node, $piScript)" in text
    assert (
        'if (@($config.piCliCommand).Count -gt 1 -and '
        '-not (Test-Path ([string]$config.piCliCommand[1]))) {'
    ) in text
    assert "Start-Process -FilePath $CairnExe" in text
    assert "Invoke-WithoutEnvironmentValues" in text
    assert '"PI_API_KEY",\n                "CAIRN_INTERNAL_TOKEN"' in text
    assert "cmd.exe" not in text
    assert "cmd /c" not in text.lower()
    assert "API 키는 설정 파일에 저장하지 않습니다" in text
    assert text.count("Confirm-NoTransientPiCredentials") >= 3
    credential_cleanup = text[
        text.index("function Confirm-NoTransientPiCredentials"):
        text.index("function Read-ApiKeyIntoEnvironment")
    ]
    assert 'Get-ChildItem -LiteralPath $PiAgentDir -Filter "models.json"' in credential_cleanup
    assert "-Recurse" in credential_cleanup
    assert "Remove-Item" not in credential_cleanup
    assert "return $false" in credential_cleanup
    assert '$PiAgentRoot = Join-Path $StateDir "pi-agent"' in text
    assert '$PiAgentDir = Join-Path $PiAgentRoot "local-pi"' in text
    assert "PI_CODING_AGENT_DIR: $(ConvertTo-YamlSingleQuoted $PiAgentDir)" in text
    assert "Enter-LauncherLock" in text
    assert "[IO.FileShare]::None" in text
    start = text.index("function Start-Rabbit")
    lock = text.index("Enter-LauncherLock", start)
    orphan_check = text.index("Assert-NoOrphanedRabbitProcesses", lock)
    credential_check = text.index("Confirm-NoTransientPiCredentials", orphan_check)
    assert lock < orphan_check < credential_check
    assert "launcher-owned-processes.json" in text
    assert "launchComplete = $null -ne $Dispatcher" in text
    assert "shutdownUnconfirmed = $true" in text
    assert "Write-UnconfirmedShutdownRecord $server $dispatcher" in text
    orphan_guard = text[
        text.index("function Assert-NoOrphanedRabbitProcesses"):
        text.index("function Write-OwnedProcessRecord")
    ]
    assert "이전 Rabbit 종료가 전체 프로세스 트리 종료를 확인하지 못했습니다" in orphan_guard
    assert "Remove-Item $OwnedProcessPath" not in orphan_guard
    assert "Write-OwnedProcessRecord $null $null" in text
    assert text.index("Write-OwnedProcessRecord $null $null", start) < text.index(
        "Start-Process -FilePath $CairnExe", start,
    )
    assert text.count('SetEnvironmentVariable($secretName, $null, "Process")') >= 2
    assert "Protect-RuntimeDirectory" in text
    assert "Protect-RuntimeDirectory -Path $PiAgentRoot -Recursive" in text
    assert "Protect-RuntimeDirectory -Path $PrivateDir -Recursive" in text
    assert "Protect-RuntimeDirectory -Path $RuntimeDir -Recursive" in text
    assert '$RuntimeDir = Join-Path $StateDir ".runtime"' in text
    assert "$env:CAIRN_RUNTIME_ROOT = $RuntimeDir" in text
    assert "icacls.exe" in text
    assert "/inheritance:r" in text
    assert '/remove "*$ruleSid"' in text
    assert "허용되지 않은 ACL" in text
    assert "$credentialCleanupAllowed = $dispatcherStopped -and $serverStopped" in text
    assert "if ($credentialCleanupAllowed -and (Confirm-NoTransientPiCredentials))" in text
    assert "Rabbit 또는 Worker Job 종료를 모두 확인하지 못해" in text
    stop_tree = text[text.index("function Stop-OwnedProcessTree"):text.index("function Start-Rabbit")]
    assert "taskkill.exe" in stop_tree
    assert "if ($LASTEXITCODE -ne 0) { return $false }" in stop_tree
    assert "if ($Process.HasExited) { return $false }" in stop_tree
    assert "Stop-Process" not in stop_tree
    assert "중지된 프로젝트는 다음 실행에서 자동 재개되지 않으며" in text
    python_probe = text[text.index("function Resolve-PythonLauncher"):text.index("function Require-Python")]
    assert '@("-3.12")' in python_probe
    assert '@("-3")' in python_probe
    assert "foreach ($candidate in $candidates)" in python_probe
    assert '$version -ge [Version]"3.12"' in python_probe


def test_launcher_parses_with_native_powershell_when_available() -> None:
    powershell = shutil.which("pwsh") or shutil.which("powershell") or shutil.which("powershell.exe")
    if powershell is None:
        pytest.skip("native PowerShell parser is unavailable on this host")
    escaped_path = str(LAUNCHER).replace("'", "''")
    command = (
        "$tokens=$null; $errors=$null; "
        f"[System.Management.Automation.Language.Parser]::ParseFile('{escaped_path}', "
        "[ref]$tokens, [ref]$errors) | Out-Null; "
        "if ($errors.Count -gt 0) { $errors | ForEach-Object { Write-Error $_ }; exit 1 }"
    )
    parsed = subprocess.run(
        [powershell, "-NoProfile", "-NonInteractive", "-Command", command],
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert parsed.returncode == 0, parsed.stdout + parsed.stderr


def test_korean_first_model_descriptions_and_critical_controls() -> None:
    prompt_root = REPOSITORY_ROOT / "cairn" / "src" / "cairn" / "dispatcher" / "prompts" / "default"
    for name in ("decide.md", "execute.md", "execute_conclude.md"):
        text = (prompt_root / name).read_text(encoding="utf-8")
        assert "in Korean by default" in text
        assert "Preserve raw commands, paths, URLs, IDs, protocol tokens, JSON keys" in text

    app = (REPOSITORY_ROOT / "cairn" / "frontend" / "src" / "App.jsx").read_text(encoding="utf-8")
    workspace = app[app.index("function ProjectWorkspace("):app.index("export function GraphCanvas(")]
    assert 't("projects.stopAction")' in workspace
    assert 't("lifecycle.resumeAction")' in workspace
    assert 'pageLoadErrorDescriptor(error, "workspace.loadFailed")' in workspace
    assert 't("trace.savedHistory")' in app
    korean_locale = (
        REPOSITORY_ROOT / "cairn" / "frontend" / "src" / "i18n" / "locales" / "ko-KR.js"
    ).read_text(encoding="utf-8")
    assert '"projects.stopAction": "중지"' in korean_locale
    assert '"lifecycle.resumeAction": "수동 재개"' in korean_locale
    assert '"trace.savedHistory": "저장된 Decide 및 Execute 기록"' in korean_locale
    assert '"workspace.loadFailed": "프로젝트를 불러오지 못했습니다"' in korean_locale


def test_runtime_state_and_credentials_are_not_trackable() -> None:
    ignore = (REPOSITORY_ROOT / ".gitignore").read_text(encoding="utf-8")
    for entry in (
        ".rabbit/config.json",
        ".rabbit/dispatch.windows.yaml",
        ".rabbit/rabbit.db*",
        ".rabbit/venv/",
        ".rabbit/workspaces/",
        ".rabbit/private/",
        ".rabbit/pi-agent/",
        ".rabbit/.runtime/",
        ".rabbit/*-recovery/",
        ".rabbit/launcher.lock",
        ".rabbit/launcher-owned-processes.json",
    ):
        assert entry in ignore
