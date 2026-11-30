[CmdletBinding()]
param(
    [switch]$Setup
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent $PSScriptRoot
$StateDir = Join-Path $Root ".rabbit"
$ConfigPath = Join-Path $StateDir "config.json"
$DispatchPath = Join-Path $StateDir "dispatch.windows.yaml"
$VenvDir = Join-Path $StateDir "venv"
$VenvPython = Join-Path $VenvDir "Scripts\python.exe"
$CairnExe = Join-Path $VenvDir "Scripts\cairn.exe"
$DatabaseRelativePath = ".rabbit\rabbit.db"
$ServerUrl = "http://127.0.0.1:8000"
$DispatcherUrl = "http://127.0.0.1:8989"
$PiAgentRoot = Join-Path $StateDir "pi-agent"
$PiAgentDir = Join-Path $PiAgentRoot "local-pi"
$PrivateDir = Join-Path $StateDir "private"
$RuntimeDir = Join-Path $StateDir ".runtime"
$LauncherLockPath = Join-Path $StateDir "launcher.lock"
$OwnedProcessPath = Join-Path $StateDir "launcher-owned-processes.json"
$script:LauncherLock = $null

function Write-Step([string]$Message) {
    Write-Host "`n== $Message" -ForegroundColor Cyan
}

function Protect-RuntimeDirectory([string]$Path, [switch]$Recursive) {
    New-Item -ItemType Directory -Path $Path -Force | Out-Null
    $icacls = Join-Path $env:SystemRoot "System32\icacls.exe"
    if (-not (Test-Path $icacls)) {
        throw "런타임 디렉터리 ACL을 설정할 icacls.exe를 찾지 못했습니다."
    }
    $sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $allowedSids = @($sid, "S-1-5-18")
    & $icacls $Path /inheritance:r | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "런타임 디렉터리 상속 ACL 제거에 실패했습니다: $Path"
    }
    $acl = Get-Acl -LiteralPath $Path
    $removedSids = @{}
    foreach ($rule in @($acl.Access)) {
        try {
            $ruleSid = $rule.IdentityReference.Translate(
                [Security.Principal.SecurityIdentifier]
            ).Value
        }
        catch {
            throw "런타임 디렉터리 ACL 주체를 확인하지 못했습니다: $Path"
        }
        if (($allowedSids -notcontains $ruleSid -or $rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow) -and -not $removedSids.ContainsKey($ruleSid)) {
            & $icacls $Path /remove "*$ruleSid" | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "런타임 디렉터리의 기존 ACL 제거에 실패했습니다: $Path"
            }
            $removedSids[$ruleSid] = $true
        }
    }
    & $icacls $Path /grant:r "*${sid}:(OI)(CI)F" "*S-1-5-18:(OI)(CI)F" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "런타임 디렉터리 ACL 설정에 실패했습니다: $Path"
    }
    $verified = Get-Acl -LiteralPath $Path
    foreach ($rule in @($verified.Access)) {
        if ($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow) {
            throw "런타임 디렉터리에 거부 ACL이 남아 있습니다: $Path"
        }
        $ruleSid = $rule.IdentityReference.Translate(
            [Security.Principal.SecurityIdentifier]
        ).Value
        if ($allowedSids -notcontains $ruleSid) {
            throw "런타임 디렉터리에 허용되지 않은 ACL이 남아 있습니다: $Path ($ruleSid)"
        }
    }
    if ($Recursive -and (Get-ChildItem -LiteralPath $Path -Force -ErrorAction Stop)) {
        & $icacls (Join-Path $Path "*") /reset /T /C | Out-Null
        if ($LASTEXITCODE -ne 0) {
            throw "런타임 디렉터리 하위 ACL 재설정에 실패했습니다: $Path"
        }
        foreach ($item in Get-ChildItem -LiteralPath $Path -Force -Recurse -ErrorAction Stop) {
            foreach ($rule in @((Get-Acl -LiteralPath $item.FullName).Access)) {
                if ($rule.AccessControlType -ne [Security.AccessControl.AccessControlType]::Allow) {
                    throw "런타임 하위 경로에 거부 ACL이 남아 있습니다: $($item.FullName)"
                }
                $ruleSid = $rule.IdentityReference.Translate(
                    [Security.Principal.SecurityIdentifier]
                ).Value
                if ($allowedSids -notcontains $ruleSid) {
                    throw "런타임 하위 경로에 허용되지 않은 ACL이 남아 있습니다: $($item.FullName) ($ruleSid)"
                }
            }
        }
    }
}

function Enter-LauncherLock {
    try {
        return [IO.File]::Open(
            $LauncherLockPath,
            [IO.FileMode]::OpenOrCreate,
            [IO.FileAccess]::ReadWrite,
            [IO.FileShare]::None
        )
    }
    catch [IO.IOException] {
        throw "이 checkout에서 Rabbit이 이미 실행 중입니다. 기존 창에서 먼저 종료하세요."
    }
}

function Test-LocalPortInUse([int]$Port) {
    $client = New-Object Net.Sockets.TcpClient
    try {
        $pending = $client.BeginConnect("127.0.0.1", $Port, $null, $null)
        if (-not $pending.AsyncWaitHandle.WaitOne(300)) { return $false }
        $client.EndConnect($pending)
        return $true
    }
    catch {
        return $false
    }
    finally {
        $client.Close()
    }
}

function Assert-NoOrphanedRabbitProcesses {
    $alive = @()
    if (Test-Path $OwnedProcessPath) {
        try {
            $record = Get-Content -Raw -Encoding UTF8 $OwnedProcessPath | ConvertFrom-Json
            foreach ($processId in @($record.serverPid, $record.dispatcherPid)) {
                if ($null -eq $processId) { continue }
                $process = Get-Process -Id ([int]$processId) -ErrorAction SilentlyContinue
                if ($null -ne $process) { $alive += [int]$processId }
            }
            if ($alive.Count -eq 0) {
                throw "이전 Rabbit 종료가 전체 프로세스 트리 종료를 확인하지 못했습니다. 자격 증명 파일과 소유권 기록을 보존했습니다. child/grandchild와 포트를 수동 확인한 뒤 $OwnedProcessPath 를 제거하세요."
            }
        }
        catch {
            throw "이전 Rabbit 프로세스 소유권 기록을 확인하지 못했습니다. $OwnedProcessPath 를 보존한 채 수동으로 확인하세요."
        }
    }
    if ($alive.Count -gt 0 -or (Test-LocalPortInUse 8000) -or (Test-LocalPortInUse 8989)) {
        throw "이전 Rabbit Server/Dispatcher가 아직 실행 중입니다. 프로세스와 포트 8000/8989를 종료한 뒤 다시 실행하세요. 임시 자격 증명은 변경하지 않았습니다."
    }
}

function Write-OwnedProcessRecord($Server, $Dispatcher) {
    $record = [ordered]@{
        serverPid = if ($null -ne $Server) { $Server.Id } else { $null }
        dispatcherPid = if ($null -ne $Dispatcher) { $Dispatcher.Id } else { $null }
        launchComplete = $null -ne $Dispatcher
        shutdownUnconfirmed = $false
    }
    $record | ConvertTo-Json -Compress | Set-Content -Encoding UTF8 $OwnedProcessPath
}

function Write-UnconfirmedShutdownRecord($Server, $Dispatcher) {
    $record = [ordered]@{
        serverPid = if ($null -ne $Server) { $Server.Id } else { $null }
        dispatcherPid = if ($null -ne $Dispatcher) { $Dispatcher.Id } else { $null }
        launchComplete = $null -ne $Dispatcher
        shutdownUnconfirmed = $true
    }
    $record | ConvertTo-Json -Compress | Set-Content -Encoding UTF8 $OwnedProcessPath
}

function Remove-OwnedProcessRecordIfStopped($Server, $Dispatcher) {
    foreach ($process in @($Server, $Dispatcher)) {
        if ($null -eq $process) { continue }
        try {
            $process.Refresh()
            if (-not $process.HasExited) { return }
        }
        catch {
            return
        }
    }
    Remove-Item $OwnedProcessPath -Force -ErrorAction SilentlyContinue
}

function Refresh-Path {
    $machine = [Environment]::GetEnvironmentVariable("Path", "Machine")
    $user = [Environment]::GetEnvironmentVariable("Path", "User")
    $env:Path = "$machine;$user"
}

function Require-Winget {
    $winget = Get-Command "winget.exe" -ErrorAction SilentlyContinue
    if ($null -eq $winget) {
        throw "필수 도구를 자동 설치하려면 Windows App Installer(winget)가 필요합니다. winget을 설치한 뒤 다시 실행하세요."
    }
    return $winget.Source
}

function Install-WingetPackage([string]$Id, [string]$DisplayName) {
    $winget = Require-Winget
    Write-Step "$DisplayName 설치"
    & $winget install --id $Id --exact --accept-package-agreements --accept-source-agreements
    if ($LASTEXITCODE -ne 0) {
        throw "$DisplayName 설치에 실패했습니다. winget 종료 코드: $LASTEXITCODE"
    }
    Refresh-Path
}

function Resolve-PythonLauncher {
    $candidates = @()
    $py = Get-Command "py.exe" -ErrorAction SilentlyContinue
    if ($null -ne $py) {
        $candidates += [pscustomobject]@{ File = $py.Source; Prefix = @("-3.12") }
        $candidates += [pscustomobject]@{ File = $py.Source; Prefix = @("-3") }
    }
    foreach ($name in @("python.exe", "python3.exe")) {
        $python = Get-Command $name -ErrorAction SilentlyContinue
        if ($null -ne $python) {
            $candidates += [pscustomobject]@{ File = $python.Source; Prefix = @() }
        }
    }
    foreach ($candidate in $candidates) {
        $prefix = @($candidate.Prefix)
        try {
            $versionText = (& $candidate.File @prefix -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')" 2>$null | Out-String).Trim()
            if ($LASTEXITCODE -ne 0) {
                continue
            }
            $version = [Version]$versionText
        }
        catch {
            continue
        }
        if ($version -ge [Version]"3.12") {
            return @{ File = $candidate.File; Prefix = $prefix; Version = $version }
        }
    }
    return $null
}

function Require-Python {
    $python = Resolve-PythonLauncher
    if ($null -eq $python) {
        Install-WingetPackage "Python.Python.3.12" "Python 3.12"
        $python = Resolve-PythonLauncher
    }
    if ($null -eq $python) {
        throw "Python 3.12 이상을 찾지 못했습니다. PowerShell을 다시 열고 -Setup을 재실행하세요."
    }
    return $python
}

function Require-Node {
    $node = Get-Command "node.exe" -ErrorAction SilentlyContinue
    $npm = Get-Command "npm.cmd" -ErrorAction SilentlyContinue
    if ($null -eq $node -or $null -eq $npm) {
        Install-WingetPackage "OpenJS.NodeJS.LTS" "Node.js LTS"
        $node = Get-Command "node.exe" -ErrorAction SilentlyContinue
        $npm = Get-Command "npm.cmd" -ErrorAction SilentlyContinue
    }
    if ($null -eq $node -or $null -eq $npm) {
        throw "Node.js 설치 후 node.exe 또는 npm.cmd를 찾지 못했습니다. PowerShell을 다시 열고 -Setup을 재실행하세요."
    }
    return @{ Node = $node.Source; Npm = $npm.Source }
}

function Read-Required([string]$Prompt, [string]$Default = "") {
    while ($true) {
        $suffix = if ($Default) { " [$Default]" } else { "" }
        $value = (Read-Host "$Prompt$suffix").Trim()
        if (-not $value) { $value = $Default }
        if ($value) { return $value }
        Write-Warning "값을 입력해야 합니다."
    }
}

function Read-ProviderApi {
    $allowed = @(
        "openai-completions",
        "openai-responses",
        "anthropic-messages",
        "google-generative-ai",
        "google-gemini-cli",
        "google-vertex",
        "mistral-conversations",
        "azure-openai-responses"
    )
    Write-Host "지원 Pi API 형식: $($allowed -join ', ')"
    while ($true) {
        $value = Read-Required "Pi API 형식" "openai-completions"
        if ($allowed -contains $value) { return $value }
        Write-Warning "지원 목록에서 정확한 값을 입력하세요."
    }
}

function Read-BaseUrl {
    while ($true) {
        $value = Read-Required "모델 API Base URL (http/https)"
        $uri = $null
        if (
            [Uri]::TryCreate($value, [UriKind]::Absolute, [ref]$uri) -and
            $uri.Scheme -in @("http", "https") -and
            [string]::IsNullOrEmpty($uri.UserInfo) -and
            [string]::IsNullOrEmpty($uri.Query) -and
            [string]::IsNullOrEmpty($uri.Fragment)
        ) {
            return $value.TrimEnd("/")
        }
        Write-Warning "자격 증명, query, fragment가 없는 http 또는 https 절대 URL을 입력하세요."
    }
}

function Read-OptionalContextWindow {
    while ($true) {
        $value = (Read-Host "모델 context window (선택, 비우면 Pi 기본값)").Trim()
        if (-not $value) { return $null }
        $parsed = 0
        if ([int]::TryParse($value, [ref]$parsed) -and $parsed -gt 0) {
            return $parsed
        }
        Write-Warning "양의 정수 또는 빈 값을 입력하세요."
    }
}

function Write-Utf8NoBom([string]$Path, [string]$Content) {
    $encoding = New-Object System.Text.UTF8Encoding($false)
    [IO.File]::WriteAllText($Path, $Content, $encoding)
}

function Invoke-Setup {
    Write-Host "Rabbit Windows 로컬 실행 환경을 준비합니다." -ForegroundColor Green
    Write-Host "API 키는 설정 파일에 저장하지 않습니다. Rabbit을 시작할 때 보안 입력으로 받습니다."
    Protect-RuntimeDirectory $StateDir
    $script:LauncherLock = Enter-LauncherLock

    $python = Require-Python
    $nodeTools = Require-Node

    Write-Step "Rabbit Python 환경 설치"
    if (-not (Test-Path $VenvPython)) {
        & $python.File @($python.Prefix) -m venv $VenvDir
        if ($LASTEXITCODE -ne 0) { throw "Python 가상 환경 생성에 실패했습니다." }
    }
    & $VenvPython -m pip install --disable-pip-version-check --upgrade pip
    if ($LASTEXITCODE -ne 0) { throw "pip 갱신에 실패했습니다." }
    & $VenvPython -m pip install --disable-pip-version-check --editable (Join-Path $Root "cairn")
    if ($LASTEXITCODE -ne 0) { throw "Rabbit Python 패키지 설치에 실패했습니다." }

    Write-Step "Pi CLI 설치"
    & $nodeTools.Npm install --global "@mariozechner/pi-coding-agent"
    if ($LASTEXITCODE -ne 0) { throw "Pi CLI 설치에 실패했습니다." }
    $npmRoot = (& $nodeTools.Npm root --global).Trim()
    $piScript = Join-Path $npmRoot "@mariozechner\pi-coding-agent\dist\cli.js"
    if (-not (Test-Path $piScript)) {
        throw "Pi CLI 엔트리 파일을 찾지 못했습니다: $piScript"
    }
    & $nodeTools.Node $piScript --version | Out-Host
    if ($LASTEXITCODE -ne 0) { throw "Pi CLI 실행 확인에 실패했습니다." }

    Write-Step "웹 화면 빌드"
    $frontend = Join-Path $Root "cairn\frontend"
    & $nodeTools.Npm ci --prefix $frontend --ignore-scripts --no-audit --no-fund
    if ($LASTEXITCODE -ne 0) { throw "프론트엔드 의존성 설치에 실패했습니다." }
    & $nodeTools.Npm run build --prefix $frontend
    if ($LASTEXITCODE -ne 0) { throw "프론트엔드 빌드에 실패했습니다." }

    Write-Step "BYOK 모델 설정"
    $model = Read-Required "모델 ID"
    $baseUrl = Read-BaseUrl
    $providerApi = Read-ProviderApi
    $contextWindow = Read-OptionalContextWindow
    $config = [ordered]@{
        version = 1
        model = $model
        baseUrl = $baseUrl
        providerApi = $providerApi
        contextWindow = $contextWindow
        piCliCommand = @($nodeTools.Node, $piScript)
    }
    Write-Utf8NoBom $ConfigPath ($config | ConvertTo-Json -Depth 4)

    Write-Host "`n설정이 완료되었습니다." -ForegroundColor Green
    Write-Host "API 키는 저장되지 않았습니다. 다음 명령으로 시작하면 보안 입력을 요청합니다:"
    Write-Host "  .\tools\run-rabbit.ps1" -ForegroundColor Yellow
}

function ConvertTo-YamlSingleQuoted([string]$Value) {
    return "'" + $Value.Replace("'", "''") + "'"
}

function Confirm-NoTransientPiCredentials {
    if (-not (Test-Path $PiAgentDir)) { return $true }
    try {
        $credentials = @(Get-ChildItem -LiteralPath $PiAgentDir -Filter "models.json" -File -Recurse -Force -ErrorAction Stop)
    }
    catch {
        Write-Warning "Pi credential 파일 존재 여부를 확인하지 못했습니다: $($_.Exception.Message)"
        return $false
    }
    if ($credentials.Count -eq 0) { return $true }
    foreach ($credential in $credentials) {
        Write-Warning "Job 종료가 확인되지 않은 Pi credential을 보존합니다: $($credential.FullName)"
    }
    return $false
}

function Read-ApiKeyIntoEnvironment {
    if (-not [string]::IsNullOrWhiteSpace($env:PI_API_KEY)) {
        return
    }
    $secure = Read-Host "모델 API 키 (화면과 디스크에 저장되지 않음)" -AsSecureString
    $pointer = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
    try {
        $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)
        if ([string]::IsNullOrWhiteSpace($plain)) {
            throw "API 키가 비어 있습니다."
        }
        $env:PI_API_KEY = $plain
    }
    finally {
        if ($null -ne $pointer) {
            [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)
        }
        $plain = $null
        $secure = $null
    }
}

function Invoke-WithoutEnvironmentValues(
    [string[]]$Names,
    [scriptblock]$Action
) {
    $saved = @{}
    foreach ($name in $Names) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name, "Process")
        [Environment]::SetEnvironmentVariable($name, $null, "Process")
    }
    try {
        return & $Action
    }
    finally {
        foreach ($name in $Names) {
            [Environment]::SetEnvironmentVariable($name, $saved[$name], "Process")
        }
    }
}

function New-RuntimeToken {
    $bytes = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    try { $rng.GetBytes($bytes) } finally { $rng.Dispose() }
    return [Convert]::ToBase64String($bytes)
}

function Write-DispatchConfig($Config) {
    $commandJson = ConvertTo-Json -InputObject (@($Config.piCliCommand)) -Compress
    $contextLine = ""
    if ($null -ne $Config.contextWindow) {
        $contextLine = "      PI_MODEL_CONTEXT_WINDOW: " + (ConvertTo-YamlSingleQuoted ([string]$Config.contextWindow)) + "`n"
    }
    $yaml = @"
server: $ServerUrl

runtime:
  execution: local
  worker_healthcheck: startup_only
  max_workers: 1
  max_running_projects: 1
  max_project_workers: 1
  interval: 3
  healthcheck_timeout: 15
  prompt_group: default

tasks:
  decide:
    timeout: 300
    max_steps: 3
  execute:
    timeout: 900
    conclude_timeout: 180

local:
  workspace_root: .rabbit/workspaces
  private_root: .rabbit/private
  completed_action: keep

workers:
  - name: local-pi
    type: pi
    task_types: [decide, execute]
    max_running: 1
    priority: 0
    env:
      PI_CLI_COMMAND_JSON: $(ConvertTo-YamlSingleQuoted $commandJson)
      PI_CODING_AGENT_DIR: $(ConvertTo-YamlSingleQuoted $PiAgentDir)
      PI_MODEL: $(ConvertTo-YamlSingleQuoted ([string]$Config.model))
      PI_BASE_URL: $(ConvertTo-YamlSingleQuoted ([string]$Config.baseUrl))
      PI_PROVIDER_API: $(ConvertTo-YamlSingleQuoted ([string]$Config.providerApi))
      PI_API_KEY: "`${PI_API_KEY}"
$contextLine
"@
    Write-Utf8NoBom $DispatchPath $yaml
}

function Stop-OwnedProcessTree($Process) {
    if ($null -eq $Process) { return $true }
    try { $processId = $Process.Id } catch { return $false }
    try {
        $Process.Refresh()
        # A previously exited wrapper cannot prove that its descendants exited.
        if ($Process.HasExited) { return $false }
    } catch {
        return $false
    }
    $taskkill = Join-Path $env:SystemRoot "System32\taskkill.exe"
    if (-not (Test-Path $taskkill)) { return $false }
    & $taskkill /PID $processId /T /F 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) { return $false }
    try {
        if (-not $Process.WaitForExit(5000)) { return $false }
        $Process.Refresh()
        return $Process.HasExited
    }
    catch {
        return $false
    }
}

function Start-Rabbit {
    if (-not (Test-Path $ConfigPath) -or -not (Test-Path $VenvPython) -or -not (Test-Path $CairnExe)) {
        throw "설정이 없습니다. 먼저 .\tools\run-rabbit.ps1 -Setup 을 실행하세요."
    }
    $config = Get-Content -Raw -Encoding UTF8 $ConfigPath | ConvertFrom-Json
    foreach ($required in @("model", "baseUrl", "providerApi", "piCliCommand")) {
        if ($null -eq $config.$required -or [string]::IsNullOrWhiteSpace([string]$config.$required)) {
            throw "설정 파일의 '$required' 값이 없습니다. -Setup을 다시 실행하세요."
        }
    }
    if (@($config.piCliCommand).Count -lt 1) {
        throw "Pi CLI 실행 설정이 없습니다. -Setup을 다시 실행하세요."
    }
    foreach ($part in @($config.piCliCommand)) {
        if ([string]::IsNullOrWhiteSpace([string]$part)) {
            throw "Pi CLI 실행 설정에 빈 인수가 있습니다. -Setup을 다시 실행하세요."
        }
    }
    if (-not (Test-Path ([string]$config.piCliCommand[0]))) {
        throw "Node.js 실행 파일을 찾지 못했습니다. -Setup을 다시 실행하세요."
    }
    if (@($config.piCliCommand).Count -gt 1 -and -not (Test-Path ([string]$config.piCliCommand[1]))) {
        throw "Pi CLI 엔트리 파일을 찾지 못했습니다. -Setup을 다시 실행하세요."
    }

    Protect-RuntimeDirectory $StateDir
    $script:LauncherLock = Enter-LauncherLock
    Assert-NoOrphanedRabbitProcesses
    Protect-RuntimeDirectory -Path $PiAgentRoot -Recursive
    Protect-RuntimeDirectory -Path $PrivateDir -Recursive
    Protect-RuntimeDirectory -Path $RuntimeDir -Recursive
    if (-not (Confirm-NoTransientPiCredentials)) {
        throw "보존된 Pi credential이 있습니다. child/grandchild와 Job 종료를 수동 확인한 뒤 해당 attempt 디렉터리와 소유권 기록을 제거하세요."
    }
    Write-DispatchConfig $config
    New-Item -ItemType Directory -Path (Join-Path $StateDir "workspaces") -Force | Out-Null
    New-Item -ItemType Directory -Path $PrivateDir -Force | Out-Null
    $credentialCleanupAllowed = $true

    Push-Location $Root
    try {
        # Every environment value acquired below is covered by this finally,
        # including migration and early process-start failures.
        Read-ApiKeyIntoEnvironment
        $env:CAIRN_INTERNAL_TOKEN = New-RuntimeToken
        $env:CAIRN_DISPATCHER_INTERNAL_API = "1"
        $env:CAIRN_DISPATCHER_INTERNAL_HOST = "127.0.0.1"
        $env:CAIRN_DISPATCHER_INTERNAL_PORT = "8989"
        $env:CAIRN_DISPATCHER_INTERNAL_URL = $DispatcherUrl
        $env:CAIRN_DISPATCHER_INTERNAL_TOKEN = New-RuntimeToken
        $env:CAIRN_RUNTIME_ROOT = $RuntimeDir

        Write-Step "데이터베이스 준비"
        $migrateExit = Invoke-WithoutEnvironmentValues -Names @("PI_API_KEY") -Action {
            & $CairnExe migrate --db-path $DatabaseRelativePath | Out-Host
            return $LASTEXITCODE
        }
        if ($migrateExit -ne 0) { throw "데이터베이스 준비에 실패했습니다." }

        Write-Step "Rabbit 시작"
        $server = $null
        $dispatcher = $null
        try {
            # Persist an incomplete-launch sentinel before either child can exist.
            # A forcibly terminated launcher therefore cannot let the next run scrub
            # credentials until an operator has verified the orphan state.
            $credentialCleanupAllowed = $false
            Write-OwnedProcessRecord $null $null
            $server = Invoke-WithoutEnvironmentValues -Names @("PI_API_KEY") -Action {
                Start-Process -FilePath $CairnExe -ArgumentList @(
                    "serve", "--host", "127.0.0.1", "--port", "8000",
                    "--db-path", $DatabaseRelativePath
                ) -WorkingDirectory $Root -NoNewWindow -PassThru
            }
            Write-OwnedProcessRecord $server $null
            $dispatcher = Start-Process -FilePath $CairnExe -ArgumentList @(
                "dispatch", "--config", ".rabbit\dispatch.windows.yaml"
            ) -WorkingDirectory $Root -NoNewWindow -PassThru
            Write-OwnedProcessRecord $server $dispatcher
            [Environment]::SetEnvironmentVariable("PI_API_KEY", $null, "Process")

            $ready = $false
            for ($attempt = 0; $attempt -lt 60; $attempt++) {
                $server.Refresh()
                $dispatcher.Refresh()
                if ($server.HasExited) { throw "Rabbit Server가 시작 중 종료되었습니다 (코드 $($server.ExitCode))." }
                if ($dispatcher.HasExited) { throw "Rabbit Dispatcher가 시작 중 종료되었습니다 (코드 $($dispatcher.ExitCode))." }
                try {
                    $response = Invoke-WebRequest -Uri $ServerUrl -UseBasicParsing -TimeoutSec 2
                    if ($response.StatusCode -eq 200) { $ready = $true; break }
                } catch { }
                Start-Sleep -Milliseconds 500
            }
            if (-not $ready) { throw "Rabbit Server 준비 시간이 초과되었습니다." }

            Invoke-WithoutEnvironmentValues -Names @(
                "PI_API_KEY",
                "CAIRN_INTERNAL_TOKEN",
                "CAIRN_DISPATCHER_INTERNAL_TOKEN"
            ) -Action { Start-Process $ServerUrl } | Out-Null
            Write-Host "Rabbit이 실행 중입니다: $ServerUrl" -ForegroundColor Green
            Write-Host "프로젝트 중지는 화면의 '중지'를 사용하세요. Rabbit 종료는 Ctrl+C입니다."
            Write-Host "중지된 프로젝트는 다음 실행에서 자동 재개되지 않으며, 저장된 기록은 그대로 남습니다."

            while ($true) {
                Start-Sleep -Seconds 1
                $server.Refresh()
                $dispatcher.Refresh()
                if ($server.HasExited) { throw "Rabbit Server가 종료되었습니다 (코드 $($server.ExitCode))." }
                if ($dispatcher.HasExited) { throw "Rabbit Dispatcher가 종료되었습니다 (코드 $($dispatcher.ExitCode))." }
            }
        }
        finally {
            Write-Host "`nRabbit이 시작한 프로세스를 종료합니다. 저장된 DB, 작업 공간, 기록은 유지됩니다."
            $dispatcherStopped = Stop-OwnedProcessTree $dispatcher
            $serverStopped = Stop-OwnedProcessTree $server
            $credentialCleanupAllowed = $dispatcherStopped -and $serverStopped
            if ($credentialCleanupAllowed -and (Confirm-NoTransientPiCredentials)) {
                Remove-OwnedProcessRecordIfStopped $server $dispatcher
            }
            else {
                $credentialCleanupAllowed = $false
                Write-UnconfirmedShutdownRecord $server $dispatcher
                Write-Warning "Rabbit 또는 Worker Job 종료를 모두 확인하지 못해 Pi credential 파일과 소유권 기록을 보존합니다. 수동 확인이 필요합니다."
            }
            foreach ($secretName in @(
                "PI_API_KEY",
                "CAIRN_INTERNAL_TOKEN",
                "CAIRN_DISPATCHER_INTERNAL_TOKEN",
                "CAIRN_RUNTIME_ROOT"
            )) {
                [Environment]::SetEnvironmentVariable($secretName, $null, "Process")
            }
        }
    }
    finally {
        foreach ($secretName in @(
            "PI_API_KEY",
            "CAIRN_INTERNAL_TOKEN",
            "CAIRN_DISPATCHER_INTERNAL_TOKEN",
            "CAIRN_RUNTIME_ROOT"
        )) {
            [Environment]::SetEnvironmentVariable($secretName, $null, "Process")
        }
        Pop-Location
    }
}

try {
    if ($Setup) {
        Invoke-Setup
    }
    else {
        Start-Rabbit
    }
}
finally {
    if ($null -ne $script:LauncherLock) {
        $script:LauncherLock.Dispose()
        $script:LauncherLock = $null
    }
}
