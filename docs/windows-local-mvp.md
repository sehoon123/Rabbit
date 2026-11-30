# Windows 로컬 MVP 실행

이 문서는 Windows에서 Rabbit을 로컬 Pi CLI Worker 하나로 실행하는 절차를 설명합니다. 이 구성은 같은 Worker를 `Decide`와 `Execute`에 사용하며, 동시에 프로젝트 하나와 Worker 프로세스 하나만 실행합니다.

> 현재 구현은 macOS에서 결정론적 오프라인 테스트와 프런트엔드 빌드까지 검증했습니다. 실제 Windows 호스트, 실제 모델 제공자, 브라우저 전체 흐름은 아직 수동 검증이 필요합니다.

## 1. 최초 설정

저장소 루트에서 Windows PowerShell 5.1 또는 PowerShell 7을 열고 다음 명령을 실행합니다. launcher는 Windows PowerShell 5.1에서도 한글을 동일하게 해석하도록 UTF-8 BOM으로 저장되어 있습니다.

```powershell
.\tools\run-rabbit.ps1 -Setup
```

설정 과정은 다음 작업을 수행합니다.

- Python 3.12 이상을 후보별로 실행 확인하고, 지원 버전이 없을 때만 `winget`으로 Python 3.12를 설치합니다. Node.js LTS도 필요할 때 설치합니다.
- `.rabbit\venv`에 Rabbit Python 환경을 만듭니다.
- Pi CLI와 프런트엔드 의존성을 설치하고 웹 화면을 빌드합니다.
- 모델 ID, Base URL, Pi API 형식, 선택적 context window를 입력받습니다.
- `.rabbit` 루트의 상속 및 기존 명시적 ACL을 정리합니다.
- 비밀이 아닌 설정만 `.rabbit\config.json`에 저장합니다.

API 키는 설정 단계에서 입력받거나 파일에 저장하지 않습니다. 실행할 때마다 보안 입력으로 받습니다.

PowerShell 실행 정책이 로컬 스크립트를 막는 경우 현재 창에만 적용되는 정책을 설정한 뒤 같은 명령을 다시 실행할 수 있습니다.

```powershell
Set-ExecutionPolicy -Scope Process Bypass
.\tools\run-rabbit.ps1 -Setup
```

## 2. Rabbit 시작

```powershell
.\tools\run-rabbit.ps1
```

launcher는 API 키를 받기 전에 `.rabbit\private`, `.rabbit\pi-agent`, `.rabbit\.runtime`의 기존 파일까지 ACL을 재귀 검사하여 현재 사용자와 Windows `SYSTEM`만 허용되는지 확인합니다. 이 검사가 실패하면 시작하지 않습니다.

1. 모델 API 키를 보안 입력에 붙여 넣습니다.
2. Server와 Dispatcher가 준비되면 브라우저가 `http://127.0.0.1:8000`을 엽니다.
3. 처음 사용하는 경우 로컬 계정을 등록합니다.
4. 프로젝트를 만들고 실제 도구가 필요한 Step을 실행합니다.

API 키는 Rabbit 설정 파일이나 Pi 명령줄 인수에 포함되지 않습니다. Pi가 custom provider를 읽는 각 프로세스 시도 동안에만 checkout별 ACL 제한 경로 `.rabbit\pi-agent\local-pi\attempts\<attempt-id>\models.json`에 기록합니다. Dispatcher의 정확한 configured-command `--help` 시작 탐지도 일반 Worker와 같은 Windows Job 격리 경로를 사용하며, Job 비움이 확인되지 않으면 탐지를 실패로 처리하고 해당 attempt credential을 보존합니다. Worker target이 시작된 뒤에는 해당 Windows Job이 비었다는 확인 전까지 해당 시도 파일을 보존하며, 다음 시도는 새 디렉터리를 사용합니다. Dispatcher만 Job 비움을 직접 확인한 시도의 credential을 제거합니다. launcher는 `taskkill.exe /T /F` 성공과 Server/Dispatcher root 종료만으로 보존된 Worker credential을 지우지 않습니다. 파일이 하나라도 남으면 소유권 기록도 보존하고, 운영자가 child/grandchild와 Job을 확인하여 attempt 디렉터리와 소유권 기록을 명시적으로 제거할 때까지 재실행을 거부합니다. checkout별 launcher lock과 `.rabbit\launcher-owned-processes.json` 소유권 기록은 두 번째 실행이 활성 또는 소유권이 불명확한 Dispatcher의 파일을 지우지 못하게 합니다. 이전 launcher가 강제 종료되어 프로세스 또는 시작 중단 기록이 남아 있으면 새 실행은 credential 정리 전에 중단합니다. 부모 PowerShell의 API key와 내부 token은 child 종료 확인 여부와 무관하게 항상 지웁니다.

Worker 이름, 유형, Pi backend, 환경과 실행 명령은 호스트의 Dispatcher YAML에서만 변경합니다. 로그인한 브라우저 설정 화면은 enable 상태, task 유형, 동시 실행 수와 우선순위 같은 scheduling 값만 변경할 수 있습니다. `PI_CLI_COMMAND_JSON`은 단일 실행 파일 또는 `[interpreter, host-absolute-entry-point]` 형식만 지원합니다. Windows 경로는 drive 또는 UNC share까지 포함해 완전히 지정해야 합니다. `-m` module, `-e`, current-drive-relative/상대 entry point와 상대 `PATH` 항목은 프로젝트 작업 디렉터리에 따라 다른 코드를 실행할 수 있으므로 시작 탐지 전에 거부합니다. 성공한 탐지의 canonical 명령은 Worker별로 고정하여 이미 승인된 task가 이후 재탐지 중 다른 실행 파일을 선택하지 못하게 합니다.

긴 모델 프롬프트, Decide context, graph snapshot은 Windows 명령줄이나 시스템 공용 temp에 두지 않습니다. Rabbit은 launcher가 ACL을 제한한 checkout별 `.rabbit\private` 아래에 시도별 파일을 기록하고 Pi의 `@파일` 입력으로 전달한 뒤 각 프로세스 시도 종료 시 제거합니다. launcher는 `CAIRN_RUNTIME_ROOT`를 `.rabbit\.runtime`으로 고정하여 recovery journal과 진단 spool이 다른 상속 ACL 경로로 빠지지 않게 합니다.

## 3. 결과와 실제 도구 기록 확인

프로젝트 화면에서 다음 위치를 확인합니다.

- **프로젝트 상세 → 저장된 판단 및 실행 기록**: Decide와 Execute 전체 기록
- **Step 상세 → 이 Step의 실행 기록**: Fact를 만들지 못한 실패 또는 중지 시도 포함
- **Fact 상세 → 이 Fact를 만든 실행 기록**: 해당 Fact의 producer execution
- **실행 기록 탭 → 실제 도구 실행 기록**: 저장된 기록 전체

각 기록은 도구 이름, 입력 인수, 실행 결과, 오류 여부, 실행 시간, timeout 또는 cancellation 상태를 표시합니다. 민감한 키 이름, authorization 값, 알려진 credential 값은 저장 전에 가립니다. quoted/escaped assignment가 모호하면 검사한 물리 줄 전체를 가리고, complete quoted JSON member와 JSON-escaped key도 정규화합니다. bounded text field에 설정된 exact credential이 들어 있거나 구조 redaction 결과가 exact credential을 다시 만들면 field 전체를 credential과 충돌하지 않는 안전한 표식으로 바꿉니다. tool data의 숫자도 canonical JSON 표기를 credential과 비교하여 같은 표식으로 바꿉니다. sensitive object member, truncation, 빈 외부 identifier에도 같은 검증된 표식을 사용합니다. `decide`, `execute`, `execute_conclude`, `execute_conclude_format` 같은 Rabbit protocol phase label은 외부 free text가 아니므로 허용 집합을 검증한 뒤 redaction하지 않습니다. 두 번의 bounded 구조 redaction을 적용하므로 capture와 restore는 같은 고정점 bytes를 만듭니다. private spool은 execution별 현재 메타데이터와 trace를 하나의 레코드로 원자 교체합니다. 교체와 읽기는 checkout별 publication lock으로 조정하며, 업로드 가능 상태로 봉인된 세대는 다른 bytes로 교체하지 않습니다. spool은 symlink를 따르지 않고 현재 경로와 연 descriptor가 같은 단일-link 일반 파일인지 확인하여 4 KiB header + 256 KiB의 비어 있지 않은 trace + 구분자까지만 읽습니다. trace 기록은 최대 256 KiB, 실행당 최대 64개 도구 호출, 최대 8개 phase로 제한됩니다.

실행 기록은 **진단 전용**입니다. 다음 권한을 갖지 않습니다.

- Fact 또는 Finding 생성
- Step 또는 프로젝트 예약
- replay 또는 자동 재개
- 보고서 근거

동일한 execution에 같은 bytes를 다시 제출하면 기존 Artifact를 반환합니다. 다른 bytes는 충돌로 거부합니다. Server는 execution이 terminal 상태가 된 뒤에만 기록을 받습니다. 명령 receipt가 불확실하면 Dispatcher는 bounded/redacted trace를 private recovery spool에 **미봉인 상태**로 보존합니다. 별도 진단 sweep은 이 bytes를 업로드하지 않습니다. 같은 execution의 authoritative recovery만 기존 phase를 병합한 뒤 최종 세대를 봉인할 수 있습니다. 봉인된 Decide 또는 Execute 기록의 PUT이 전송 오류로 실패하면 별도 bounded 진단 sweep이 authority journal을 열지 않고 다시 제출합니다. 기록 저장은 프로젝트 revision이나 event sequence를 변경하지 않습니다.

## 4. 중지와 재시작

### 프로젝트 중지

프로젝트 화면의 **중지**를 누릅니다. Server Stop이 먼저 향후 예약을 차단하고 Dispatcher cancellation을 전달합니다. Windows 로컬 Worker는 격리된 신뢰 경로의 bootstrap을 사용하며, kill-on-close Job Object 생성과 할당이 성공하기 전에는 Pi를 시작하지 않습니다. Job 할당 뒤 최종 admission과 cancellation/lease 상태를 다시 확인하고, Stop이 먼저 확인되면 bootstrap release token을 보내지 않습니다. Job containment를 설정할 수 없으면 안전하게 시작을 거부합니다. 정상 종료 유예 후에도 남은 Rabbit 시작 프로세스 트리는 Job Object로 종료하고, Job 종료 API 자체가 실패한 경우에만 절대 경로의 `taskkill.exe /T /F`를 보조 수단으로 사용합니다.

중지는 다음 데이터를 삭제하지 않습니다.

- `.rabbit\rabbit.db`
- `.rabbit\workspaces`
- recovery 상태
- 저장된 Fact, Finding, Artifact, 실행 기록

### Rabbit 자체 종료

Rabbit을 실행한 PowerShell에서 `Ctrl+C`를 누릅니다. launcher가 시작한 Server와 Dispatcher 프로세스 트리를 종료하지만 저장 데이터는 유지합니다.

### 재시작 후 확인

```powershell
.\tools\run-rabbit.ps1
```

중지된 프로젝트는 자동으로 재개되지 않습니다. 프로젝트를 열어 기존 Fact와 이미 저장된 실행 기록을 확인할 수 있습니다. Stop 뒤 남은 **봉인된** 진단 spool은 Worker phase나 recovery authority를 재개하지 않고 별도 진단 업로드만 수행할 수 있습니다. trace는 recovery journal의 atomic replace와 지원되는 directory sync가 성공하여 같은 실행의 Worker phase를 다시 시작할 수 없는 상태가 확인된 뒤에만 봉인됩니다. 미봉인 spool은 부분 bytes가 최종 Artifact를 선점하지 않도록 자동 업로드되지 않습니다. authoritative Worker recovery가 새 phase를 실제로 병합한 경우에만 이를 봉인할 수 있으며, receipt-only recovery는 이미 봉인된 generation만 업로드합니다. 프로젝트 삭제나 영구 중지 등으로 병합할 수 없는 미봉인 기록이 새 진단 기록을 막지 않도록, spool은 미봉인 기록을 최대 768개까지 보존하고 한도에서는 가장 오래된 미봉인 기록부터 폐기합니다. 한도를 판정할 때 각 record의 canonical header, identity, 비어 있지 않은 payload, 크기, 전체 payload hash와 no-link 파일 identity를 검증하며, 한 항목이라도 완전히 검증할 수 없으면 새 미봉인 기록의 게시는 보수적으로 거부합니다. 이 정책은 진단 데이터에만 적용되며 DB, workspace, recovery 상태, Fact와 Finding에는 영향을 주지 않습니다.

## 5. 수동 Windows 인수인계 점검표

아래 항목은 실제 Windows 호스트에서 확인해야 합니다.

1. 경로에 공백, `&`, 괄호, 한글이 있는 checkout에서 `-Setup`이 완료되는가?
2. API 키가 `.rabbit\config.json`, `.rabbit\dispatch.windows.yaml`, process command line에 나타나지 않는가?
3. BYOK 모델로 Pi가 실제 도구를 한 번 실행하고 결과를 반환하는가?
4. 프로젝트, Step, Fact inspector에서 같은 execution의 기록을 확인할 수 있는가?
5. 실행 중 **중지** 후 child와 grandchild 프로세스가 모두 종료되는가?
6. DB, workspace, recovery, trace가 유지되는가?
7. Rabbit 재시작 후 중지된 프로젝트가 자동으로 실행되지 않는가?
8. 재시작 후 저장된 실행 기록을 다시 열 수 있는가?
9. launcher를 강제 종료한 뒤 새 launcher가 orphan 확인 전에 credential 파일을 지우지 않고 안전하게 중단하는가?
10. `.rabbit\private`, `.rabbit\pi-agent`, `.rabbit\.runtime`의 재사용 ACL과 정상/실패 후 시도별 파일 정리가 유지되는가?

실제 provider 호출이나 Windows 수동 점검을 수행하기 전까지 이 구현을 Windows 또는 real-model acceptance로 간주하면 안 됩니다.
