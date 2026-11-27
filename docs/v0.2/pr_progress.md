# Rabbit v0.2 PR 진행표

PR 번호와 선행 조건은 가이드 `06_IMPLEMENTATION_BACKLOG.md`와 `contracts/traceability.json`을 따른다. 이 표는 로컬 작업의 상태이며, PR을 생성하거나 게시하지 않았다. 원본 기준선 실패는 통과로 바꾸지 않고 PR-01 결과에 포함했다.

| PR | 단계 | 선행 PR | 상태 | 근거 또는 미실행 범위 |
|---|---|---|---|---|
| PR-01 | R0 | 없음 | `complete` | 원본 잠금, 가이드 검사, B0/B1/B2, 합성 투영 시험과 프런트엔드 빌드를 기록했다. B0는 원본 parser/oracle 충돌 1건을 포함한다. Windows와 live gate는 `not_run`이다. |
| PR-02 | R1 | 01 | `in_progress` | migration/storage/legacy 격리, Project 생성 replay, Hint의 K/event/receipt 원자성, bounded Project status receipt/CAS를 구현했다. 나머지 strict mutation과 Artifact API가 없어 parent promotion은 차단돼 있다. |
| PR-03 | R1 | 02 | `not_started` | Decide 실행과 스케줄러를 변경하지 않았다. S0 offline scripted sample은 test-only이며 PR-03 구현이 아니다. 다음 production automation 단위로 immutable snapshot + atomic PlanDelta + consumed-K를 우선한다. |
| PR-04 | R1 | 02 | `not_started` | R0에서 기존 `confirmed` 투영을 관찰했다. 독립 검증 상태나 보고서 게이트는 추가하지 않았다. |
| PR-05 | R1 | 02, 03 | `in_progress` | 기존 receipt-backed runtime-terminal producer/event-only recovery에 bounded Project status receipt/CAS를 추가했다. Commit `43e3b9d`는 authenticated actor + stable key + expected project epoch, replay metadata, no-op receipt, stop/revocation/Step fence 원자성, clean resume guard와 completion/reopen epoch ABA closure를 구현했다. 첫 GPT-6.2 Sol review는 same-view response-loss path, 두 번째는 A/B/list navigation과 auth-before-receipt recovery, 세 번째는 protected cookie race와 auth-confirm/draft refresh path, 네 번째는 auth-router cookie ownership과 boot/refresh/delete/load/toast generation path로 block했다. Follow-ups는 cookie-neutral protected/me/password rejection, register/login create + logout clear ownership, App-level auth probe single-flight, actor/project별 retained refresh registry, auth-fenced Delete와 list/detail generation guard를 구현했다. DB session expiry는 sliding extension하지만 browser cookie는 register/login의 fixed Max-Age cap을 유지한다. Focused backend 98 pass, auth middleware/router 38 pass, frontend 25 pass, temporary-output production build, network-denied full 520 pass/known parser-oracle fail 1건이다. 다섯 번째 exact-model re-review는 `pending`이며 accepted를 주장하지 않는다. 실제 browser multi-user/mounted React 검증은 `not_run`이다. `cleanup_confirmed` producer, trusted reconciliation, 자동 reclaim, Decide identity, late lifecycle reconciliation은 여전히 `not_run`/blocker이며 PR-05/R1 완료를 주장하지 않는다. |
| PR-06 | R2 | 01, 05 | `in_progress` | 단위 label `R2/PR-06 LocalProcess cancellation owner safety`. `communicate()`만 process/group signal과 root reap을 소유하고 cancel/kill은 즉시 반환하는 비동기 request가 됐다. `fc92141` 뒤 waitid capability/root ownership을 명시적으로 추적해 signal 직전 WNOWAIT preflight, unsupported waitid의 bounded `Popen.wait()` fallback, ownership 상실의 fail-closed signal 금지, POSIX signal 상수 없는 root fallback을 추가했다. Root reap 뒤 cached PID/PGID를 사용하지 않으며 clean EOF와 잔존 수를 보수적으로 보고한다. Execute control outcome의 receipt-backed `runtime_terminal` producer와 event-only scheduler 보정은 구현됐고 GPT-6.1 Sol 최종 재리뷰에서 bounded foundation이 accepted됐다. Native Windows 검증은 아니다. Reuse-safe root-exit supervisor, 실제 Windows Job/native, Docker daemon/child certainty, `cleanup_confirmed` producer/provider/target은 `not_run`이다. |
| PR-07 | R3 | 05, 06 | `not_started` | SDK sidecar 추가 없음. |
| PR-08 | R3 | 07 | `not_started` | Pi/provider 연결이나 기본 adapter 변경 없음. |
| PR-09 | R4 | 03, 05, 08 | `not_started` | 실행 중 Fact 제출 경로 변경 없음. |
| PR-10 | R4 | 03, 05, 06, 09 | `not_started` | 병렬 자동 실행을 변경하거나 검증하지 않았다. |
| PR-11 | R5 | 05, 08, 10 | `not_started` | 대상 로그인이나 계정 세션 연동 없음. |
| PR-12 | R5 | 04, 05, 08 | `not_started` | Burp 연결이나 증거 가져오기 구현 없음. |
| PR-13 | R6 | 01–12 | `not_started` | 라이브 평가, 동시 실행 확대, 배포 없음. |

## 현재 automation 우선순위와 다음 작업

1. [automation architecture](automation_architecture.md)를 caller-facing contract로 사용해 S1/PR-03 immutable Decide snapshot, consumed-K acknowledgement와 atomic PlanDelta를 구현한다. S0의 두 GPT-6.2 timing/digest/isolation review finding은 보정했지만 final acceptance를 주장하지 않는다.
2. S1은 PR-03 immutable Decide snapshot, atomic `PlanDelta`, consumed-K와 lost-notification recovery다. Platform status CAS는 `in_progress`와 fifth-review `pending`을 유지하지만 이 순서에서는 뒤로 미뤘다.
3. S2는 SDK-first가 아니라 controlled managed-CLI live Fact와 finish의 existing-owned-Fact-or-one-final-Fact invariant다. 기존 PR-09 선행 조건/release gate를 충족했다고 보지 않으며 구현 전에 backlog mapping을 조정한다.
4. 이후 resource/dependency admission, context view, managed-CLI/SDK parity 순으로 측정한다. prompt/model-visible context/tool-schema digest parity가 성립하지 않으면 B1은 `not_run`이다.

S0 검증은 focused mock end-to-end `22 passed`, network-denied full `526 passed`와 보존된 parser/oracle known failure `1 failed`, test module compile과 `git diff --check` pass다. 두 GPT-6.2 timing/digest/isolation review에서 확인된 finding은 absolute deadline, `wait()` snapshot, cutoff-before-status-read와 회귀로 보정했지만 final acceptance를 주장하지 않는다. 실제 provider/network/target, CTF solve-rate, 반복 분포, production latency/performance와 managed-CLI/SDK parity는 `not_run`이다. S0는 두 개의 offline scripted sample에서 Rabbit `completed`와 external accepted/rejected verdict 분리 및 deadline 뒤 completed의 censored 처리를 검증할 뿐 성능 향상이나 PR 완료를 주장하지 않는다.

실행 명령과 실제 결과는 [R0 기준선](baseline_report.md)에 있다. 자율 침투 실행, 익스플로잇과 대상 접근 관련 구현은 이 작업 범위에 넣지 않았다.
