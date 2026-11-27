# Rabbit v0.2 개발 상태

마지막 갱신: 2026-11-27T12:57:56Z

기준 원본: `bbb66eb8197fb667089509463a3a523abc9b15aa`

R0 branch: `dot/r0-v02` at `3a8cd27`

Latest WIP implementation: process observation `013b43b` + safety fix `54e6c3e` + cancellation owner fix `fc92141` + waitid ownership/portability fix 단위

이 문서는 현재 구현, 검증, 리뷰와 남은 작업의 기준이다. 이후 각 개발 단위는 코드·테스트와 함께 이 문서를 갱신한다. `implemented`는 코드가 있다는 뜻이며, `reviewed`와 `live_verified`를 대신하지 않는다.

## 현재 판정

- R0: `complete`
- R1: `in_progress`
- Parent promotion: `blocked`
- 원격 push: `not_done`
- 제품 전체 완료: `not_complete`

Promotion을 막는 현재 항목은 실제 supervisor 관측을 만드는 runtime 연동, trusted reconciliation, automatic reclaim, Decide identity/snapshot, Project status receipt/CAS다. Windows native와 실제 provider/target/Burp 검증도 남아 있다.

## 단계별 진행

| 단계 / PR | 상태 | 완료한 범위 | 남은 범위 |
|---|---|---|---|
| R0 / PR-01 | `complete` | source pin, 환경·lock hash, B0/B1/B2 baseline, frontend build, synthetic Finding projection fixture | Windows와 live gate는 R2/R3/R5에서 수행 |
| R1 / PR-02 | `in_progress` | versioned additive migration, schema checksum, explicit migration, legacy 격리, receipts/events/artifacts storage, RFC 8785 hash, Project 생성 receipt, Hint K/event/receipt | 나머지 operator mutation receipt/revision, status CAS, Artifact API |
| R1 / PR-03 | `not_started` | 없음 | Decide input snapshot K/P/E, acknowledgement, lost-notification recovery |
| R1 / PR-04 | `not_started` | candidate migration 기반과 confirmed/verified 구분 fixture | verification endpoint, subject hash CAS, UI/export gate |
| R1 / PR-05 | `in_progress` | Execute claim, heartbeat, release, conclude fence; durable claim/commit keys; stale-write fence; response-loss recovery; lease expiry; stop/resume epoch fence; host-only receipt-backed `runtime_terminal`/`cleanup_confirmed` 수신과 historical tuple fence | 실제 supervisor producer, trusted reconciliation, automatic reclaim, Decide identity, late lifecycle reconciliation |
| R2 / PR-06 | `in_progress` | POSIX LocalProcess의 communicate 단일 signalling/reap owner, 비동기 cancel/kill request, clean EOF 관측, bounded TERM→KILL, container exec/stream 보수적 관측 | root-exit child를 reuse-safe하게 소유하는 supervisor, Windows Job/process tree, container child certainty, lifecycle event producer integration |
| R3 이후 | `not_started` | 기존 Pi CLI baseline 보존 | SDK sidecar, parity, live Fact, auth/evidence/Burp, 평가 |

## 완료된 개발 단위

| Commit | 단위 | 검증 | 독립 리뷰 |
|---|---|---|---|
| `8132d87`, `02021b3`, `3a8cd27` | R0 source·환경·baseline 보고 | B0 92 pass/1 known fail, B1 7 pass, B2 25 pass, frontend build pass | 직접 검증 |
| `978ddcf`–`b4c2082` | additive migration과 receipt 기반 | 당시 full suite 375 pass/1 known fail | GPT-6.1 Sol: 기반 사용 가능, strict route 연결 전 promotion 차단 |
| `0fa2e4f`, `c6ec352` | Project 생성 idempotency와 삭제 tombstone | 동시 same-key, rollback, response-loss replay, frontend build | GPT-6.1 Sol: accepted |
| `c3c6e79`, `21338a3` | Hint K/event/receipt와 retry 안내 범위 | backend 384 pass/1 known fail, frontend 11 pass | GPT-6.1 Sol: accepted |
| `f492e10`, `83fff9b` | Execute claim과 원본 receipt replay | claim tests 7 pass, full 390 pass/1 known fail | GPT-6.1 Sol: accepted |
| `bb8c9aa`, `faeeb0e`, `efc98b1` | Heartbeat/release fence와 durable claim recovery | full 418 pass/1 known fail, Compose config pass | GPT-6.1 Sol: accepted after persistence/rejection fixes |
| `79b8d4d`, `1621eae` | Conclude atomic commit과 durable commit recovery | full 436 pass/1 known fail | GPT-6.1 Sol: accepted |
| `e64c26f`, `7b912a5` | Lease expiry와 Project stop/resume epoch fence | lifecycle 15 pass, full 451 pass/1 known fail | GPT-6.1 Sol: accepted |
| `70d0d9e`, `0924441`, `b86807b` | host-only runtime lifecycle event receipt, monotonic runtime sequence, cleanup false→true와 resume/quarantine 경계, cleanup constant exact-type 검증 | lifecycle/event/server focused 66 pass; type regression 12 pass; offline full 463 pass/1 known fail | GPT-6.1 Sol: accepted |

### R2/PR-06 POSIX process cleanup observation 단위

- 단위 label: `R2/PR-06 LocalProcess cancellation owner safety`
- 구현 상태: `cancel(reason)`과 `kill()`은 lock 보호 request/event만 기록하고 즉시 반환한다. `communicate()` thread만 root/group을 probe·signal하고 root를 reap하며, 짧은 interruptible slice로 cancel/force/timeout을 관측한다. Cancel/timeout은 bounded TERM→KILL, kill request는 즉시 KILL을 요청한다. Root wait/reap 성공 뒤에는 cached PID/PGID를 probe하거나 signal하지 않는다. 이 비동기 request 처리가 기존 synchronous cancel/kill 대비 명시적 semantic change다.
- ownership 상태: waitid capability와 root ownership을 명시적으로 추적한다. waitid 사용 가능 시 cached group signal 직전에 WNOWAIT preflight를 수행하고, `ECHILD` 또는 예상하지 못한 waitid 오류는 ownership을 영구 상실한 것으로 처리해 cached PID/PGID와 root fallback signal을 모두 금지한다. `ENOSYS`/`EINVAL`/`ENOTSUP` 또는 waitid attribute 부재는 단일 `communicate()` owner의 bounded `Popen.wait()` fallback으로 영구 전환한다. Group signal 상수는 group branch 안에서만 평가하며 unavailable/unknown group은 `Popen.terminate()`/`kill()`을 직접 사용한다.
- 관측 상태: stdout/stderr reader가 각각 clean EOF를 보고 thread가 끝난 경우만 `pipes_drained=true`다. Reap 뒤 group probe를 금지하므로 reuse-safe supervisor 없이 `processes_remaining=0`을 추정하지 않고, normal root exit와 root-exit child 모두 `None`으로 남긴다. Ownership 상실도 `reaped=false`, `processes_remaining=None`으로 보수적으로 보고한다. Root-exit child의 pipe 관측도 clean EOF가 없으면 false다.
- ManagedProcess 상태: Docker exec exit code와 stream exhaustion을 실제 관측한 경우만 root/stream 관측을 true로 보고하며 child/sibling cleanup은 확정하지 않는다.
- 기존 구현 commit: `013b43b`; PGID/FD/pipe evidence safety fix: `54e6c3e`; cancellation owner fix: `fc92141`. waitid ownership/portability fix와 이 status 갱신은 현재 단일 commit 범위이며 자체 SHA를 미리 기입하지 않는다.
- 검증: network-denied focused process/local/runtime/cancellation `62 passed`, `0 failed`, `0 skipped`; network-denied full `482 passed`, 아래 known failure `1 failed`, `0 skipped`.
- 독립 리뷰: 최신 Sol re-review `ae77bc94`는 `fc92141`을 waitid ownership/runtime fallback, signal portability, finite fixture 문제로 `blocked` 판정했다. 해당 findings 수정 재리뷰는 `pending`이다.
- 다음 action: waitid ownership/portability fix 재리뷰 후, root-exit child를 reuse-safe하게 소유할 supervisor wrapper/OS primitive를 별도 설계한다. 실제 관측이 없는 lifecycle event producer는 연결하지 않는다.

`known fail`은 원본 parser와 기존 oracle의 충돌이다.

```text
test_parse_json_output_prefers_final_fenced_payload_over_prose_object
ValueError: ambiguous JSON outside response fence
```

Assertion이나 parser를 통과 목적으로 약화하지 않았다.

## 다음 작업 순서

1. 실제 host process supervisor가 관측한 종료/pipe drain만 caller-owned key와 정확한 execution tuple로 새 endpoint에 제출하도록 연결한다.
2. Cleanup과 외부 효과 reconciliation을 분리한다. Cleanup만으로 uncertain/cancelled Step의 `reconciliation_required`를 지우지 않는다.
3. Verification/reconciliation 근거가 있는 Step만 quarantine에서 해제한다.
4. Automatic reclaim은 cleanup과 reconciliation 근거가 모두 확정된 뒤 별도 단위로 구현한다.
5. Project status endpoint에 actor·idempotency·expected revision을 적용한다.
6. PR-03 Decide snapshot과 acknowledgement를 구현한 뒤 Decide identity를 연결한다.

## 최근 검증

- Network-denied process/local/runtime/cancellation focused: `62 passed`, `0 failed`, `0 skipped`
- Network-denied full `cairn/tests`: `482 passed`, 아래 원본 known failure `1 failed`, `0 skipped`
- Process observation tests: `19 passed`; fake-only ENOSYS fallback, missing waitid attribute, ECHILD/unexpected-error fail-closed, missing SIGKILL root fallback, concurrent cancel ordering, before/after request, timeout/read-error evidence를 포함
- TaskCancellation/HeartbeatLease regression은 focused `test_runtime_logic.py`의 `6 passed`에 포함
- 이전 lifecycle/event/server focused: `66 passed`
- 이전 cleanup exact-type regression: `12 passed`
- Independent review: 최신 Sol `ae77bc94`의 `fc92141` review는 `blocked`; 이 fix 재리뷰는 `pending`; 이전 `70d0d9e` + `0924441`은 GPT-6.1 Sol `accepted`

## 실행하지 않은 검증

- `not_run`: 실제 process supervisor가 생성한 `runtime_terminal`/`cleanup_confirmed`; 이 단위는 event producer나 endpoint caller를 추가하지 않음
- `not_run`: runtime supervisor/client integration
- `not_run`: root-exit child를 reuse-safe하게 소유·reap하는 supervisor wrapper
- `not_run`: Windows Job/native process tree cleanup; POSIX 결과를 Windows 통과로 간주하지 않음
- `not_run`: Docker exec child/sibling cleanup certainty와 Docker daemon 기반 검증; ManagedProcess의 `processes_remaining`은 `None`
- `not_run`: 실제 Pi/Daybreak 또는 다른 provider
- `not_run`: 실제 TSecBench 평가
- `not_run`: 실제 target login/session
- `not_run`: Burp MCP
- `not_run`: Docker daemon 기반 container recreation
- `not_run`: 실제 사용자 DB migration/cutover

## 근거 문서

- [R0 기준선](baseline_report.md)
- [환경 보고서](environment_report.json)
- [PR 진행표](pr_progress.md)
- [R1 계약 결정](r1_contract_decisions.md)
