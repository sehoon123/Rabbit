# Rabbit v0.2 개발 상태

마지막 갱신: 2026-11-27T12:21:06Z

기준 원본: `bbb66eb8197fb667089509463a3a523abc9b15aa`

R0 branch: `dot/r0-v02` at `3a8cd27`

Latest WIP implementation: process observation `013b43b` + safety fix `54e6c3e`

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
| R2 / PR-06 | `in_progress` | POSIX local root reap과 clean EOF 관측, timeout/cancel 중 소유 group bounded TERM→KILL, container exec/stream 보수적 관측 | root-exit child를 reuse-safe하게 소유하는 supervisor, Windows Job/process tree, container child certainty, lifecycle event producer integration |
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

- 단위 label: `R2/PR-06 POSIX process cleanup observation`
- 구현 상태: root ownership이 유지된 timeout/cancel에서는 POSIX process group을 bounded TERM→KILL한다. Normal root exit 뒤에는 cached PGID를 signal하지 않는다. stdout/stderr가 각각 clean EOF에 도달한 경우만 `pipes_drained=true`이며, group 부재를 실제 확인한 경우만 `processes_remaining=0`이다. Root가 먼저 종료하고 child가 남거나 probe가 불명확하면 false/`None`으로 남긴다.
- ManagedProcess 상태: Docker exec exit code와 stream exhaustion을 실제 관측한 경우만 root/stream 관측을 true로 보고하며 child/sibling cleanup은 확정하지 않는다.
- 구현 commit: `013b43b`; PGID/FD/pipe evidence safety fix: `54e6c3e`.
- 검증: network-denied focused local/runtime `36 passed`, `0 failed`, `0 skipped`; network-denied full `474 passed`, 아래 known failure `1 failed`, `0 skipped`.
- 독립 리뷰: `013b43b` blocked on three P1s; fix `54e6c3e` re-review `pending`.
- 다음 action: fix 재리뷰 후, root-exit child를 reuse-safe하게 소유할 supervisor wrapper/OS primitive를 별도 설계한다. 실제 관측이 없는 lifecycle event producer는 연결하지 않는다.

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

- Network-denied POSIX local/runtime focused after `54e6c3e`: `36 passed`, `0 failed`, `0 skipped`
- Network-denied full `cairn/tests` after `54e6c3e`: `474 passed`, 아래 원본 known failure `1 failed`, `0 skipped`
- 이 단위에서 추가/갱신한 process observation tests: `11 passed`, POSIX 항목은 Windows에서 skip하도록 표시
- 이전 lifecycle/event/server focused: `66 passed`
- 이전 cleanup exact-type regression: `12 passed`
- Independent review: `013b43b` P1 3건 확인, fix `54e6c3e` re-review `pending`; 이전 `70d0d9e` + `0924441`은 GPT-6.1 Sol `accepted`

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
