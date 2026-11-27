# Rabbit v0.2 개발 상태

마지막 갱신: 2026-11-27T11:34:45Z

기준 원본: `bbb66eb8197fb667089509463a3a523abc9b15aa`

R0 branch: `dot/r0-v02` at `3a8cd27`

R1 WIP branch: `dot/r1-pr02-wip` at `7b912a5`

이 문서는 현재 구현, 검증, 리뷰와 남은 작업의 기준이다. 이후 각 개발 단위는 코드·테스트와 함께 이 문서를 갱신한다. `implemented`는 코드가 있다는 뜻이며, `reviewed`와 `live_verified`를 대신하지 않는다.

## 현재 판정

- R0: `complete`
- R1: `in_progress`
- Parent promotion: `blocked`
- 원격 push: `not_done`
- 제품 전체 완료: `not_complete`

Promotion을 막는 현재 항목은 trusted cleanup/reconciliation, automatic reclaim, Decide identity/snapshot, Project status receipt/CAS다. Windows native와 실제 provider/target/Burp 검증도 남아 있다.

## 단계별 진행

| 단계 / PR | 상태 | 완료한 범위 | 남은 범위 |
|---|---|---|---|
| R0 / PR-01 | `complete` | source pin, 환경·lock hash, B0/B1/B2 baseline, frontend build, synthetic Finding projection fixture | Windows와 live gate는 R2/R3/R5에서 수행 |
| R1 / PR-02 | `in_progress` | versioned additive migration, schema checksum, explicit migration, legacy 격리, receipts/events/artifacts storage, RFC 8785 hash, Project 생성 receipt, Hint K/event/receipt | 나머지 operator mutation receipt/revision, status CAS, Artifact API |
| R1 / PR-03 | `not_started` | 없음 | Decide input snapshot K/P/E, acknowledgement, lost-notification recovery |
| R1 / PR-04 | `not_started` | candidate migration 기반과 confirmed/verified 구분 fixture | verification endpoint, subject hash CAS, UI/export gate |
| R1 / PR-05 | `in_progress` | Execute claim, heartbeat, release, conclude fence; durable claim/commit keys; stale-write fence; response-loss recovery; lease expiry; stop/resume epoch fence | cleanup confirmation, trusted reconciliation, automatic reclaim, Decide identity, late lifecycle reconciliation |
| R2 / PR-06 | `not_started` | 기존 macOS local baseline만 실행 | Windows native process tree와 cleanup confirmation |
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

`known fail`은 원본 parser와 기존 oracle의 충돌이다.

```text
test_parse_json_output_prefers_final_fenced_payload_over_prose_object
ValueError: ambiguous JSON outside response fence
```

Assertion이나 parser를 통과 목적으로 약화하지 않았다.

## 다음 작업 순서

1. Host-only `runtime_terminal`과 `cleanup_confirmed` typed event를 receipt-backed command로 구현한다.
2. 실제 supervisor 관측이 없는 cleanup 요청을 거부하고 `cleanup_confirmed`를 false→true로만 전이한다.
3. Cleanup과 외부 효과 reconciliation을 분리한다. Cleanup만으로 uncertain/cancelled Step의 `reconciliation_required`를 지우지 않는다.
4. Verification/reconciliation 근거가 있는 Step만 quarantine에서 해제한다.
5. Project status endpoint에 actor·idempotency·expected revision을 적용한다.
6. PR-03 Decide snapshot과 acknowledgement를 구현한 뒤 Decide identity를 연결한다.

## 최근 검증

- Backend full suite: `451 passed`, `1 known failed`, `0 skipped`
- Lifecycle focused: `15 passed`
- Frontend Node tests: `11 passed`
- Frontend production build: `passed`
- Compose configuration: `passed`
- Source worktree: `clean`

## 실행하지 않은 검증

- `not_run`: Windows native process tree cleanup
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
