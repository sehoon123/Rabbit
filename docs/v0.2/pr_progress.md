# Rabbit v0.2 PR 진행표

PR 번호와 선행 조건은 가이드 `06_IMPLEMENTATION_BACKLOG.md`와 `contracts/traceability.json`을 따른다. 이 표는 로컬 작업의 상태이며, PR을 생성하거나 게시하지 않았다. 원본 기준선 실패는 통과로 바꾸지 않고 PR-01 결과에 포함했다.

| PR | 단계 | 선행 PR | 상태 | 근거 또는 미실행 범위 |
|---|---|---|---|---|
| PR-01 | R0 | 없음 | `complete` | 원본 잠금, 가이드 검사, B0/B1/B2, 합성 투영 시험과 프런트엔드 빌드를 기록했다. B0는 원본 parser/oracle 충돌 1건을 포함한다. Windows와 live gate는 `not_run`이다. |
| PR-02 | R1 | 01 | `in_progress` | migration/storage/legacy 격리, Project 생성 replay, Hint의 K/event/receipt 원자성을 구현했다. 나머지 strict mutation과 execution identity가 없어 parent promotion은 차단돼 있다. |
| PR-03 | R1 | 02 | `not_started` | Decide 실행과 스케줄러를 변경하지 않았다. |
| PR-04 | R1 | 02 | `not_started` | R0에서 기존 `confirmed` 투영을 관찰했다. 독립 검증 상태나 보고서 게이트는 추가하지 않았다. |
| PR-05 | R1 | 02, 03 | `in_progress` | 단위 label `R1/PR-05 receipt-backed runtime_terminal producer`와 event-only scheduler/accounting 보정. Execute claim 전에 durable claim/commit/runtime-terminal key, `runtime_seq=0`, explicit `runtime_terminal_recorded=false`를 저장하고 identity를 전체 실행 경로에 전달한다. Step·Intent claim/heartbeat/release/conclude는 full-tuple fence와 원자 receipt replay를 사용한다. Lifecycle endpoint는 internal host stored tuple, receipt와 monotonic execution sequence를 검증한다. Dispatcher는 terminal control outcome 전에 event body/next sequence/post status를 `runtime_event_pending`으로 저장하고, 불확실 응답 뒤 exact identity/key로 event command만 복구한다. Dedicated event task는 concluded/claimed Step과 inactive Project의 pending event를 worker 선택, 새 claim/action/container/heartbeat/conclude/release/cancellation 없이 우선하고 runtime-project/worker accounting에 넣지 않는다. `summary_pending`에는 emit하지 않고 `commit_pending`은 event 뒤 commit recovery를 보존한다. Accepted terminal은 explicit flag를 true로 바꾸므로 다른 event가 sequence를 전진시켜도 false 상태 terminal은 `runtime_seq+1`에 생성한다. Pre-change v1 journal의 필수 identity/key/runtime/flag 누락은 guide 03 §7.2.7에 따라 bytes 보존·`checkpoint_unreadable` 격리하고 자동 이행하지 않는다. Commits `b38e3c1`, `dde7e2f`, `d1b44aa`; focused 83 pass, B1 16 pass, full 501 pass/known parser-oracle fail 1건이며 GPT-6.1 Sol 최종 재리뷰는 bounded foundation을 추가 finding 없이 `accepted`했다. `cleanup_confirmed` producer, trusted reconciliation, 자동 reclaim, Decide identity와 status command receipt/CAS는 `not_run`/blocker다. |
| PR-06 | R2 | 01, 05 | `in_progress` | 단위 label `R2/PR-06 LocalProcess cancellation owner safety`. `communicate()`만 process/group signal과 root reap을 소유하고 cancel/kill은 즉시 반환하는 비동기 request가 됐다. `fc92141` 뒤 waitid capability/root ownership을 명시적으로 추적해 signal 직전 WNOWAIT preflight, unsupported waitid의 bounded `Popen.wait()` fallback, ownership 상실의 fail-closed signal 금지, POSIX signal 상수 없는 root fallback을 추가했다. Root reap 뒤 cached PID/PGID를 사용하지 않으며 clean EOF와 잔존 수를 보수적으로 보고한다. Execute control outcome의 receipt-backed `runtime_terminal` producer와 event-only scheduler 보정은 구현됐고 GPT-6.1 Sol 최종 재리뷰에서 bounded foundation이 accepted됐다. Native Windows 검증은 아니다. Reuse-safe root-exit supervisor, 실제 Windows Job/native, Docker daemon/child certainty, `cleanup_confirmed` producer/provider/target은 `not_run`이다. |
| PR-07 | R3 | 05, 06 | `not_started` | SDK sidecar 추가 없음. |
| PR-08 | R3 | 07 | `not_started` | Pi/provider 연결이나 기본 adapter 변경 없음. |
| PR-09 | R4 | 03, 05, 08 | `not_started` | 실행 중 Fact 제출 경로 변경 없음. |
| PR-10 | R4 | 03, 05, 06, 09 | `not_started` | 병렬 자동 실행을 변경하거나 검증하지 않았다. |
| PR-11 | R5 | 05, 08, 10 | `not_started` | 대상 로그인이나 계정 세션 연동 없음. |
| PR-12 | R5 | 04, 05, 08 | `not_started` | Burp 연결이나 증거 가져오기 구현 없음. |
| PR-13 | R6 | 01–12 | `not_started` | 라이브 평가, 동시 실행 확대, 배포 없음. |

실행 명령과 실제 결과는 [R0 기준선](baseline_report.md)에 있다. 자율 침투 실행, 익스플로잇과 대상 접근 관련 구현은 이 작업 범위에 넣지 않았다.
