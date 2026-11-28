# Rabbit v0.2 개발 상태

마지막 갱신: 2026-11-28T03:52:52Z

기준 원본: `41cc569090735b5f19f165e8f49b0db07cf7f547`

R0 branch: `dot/r0-v02` at `3a8cd27`

Latest platform WIP implementation: bounded Project status receipt/CAS (`43e3b9d` + fourth-review cookie/auth/refresh/delete fencing follow-ups); fifth GPT-6.2 Sol re-review pending and deprioritized behind the current automation measurement work

Current automation status: S1/PR-03 Unit C remains WIP; final convergence findings are fixed and locally verified, with no additional review or acceptance loop claimed. The S2 additive migration v2 foundation is GPT-6.2 accepted with notes. The S2a live Fact plus existing-Fact finish Server/client foundation has two GPT-6.2 wire/replay review rounds fixed and locally verified; final acceptance remains pending. The final S2b managed Artifact HTTP boundary findings are fixed and locally verified; no further review or acceptance loop is claimed. The controlled Python ToolDispatcher core and Python Pi SDK Execute bridge are GPT-6.2 Sol accepted with notes; the confirmed-finish event-only recovery, bounded Goal wakeup/reconciliation slice, and self-contained Node Pi SDK 1.6.0 boundary are accepted. The credential-free local `exact-evidence-v1` evaluator boundary, redacted structural trace, and opt-in actual-provider runner are GPT-6.2 Sol `accepted` for their offline-tested scopes; no live provider call has run. Actual provider/evaluator-on-provider, benchmark repetition, cleanup/Windows, context/resource/security/target work, and migration v3 remain absent or `not_run`. Unit A's final acceptance remains pending, Unit B is accepted with notes, and S0 remains WIP and test-local; no score, solve-rate, or performance gain is established.

이 문서는 현재 구현, 검증, 리뷰와 남은 작업의 기준이다. 이후 각 개발 단위는 코드·테스트와 함께 이 문서를 갱신한다. `implemented`는 코드가 있다는 뜻이며, `reviewed`와 `live_verified`를 대신하지 않는다.

## 현재 판정

- R0: `complete`
- R1: `in_progress`
- Parent promotion: `blocked`
- 원격 push: `not_done`
- 제품 전체 완료: `not_complete`

Promotion을 막는 현재 항목은 trusted reconciliation, automatic reclaim, Decide identity/snapshot과 reuse-safe cleanup supervision이다. bounded Project status receipt/CAS의 첫 GPT-6.2 Sol review는 frontend response-loss retry 경로를, 두 번째 review는 navigation과 auth-before-receipt recovery를, 세 번째 review는 protected response cookie race와 auth-generation/confirmation 및 Workspace draft refresh 경로를, 네 번째 review는 auth-router cookie ownership, boot probe single-flight, per-project refresh retention, confirmed Delete fencing과 load/toast generation 경로를 blocker로 판정했다. 네 번째 finding 보정을 구현했으며 다섯 번째 exact-model re-review가 pending이다. 이 platform review는 WIP 상태를 유지하지만 현재 solver 우선순위에서는 뒤로 미뤘다. Windows native와 실제 provider/target/Burp 검증도 남아 있다.

## 단계별 진행

| 단계 / PR | 상태 | 완료한 범위 | 남은 범위 |
|---|---|---|---|
| Automation / S0 | `implemented; WIP; review_findings_fixed` | caller-first architecture와 test-only offline scripted accepted/rejected oracle sample | final review pending; performance gain을 주장하지 않음 |
| R0 / PR-01 | `complete` | source pin, 환경·lock hash, B0/B1/B2 baseline, frontend build, synthetic Finding projection fixture | Windows와 live gate는 R2/R3/R5에서 수행 |
| R1 / PR-02 | `in_progress` | versioned additive migration, schema checksum, explicit migration, legacy 격리, receipts/events/artifacts storage, RFC 8785 hash, Project 생성 receipt, Hint K/event/receipt, bounded Project status receipt/CAS | 나머지 operator mutation receipt/revision, Artifact API |
| R1 / PR-03 | `in_progress; Unit A review_findings_fixed; prerequisite_accepted; Unit B accepted_with_notes; Unit C review_findings_fixed_local_verified` | internal-host Decision claim/snapshot/state/heartbeat/release/apply, deterministic immutable RFC 8785 ProjectDetail bytes/hash, receipt/event replay validation, completion revocation, execution identity fence, retained planning-writer P/E와 accepted relevant-event summary policy, atomic bounded PlanDelta, strict Dispatcher response validation과 receipt-first/authority-only recovery | Unit A final acceptance; trusted Decision cleanup supervision |
| R1 / PR-04 | `not_started` | candidate migration 기반과 confirmed/verified 구분 fixture | verification endpoint, subject hash CAS, UI/export gate |
| R1 / PR-05 | `in_progress` | Execute claim, heartbeat, release, conclude fence; durable claim/commit/runtime-terminal keys; stale-write fence; response-loss recovery; lease expiry; receipt-backed stop/resume project-epoch CAS; host-only receipt-backed lifecycle 수신; dispatcher `runtime_terminal` producer와 worker-independent event-only restart recovery | trusted reconciliation, automatic reclaim, Decide identity, late lifecycle reconciliation |
| R2 / PR-06 | `in_progress` | POSIX LocalProcess의 communicate 단일 signalling/reap owner, 비동기 cancel/kill request, clean EOF 관측, bounded TERM→KILL, container exec/stream 보수적 관측; Execute control outcome의 `runtime_terminal` 제출 | root-exit child를 reuse-safe하게 소유하는 supervisor, Windows Job/process tree, container child certainty, `cleanup_confirmed` producer |
| S2a live Fact Server/client | `implemented; two_review_rounds_fixed; acceptance_pending` | execution-fenced live Fact publish, same-execution finish, enforced kind provenance, execution-scoped receipts, exact O(1) replay binding, bounded hashed relation audit, renewable-lease-safe strict client validation | final acceptance; actual-provider/evaluator, context/resources/security/target, migration v3 |
| S2b managed Artifact Server/client | `implemented; http_boundary_findings_fixed_local_verified` | execution-state-authorized replay, bounded raw JSON parsing, threadpool-offloaded registration, 11,201,196-byte pre-parse request ceiling, strict media types, provenance-authority rejection, exact BLOB integrity, redirect-safe bounded streaming client reads, I-JSON-safe E increment, and existing atomic receipt/event behavior | accepted-release claim 없음 |
| Controlled ToolDispatcher core | `accepted_with_notes` | immutable execution/domain types, exact three-tool registry/hash/schema/summary, scope-validated local SQLite call/budget/stage recovery, process-safe whole-invocation serialization, final-guarded managed transport, stopped exact-write recovery, Artifact→Fact replay controller, exact finish, interruptible verified full read | already-started daemon transport may linger without returning bytes or retaining the invocation lock; Windows native not run; CLI/Pi prompt/SDK/shell/remote HTTP/MCP/context/resource/security/target/Server migration absent; no performance claim |
| R3 Pi SDK bridge | `accepted_with_notes; finish_marker_recovery_accepted; offline_provider_only` | 기존 Pi CLI baseline 보존; exact Pi 1.6.0 Node boundary, strict Python JSONL/lifecycle gate, ToolDispatcher authority, execution-scoped recovery, confirmed-finish marker의 accepted event-only recovery, domain/runtime evidence separation | actual-provider live trace/evaluator-on-provider, cleanup/Windows, 이후 evidence-driven context/resource work는 `not_run` |
| Local objective evaluator | `accepted; offline_only` | strict canonical secret-free manifest/redacted managed-call trace/private fixed evidence index, Artifact→Fact→finish→next Decision structural validation, exact-byte verdict, budget censoring, descriptor-only isolated process and no-overwrite result promotion | actual provider, provider-run trace, repeated benchmark/solve-rate, cleanup and native Windows are `not_run`; S0 local oracle was not migrated |
| Actual-provider structural smoke runner | `accepted; offline_only; live_not_run` | source-reviewed `openai` + `gpt-daybreak-blue-latest` only; fixed one-byte/two-call pre-effect gate, private FastAPI/SQLite without production lifespan/report agent, bounded credential wire, known emitted-turn lower-bound gate, read-only recovery/Server reconciliation, retained pins/pre-publication leak scans and evaluator child | credential command may refresh/persist Pi auth state; no general OAuth/provider support or cleanup claim; actual credential/provider/network and evaluator-on-provider are `not_run`; caps are observational and all-attempt usage remains false |

### S1/PR-03 Unit A immutable Decision claim

- 구현: 새 `/decisions/claim`, execution snapshot GET, heartbeat와 release를 internal host 전용으로 등록했다. Claim은 한 `BEGIN IMMEDIATE`에서 receipt-first replay, elapsed automated Decision expiry, strict/active 및 overlap 검사, shared `build_project_detail`의 단일 projection, bounded RFC 8785 bytes/hash, Decide execution/generation/lease/display, `decision.claimed` event와 receipt를 commit한다.
- revision ordering: snapshot graph는 display lease와 own event 이전에 만들어진다. Stored input K/P는 그 graph revision이고 input E는 atomically recorded `decision.claimed` event sequence다. Own event와 lease는 persisted bytes를 변경하지 않는다.
- recovery/fence: one replay validator가 receipt scope/project/actor/method/path/status/execution, ProjectMeta identity/display, immutable execution metadata와 historical lease syntax를 검사한다. Claim event는 request hash, submission-key SHA-256, original lease와 input K/P/E/snapshot을 commit하며 replay가 이를 검증한다. Heartbeat replay는 lease를 두 번 연장하지 않고 release replay는 exact release reason/event를 요구한다.
- deterministic/completion: shared projection은 Facts를 origin-first/id 순서로, Goals/Steps/Findings/Hints를 기존 primary sort 뒤 unique ID로 정렬하고 source ordering을 SQL로 고정한다. Final Goal과 compatibility completion은 같은 transaction에서 active automated Decision을 `project_completed`로 terminalize하고 exact display generation/worker만 지운다. Snapshot/heartbeat/release identity header는 signed SQLite 범위로 제한한다.
- compatibility/storage: `/decide/*`와 `/reason/*`는 유지하되 automated active Decision과 overlap하지 않는다. Existing execution/event/receipt schema와 partial index를 재사용하고 migration checksum은 변경하지 않았다. Export/YAML, PlanDelta, Dispatcher, live Fact, SDK, target, cleanup은 변경하지 않았다.
- 검증: Unit A decision regression `30 passed`; decision/server/goals/status/migration/mock focused `111 passed`; execution/status compatibility focused `70 passed`; network-denied full `556 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile과 `git diff --check` pass. GPT-6.2 review findings는 수정했고 final acceptance는 `pending`이다.
- Unit B prerequisite: retained planning writer의 P/E revision과 Decision lifecycle own-event를 제외하는 relevant-event eligibility를 구현했고 GPT-6.2 Sol rereview에서 `accepted`됐다. Raw E inequality는 input-only E acknowledgement와 함께 self-trigger loop를 만들므로 금지한다.

### S1/PR-03 Unit B atomic PlanDelta / consumed-K/E

- implementation: internal-host-only `/decisions/{execution_id}/apply` accepts one strict bounded PlanDelta (64 total operations, 64 source IDs, 256-character IDs/client keys, 16 KiB UTF-8 description bytes, 1 MiB canonical body) and returns a strict PlanCommit with created mappings, resulting K/P/E and acknowledged input K/E. Canonicalized priority uses `-(2^53-1)..2^53-1`; body basis/result revisions use `0..2^53-1`, while identity headers retain signed-64-bit bounds. Exactly one of mutations, completion, or typed no-op is accepted.
- snapshot/CAS: every reference is checked against Unit A's exact canonical stored ProjectDetail and stored digest/K/P/E. Apply is fenced on strict active status, input P, Project/execution epoch, owner/generation/display identity and unexpired lease. Snapshot IDs remain authority, while current Step quarantine is queried under the write lock. Current K or E advancement is accepted and only stored input K/E is acknowledged, so newer knowledge/relevant events remain pending.
- transaction/frontier: all Step/Goal/relation/counter writes are direct in one `BEGIN IMMEDIATE`; no operator router is called. Mutations/completion advance P exactly once, while `work_remains` and typed terminal limitation leave P unchanged. Quarantined Steps never count as useful frontier; an active non-quarantined claimed/running Step still counts under the retained contract. Completion emits `decision.continue_required` when active Goals remain without a non-quarantined frontier.
- terminal/replay: accepted apply predicts/asserts terminal event sequence(s), builds the final PlanCommit before event insertion, terminalizes the exact Decision, clears only the exact display generation, and atomically stores the receipt. The at-most-16-KiB terminal event independently commits canonical request hash, submission-key SHA-256, full PlanCommit response SHA-256, identity/basis/result kind, and digest-only bounded created-map samples with exact counts. Replay exact-type-validates metadata/body/event before comparisons or headers, verifies those commitments, and returns historical ProjectMeta without comparing it to live rename/reopen/successor state. Receipt copy, coherent body/meta corruption, unsampled-map corruption and bool/int tricks fail closed with 409.
- consumed limitation choice: typed `terminal_limitation` is an accepted review of stored input, acknowledges its K/E, returns incomplete and does not advance P. It is not scheduling-relevant; Unit C must backoff rather than spin on the same basis. `decision.applied`/`decision.incomplete` alone likewise do not set pending.
- scope/status: DDL/schema/checksum, Dispatcher, live Fact, SDK, context/resources, security, cleanup and migration are unchanged. GPT-6.2 Sol Unit B rereview는 `accepted with notes`; apply identity headers의 parser/storage 범위는 signed-64-bit지만 canonical request envelope의 유효 범위는 I-JSON safe integer이며 초과 시 422다. 성능 향상은 주장하지 않는다.

### S1/PR-03 Unit C Dispatcher recovery

- response/authority: immutable execution/epoch/generation/input K/P/E/snapshot fence validation is separate from the mutable lease. Claim, snapshot, heartbeat/release, exact state and PlanCommit responses are strictly bound to their request with canonical types, owner identity, expected display and exact created client-key maps. Terminal state is retirement proof only with `current=false`. Exact Decision state samples one transaction clock value for both elapsed-expiry materialization and current comparison.
- recovery/order: journaled apply/release receipt recovery and authority-only rechecks run first for active/inactive/completed/stopped Projects without a model or container process. After bounded nonterminal/noncurrent or failed exact-state reads, `authority_pending` prohibits claim/apply/release replay and worker execution but rechecks exact state indefinitely at a capped interval; matching terminal/noncurrent proof retires it. Generic corrupt/worker-drift `needs_attention` remains non-rechecked. Existing Execute continuation with accepted identity precedes fresh Decision, while unproven claims wait behind both Decision barriers.
- failure safety: bounded apply codes distinguish stale fence, invalid PlanDelta, idempotency conflict, invalid receipt and unresolved authority. Unresolved/malformed outcomes preserve exact PlanDelta/key. Strict `release_outcome` is separate from bounded diagnostic `reason`; `failure_accounted` makes one invalid plan enter ordinary Decide backoff exactly once across uncertain release retries, while stale plans return `continue` only after terminal release confirmation and never enter failure backoff. Pre-commit runtime/submit exceptions durably enter exact release recovery, while post-commit ambiguity never releases.
- lifecycle gate: Decision success, release and expiry still do not set `cleanup_confirmed`. Stop/resume with a terminal Decision remains blocked until a trusted supervisor/operator can prove cleanup; this unit adds no workaround, cleanup producer, DDL, checksum, migration, live Fact, SDK, context/resource or security change.
- verification: final-convergence network-denied focused protocol/recovery/task/scheduler/mock/automation/planning `202 passed`, `0 failed`, `0 skipped`; network-denied full `666 passed` plus the preserved parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile and `git diff --check` pass. Final review findings are fixed and locally verified; no further review or acceptance claim is made.

### S1/PR-03 planning revision / relevant-event prerequisite

- planning writers: Step create/update(priority/goal/abandon), compatibility intent create, Goal create/update/delete/complete, compatibility Project complete와 reopen이 semantic change마다 caller transaction 안에서 P와 one bounded planning event를 정확히 한 번 증가시킨다. PATCH no-op은 P/E를 증가시키지 않는다. Read-before-write PATCH/delete/completion/reopen은 validation read 전에 SQLite write reservation을 얻는다. Reopen은 여러 Goal row를 재활성화해도 one P/event이며 새 Fact 때문에 K도 한 번 증가한다.
- authority/events: route boundary의 authenticated actor가 event authority다. Request의 `creator`/`worker`는 기존 표시/완료 필드로만 유지한다. Event payload는 action, primary IDs, sorted changed fields와 variable ID의 exact count/첫 32개 sorted sample만 포함하며 자유 서술문이나 credential은 포함하지 않는다. Command relation은 요청된 source 전체를 저장한다. Compatibility completion도 canonical `goal.completed`, intent alias도 canonical `step.created`를 쓴다. Completion이 active Decision을 terminalize하면 `decision.cancelled`와 planning event는 서로 다른 E entry이고 P는 planning command 때문에 한 번만 증가한다.
- relevant policy: Server allowlist는 정확히 `goal.created`, `goal.updated`, `step.finished`, `decision.released`, `decision.expired`, `decision.continue_required`다. Goal create와 meaningful description/priority update는 consumed limitation 뒤 event trigger가 되고 no-op PATCH는 event가 없다. PlanDelta direct Goal mutation은 operator Goal event를 만들지 않는다. `decision.claimed/applied/incomplete/cancelled`, 다른 planning CRUD, Artifact/telemetry와 replay는 제외하고 raw E inequality는 계속 금지한다.
- reconciliation visibility: Project list는 exact additive default-0 `reconciliation_required_count`, sorted first-64 `reconciliation_required_step_ids` sample과 quarantine-excluding `unclaimed_step_count`를 반환한다. Count-only legacy positive response의 omitted sample은 incomplete로 수용하지만 explicit inconsistent/unsorted/duplicate sample은 거부한다. Ordinary ProjectDetail body는 유지하고 detail GET이 expiry/Decision expiry materialize와 graph build를 수행한 같은 transaction에서 strict scheduling-only reconciliation/unclaimed/current-trigger headers를 반환하며 client는 body+metadata를 함께 검증한다. Scheduler는 fresh admission마다 성공 view를 다시 읽어 candidate/Decision 우선순위와 same-poll attention을 판단하고, incomplete/headerless/malformed metadata에서는 affected Project의 authority-free claim만 fail closed한다. Sorted cutoff 뒤의 Step만 truncated quarantine을 설명할 수 있다. Generic log reset은 `needs_reconciliation`과 metadata-unavailable warning을 보존하고 dedicated pass/read만 zero/deletion/valid response에서 clear한다. Execute release/expiry는 스스로 Decision event를 만들지 않고 quarantine clear, replacement claim, synthetic Fact, uncertain replay도 하지 않는다.
- compatibility/storage: 기존 route path/body/response와 Execute conclude의 authoritative one K/P/E `step.finished` behavior, canonical ProjectDetail/Decision snapshot과 receipt를 유지했다. DDL, schema version/checksum, table/index, PlanDelta, Fact API, provider/model/SDK, cleanup semantics, migration/security는 변경하지 않았다.
- verification: network-denied planning/automation/scheduler/server/release/expiry/runtime-event/client focused suite는 `259 passed`, `0 failed`, `0 skipped`; network-denied full `cairn/tests`는 `833 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile/diff/clean checks는 pass했다. GPT-6.2 Sol final closure review는 이 bounded slice를 `accepted`로 판정했다. Provider/model/SDK/cleanup/Windows/frontend/score 검증은 수행하지 않았다.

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
| `b38e3c1`, `dde7e2f`, `d1b44aa` | receipt-backed `runtime_terminal` producer, worker-independent event-only recovery, legacy journal quarantine | focused 83 pass, B1 16 pass, full 501 pass/1 known fail | GPT-6.1 Sol: accepted; no findings in final review |
| `43e3b9d` + recovery/auth-generation follow-ups | bounded receipt-backed Project status stop/resume with project-epoch CAS, durable actor/project-scoped original-command retry, auth-generation UI fencing and completion/reopen ABA closure | status/lifecycle/receipt/server/mock focused 98 pass; auth middleware/router 38 pass; frontend 25 pass and temporary-output production build pass; full 520 pass/1 known fail | first through fourth GPT-6.2 Sol reviews blocked frontend/auth recovery paths; fourth findings fixed, fifth exact-model re-review pending |

### R2/PR-06 POSIX process cleanup observation 단위

- 단위 label: `R2/PR-06 LocalProcess cancellation owner safety`
- 구현 상태: `cancel(reason)`과 `kill()`은 lock 보호 request/event만 기록하고 즉시 반환한다. `communicate()` thread만 root/group을 probe·signal하고 root를 reap하며, 짧은 interruptible slice로 cancel/force/timeout을 관측한다. Cancel/timeout은 bounded TERM→KILL, kill request는 즉시 KILL을 요청한다. Root wait/reap 성공 뒤에는 cached PID/PGID를 probe하거나 signal하지 않는다. 이 비동기 request 처리가 기존 synchronous cancel/kill 대비 명시적 semantic change다.
- ownership 상태: waitid capability와 root ownership을 명시적으로 추적한다. waitid 사용 가능 시 cached group signal 직전에 WNOWAIT preflight를 수행하고, `ECHILD` 또는 예상하지 못한 waitid 오류는 ownership을 영구 상실한 것으로 처리해 cached PID/PGID와 root fallback signal을 모두 금지한다. `ENOSYS`/`EINVAL`/`ENOTSUP` 또는 waitid attribute 부재는 단일 `communicate()` owner의 bounded `Popen.wait()` fallback으로 영구 전환한다. Group signal 상수는 group branch 안에서만 평가하며 unavailable/unknown group은 `Popen.terminate()`/`kill()`을 직접 사용한다.
- 관측 상태: stdout/stderr reader가 각각 clean EOF를 보고 thread가 끝난 경우만 `pipes_drained=true`다. Reap 뒤 group probe를 금지하므로 reuse-safe supervisor 없이 `processes_remaining=0`을 추정하지 않고, normal root exit와 root-exit child 모두 `None`으로 남긴다. Ownership 상실도 `reaped=false`, `processes_remaining=None`으로 보수적으로 보고한다. Root-exit child의 pipe 관측도 clean EOF가 없으면 false다.
- ManagedProcess 상태: Docker exec exit code와 stream exhaustion을 실제 관측한 경우만 root/stream 관측을 true로 보고하며 child/sibling cleanup은 확정하지 않는다.
- 구현 commit: `013b43b`; PGID/FD/pipe evidence safety fix: `54e6c3e`; cancellation owner fix: `fc92141`; waitid ownership/portability fix: `89eb350`.
- 검증: network-denied focused process/local/runtime/cancellation `62 passed`, `0 failed`, `0 skipped`; network-denied full `482 passed`, 아래 known failure `1 failed`, `0 skipped`.
- 독립 리뷰: GPT-6.1 Sol `accepted with notes`. Runtime P1/P2는 해결됐고 waitid fake tests의 non-POSIX gating만 보정했다. Native Windows는 여전히 `not_run`이다.
- 다음 action: waitid ownership/portability fix 재리뷰 후, root-exit child를 reuse-safe하게 소유할 supervisor wrapper/OS primitive를 별도 설계한다. 실제 잔존 process 관측이 없으므로 `cleanup_confirmed` producer는 연결하지 않는다.

### R1/PR-05 receipt-backed runtime_terminal producer 단위

- 단위 label: `R1/PR-05 receipt-backed runtime_terminal producer`.
- 구현 상태: `CairnClient.record_runtime_event`가 exact execution event path, full Execute identity header와 caller-owned key를 사용하고 strict response를 검증한다. Transport/unreadable success/5xx만 같은 key로 최대 한 번 즉시 재시도한다.
- durable 상태: `claim_pending` 전에 `runtime_seq=0`, explicit `runtime_terminal_recorded=false`와 stable `runtime_terminal_key`를 저장하고 모든 새 Step recovery 상태에서 검증·보존한다. 전송 전에 exact body, `last+1` sequence와 `post_event_status`를 `runtime_event_pending`으로 fsync한다. accepted terminal은 flag를 true로 바꾸며, sequence가 이미 전진했어도 flag가 false이면 다음 sequence에 terminal을 만든다. 불확실 응답은 event command만 재시도하고 definitive 4xx는 `needs_attention`이다.
- scheduler/task 상태: dedicated `run_runtime_event_task`가 project/step journal을 직접 load하고 stored Execute identity를 검증한 뒤 terminal receipt만 전송한다. concluded/claimed Step과 inactive Project의 pending event를 우선 제출하며 WorkerConfig/worker identity 선택, 새 claim, driver/process action, container, heartbeat, conclude, release, cancellation을 요구하지 않는다. `runtime_event` future는 runtime-project admission, worker busy/history/health/rejection/failure accounting에서 제외되고 Step별 in-flight 중복만 막는다. 성공 domain 결과는 event pending이어도 `success`를 유지한다. `summary_pending`에는 event를 만들지 않고 `commit_pending`에는 terminal event 후 원래 commit recovery 상태를 복원한다.
- mapping: success와 commit-pending control completion은 `settled`; cancellation은 bounded reason의 `cancelled`; failed/unhealthy/rejected/needs-attention은 bounded reason의 `failed`; 모든 producer event의 `exit_code`는 관측을 과장하지 않도록 `null`이다.
- cleanup 경계: 이 단위는 `cleanup_confirmed`를 한 번도 emit하지 않고 reconciliation을 지우거나 reclaim을 열지 않는다. recovery store 없는 호출은 action 전에 만든 in-memory caller key로 best effort 제출하며 불확실 delivery를 durable이라고 부르지 않는다.
- legacy journal 정책: guide 03 §7.2.7에 따라 이 변경 전 version 1 journal 중 identity/key/runtime fields 또는 `runtime_terminal_recorded`가 없는 파일은 자동 이행하지 않는다. 원본 bytes를 보존하고 `checkpoint_unreadable`/`needs_attention`으로 격리하며 scheduler뿐 아니라 direct store-backed task entry에서도 release, action, claim, event, replacement key를 만들거나 원본을 덮어쓰지 않는다. 운영자가 별도 검증 후 명시적으로 import하거나 attention 상태로 유지해야 한다.
- 검증: network-denied focused protocol/scheduler/worker/recovery/mock/runtime-event `83 passed`, B1 mock subprocess `16 passed`, network-denied full `501 passed`와 아래 known failure `1 failed`; 새/변경 test는 removed/disabled/changed worker recovery, full runtime-project cap 불변, event future accounting 분리, Step in-flight dedup, inactive/concluded recovery, post-ack checkpoint failure의 same event/key 보존, pre-advanced sequence와 explicit terminal flag, legacy v1 byte 보존과 ineligible replay를 포함한다.
- 구현 commit: producer `b38e3c1`; scheduler/accounting과 explicit terminal flag 보정 `dde7e2f`; direct legacy evidence 보존 `d1b44aa`.
- 독립 리뷰: GPT-6.1 Sol 최종 재리뷰 `accepted`; bounded runtime-terminal producer/recovery foundation에 추가 finding 없음. 이는 physical cleanup certainty나 multi-writer sequence resynchronization 승인이 아니다.
- 다음 action: trusted reconciliation 또는 Project status receipt/CAS. Unknown process가 남을 수 있는 상태에서 cleanup event emission을 다음 단위로 선택하지 않는다.

### R1 bounded Project status receipt/CAS 단위

- `PUT /projects/{project_id}/status`는 authenticated actor, `Idempotency-Key`, expected project epoch를 요구하고 actor/project scope receipt를 current epoch/status 검사보다 먼저 복구한다. 동일 command replay는 저장한 ProjectMeta와 project/K/P/E header를 반환하며 state, event, execution, Step 또는 lease를 변경하지 않는다.
- exact-epoch same-status는 event/epoch 변화 없는 receipt-backed 200이다. stale epoch는 현재 상태를 노출하지 않는 `PROJECT_EPOCH_CONFLICT`, same key의 target/epoch 변경은 `IDEMPOTENCY_CONFLICT`다. legacy와 completed guard는 receipt를 만들지 않는다.
- 실제 stop/resume은 기존 execution revoke, Step generation fence/quarantine, Decide clear, cleanup/reconciliation resume guard를 유지하고 transition/event/response metadata/receipt를 하나의 transaction에 둔다. Goal/legacy completion과 reopen은 actual status transition마다 epoch를 한 번 올려 ABA를 닫는다.
- ProjectMeta/Summary에 additive `project_epoch`를 노출한다. Signed-in App은 full original command(`actorId`, `projectId`, target status, expected epoch, signature/key)와 single-flight ownership을 actor/project key로 보존한다. Projects list와 Workspace는 현재 actor/project의 command만 표시·재시도하고 displayed state와 독립된 explicit retry를 제공한다. Request는 pending command만으로 만들며 exact `expected+1` response만 success로 인정한다. 401/403과 transport/unreadable success/5xx에서는 command를 유지하고 definitive route 4xx 또는 validated response에서만 같은 pending object를 지운다. Status submission은 actor/auth generation을 capture하며 stale completion은 toast, refresh 또는 sign-out을 바꾸지 않는다. App boot `/me`는 request identity를 가진 single-flight이고 login 후 probe는 이전 probe가 끝난 뒤 시작한다. Logout은 App-level single-flight transition이고 auth change는 outstanding confirmation을 false로 resolve한다. Refresh registry는 actor와 actor/project별 최신 단조 sequence를 각각 보존해 다른 Project 완료가 Workspace의 미소비 notice를 덮지 않는다. List/detail load는 latest-request, unmount와 auth generation을 검사하며 background refresh는 detail/selection/modal draft를 reset하지 않는다. Confirmed Project deletion은 dispatch 전후 origin auth를 검사하고 성공 response에서는 origin actor/project command만 항상 discard하며 stale completion의 toast/load/navigation을 차단한다.
- 일반 protected middleware response와 `/api/auth/me`, `/api/auth/password`의 invalid-session 401은 cookie-neutral이다. 제시된 cookie는 계속 검증하고 expired DB session은 삭제하며 valid session의 authoritative `sessions.expires_at`은 sliding extension한다. Browser cookie `Max-Age`는 register/login 시 발급된 fixed cap이며 protected response가 재발급하지 않는다. Cookie 생성은 register/login, clearing은 explicit logout만 소유하므로 delayed rejection이 새 login cookie를 overwrite/clear하지 않는다. Wrong-current-password 401과 password 성공도 현재 cookie를 변경하지 않는다.
- 첫 GPT-6.2 Sol review는 same-view response-loss 경로를, 두 번째 review는 A/B/list navigation과 auth-before-receipt recovery를, 세 번째 review는 cookie/auth-confirm/draft 경로를, 네 번째 review는 auth-router cookie ownership, boot/refresh/delete/load/toast generation 경로를 blocker로 판정했다. 네 번째 finding을 cookie-neutral auth rejection, App-level auth probe, retained refresh registry, fenced Delete/load/toast와 dependency-free regression으로 보정했다. Focused backend `98 passed`; auth middleware/router `38 passed`; frontend `25 passed`; temporary `VITE_OUT_DIR` production build pass; network-denied full `520 passed`와 아래 known failure `1 failed`. 다섯 번째 exact-model re-review는 `pending`이며 accepted를 주장하지 않는다.
- 이 단위는 cleanup producer, trusted reconciliation clear, reclaim, RBAC ownership, Decide identity, multi-writer event resync를 추가하지 않았으며 PR-05/R1 전체 완료를 뜻하지 않는다.

`known fail`은 원본 parser와 기존 oracle의 충돌이다.

```text
test_parse_json_output_prefers_final_fenced_payload_over_prose_object
ValueError: ambiguous JSON outside response fence
```

Assertion이나 parser를 통과 목적으로 약화하지 않았다.

### Node Pi SDK adapter and Python Execute bridge

- 구현: `cairn/pi-sdk`는 private package, Node `>=22.19.0`, exact `@earendil-works/pi-coding-agent` `1.6.0` pin과 독립 lock을 가진다. Adapter는 byte/LF UTF-8 JSONL framing, CRLF, split UTF-8, frame/aggregate limits, exact key/type/version/start/result correlation, duplicate ID, EOF/error/cancel/deadline 처리를 제공하고 stdout은 protocol-only, bounded diagnostics는 stderr-only다.
- clean session contract: generated non-secret `registry.json`이 Python `DEFAULT_TOOL_REGISTRY.schemas()`와 digest를 고정하며 start schema/digest mismatch를 session 생성 전에 거부한다. Injected Pi configuration은 network model refresh와 persistent model path를 끄고 in-memory credential/settings/session, empty resources, exact three sequential custom tools, no built-ins를 사용한다. `terminate=true`는 successful Python `finish_step` result에만 허용한다.
- Python authority contract: 기존 CLI는 default이자 비교 baseline으로 유지되고, local Pi Execute가 명시적으로 `pi_execute_backend: sdk`를 선택한 경우에만 Python bridge가 sidecar를 시작한다. Python은 absolute Node/workspace path, allowlisted child environment, absolute deadline, heartbeat/cancel fence, stable execution/call/stage key와 execution-scoped recovery SQLite를 소유한다. Exact lifecycle start의 Pi ID/tool name과 한 번의 wire request가 일치해야만 세 managed tool 중 하나를 호출한다. Uncertain managed write, confirmed finish 또는 host stop 뒤에는 새 Pi effect authority를 허용하지 않는다.
- event/recovery contract: assistant/provider content를 내보내지 않고 session/tool/agent/usage/error lifecycle만 normalize한다. credential은 `PI_API_KEY`로만 읽으며 argv/start/stdout/log에 포함하지 않는다. Server domain finish, validated terminal/EOF, observed process exit, `agent_settled`, runtime event와 physical cleanup은 별도 사실이다. Runtime `settled`은 clean successful terminal, clean EOF와 observed matching exit가 모두 있을 때만 기록한다. Unreaped/unobserved synthetic return code는 physical `sidecar_exit`나 `terminal_exit_mismatch`의 근거로 쓰지 않는다. Event response loss는 same-key payload로 replay하고, finish response loss는 receipt-backed Server authority를 변경하거나 새 Pi run을 만들지 않는다.
- 검증/리뷰: Node boundary는 `31 passed`와 GPT-6.2 Sol `accepted`다. Python bridge는 focused `141 passed`, full Python `876 passed`와 보존된 parser/oracle known failure `1 failed`; parent recheck `101 passed`; frontend는 이전 backend round-trip slice에서 `26 passed`와 production build를 통과했다. GPT-6.2 Sol closure review는 bridge를 `accepted-with-notes`로 판정했고 P0/P1은 없다.
- finish-marker recovery: `StepRecoveryStore`는 optional marker를 exact `true`, bounded Fact ID, historical execution/worker evidence와 strict running→pending→done/attention sequence/event commitments로 검증한다. Any-phase marker는 Execute readiness와 direct Execute entry에서 막힌다. Scheduler의 active/stopped/completed prepass는 current Step.to, Fact 존재와 exact producer execution 및 instance를 확인한 뒤 worker-independent event-only task를 제출하므로 current worker removal이나 model/provider/backend 변경은 복구를 막지 않는다. Task는 stable key와 sequence 1에 exact lost-observation payload를 먼저 fsync하고 receipt sender를 사용하며 fresh Project 404는 attention으로 종료한다. Marker-before-conversion crash는 marker를, response-loss는 같은 event body/key만 재시도하며 SDK/model/tool/conclude/release/claim을 실행하지 않는다. Real FastAPI/temporary SQLite/fake-sidecar cut regression은 one Artifact/Fact/finish와 one runtime event, succeeded execution/finished Step, response-loss replay 및 stopped/completed scheduling을 검증한다. Runtime event는 cleanup 증거가 아니며 `cleanup_confirmed`를 만들지 않는다.
- 남은 경계: same-file recovery SQLite wait는 deadline-derived지만 cancellation-aware하지 않는다. Detached descendant cleanup certainty, `cleanup_confirmed`, Windows, actual provider/model smoke, independent evaluator/trace, CLI/SDK bundle comparison과 performance measurement는 `not_run`이다.

### Controlled Python ToolDispatcher core

- 구현: `cairn.dispatcher.tools`는 execution/Step/identity/deadline/call·byte budget을 묶는 immutable context와 Artifact/Observation/Call/Result domain types를 노출한다. Registry 한 곳이 고정된 초기 세 tool의 spec, transport-neutral schema, short prompt summary와 argument type을 포함한 SHA-256을 만든다. Dispatcher-owned local SQLite recovery authority가 매 transaction에서 immutable execution scope/deadline/limits와 aggregate counters를 검증하고 hashed call ID의 exact tool/input fingerprint, call/Artifact/result reservations와 Artifact/Fact/finish stage state를 process restart 사이에서 보존한다. Fresh over-remaining-budget call은 evidence fingerprint 전에 거부하며 exact replay는 full binding 검증을 계속 수행한다.
- effect/replay: `publish_observation`은 host-owned bytes를 execution-scoped stable Artifact key로 등록한 뒤 반환 Artifact ID를 stable Fact key로 publish한다. POSIX `flock` 기반 hashed-execution lock이 whole invocation을 process-safe하게 serialize하며 acquisition과 descriptor ownership은 cancellation/deadline/cleanup-exception-aware다. Dispatcher가 최대 한 번의 same-key recovery retry를 소유하고 managed write와 두 GET 모두 prepare/environment merge 뒤 최종 send guard에서 remaining/tool-timeout cap을 다시 계산하며 redirects를 따르지 않는다. Durable possibly-sent/confirmed stage는 later 4xx와 locally stopped exact replay에도 stable-key uncertainty를 보존한다. `finish_step`은 stable exact key로 existing Fact finish만 호출한다. `read_artifact`는 redirect-disabled verified metadata와 header acquisition부터 body/hash까지 한 daemon operation으로 격리된 interruptible bounded stream을 사용하고 integrity validation 뒤 마지막 stop check 전에는 bytes를 반환하지 않는다. Stop 시 caller와 whole-invocation lock은 즉시 풀리지만 이미 시작된 daemon transport는 socket timeout까지 남을 수 있다.
- 경계: provenance는 의도적으로 항상 `None`이며 future tool-invocation authority와 분리한다. Corrupt/unavailable recovery는 effect 없이 fail closed하고, exact replay만 reservation을 재소비하지 않는다. Server-generated Fact ID는 canonical `f` + padded/scoped decimal counter와 SQLite integer bound로 제한한다. Refusal envelope는 bounded validated call/tool identifiers와 bounded/redacted diagnostic만 반환한다. CLI/Pi driver/prompt, SDK/sidecar, shell, remote HTTP/MCP, target/security, Server schema migration은 변경하지 않았고 performance claim은 없다. GPT-6.2 Sol final recheck는 bounded core를 `accepted_with_notes`로 판정했다. 이미 시작된 daemon transport는 socket timeout까지 남을 수 있지만 stopped operation이 새 request 권한을 회복하지 않고 bytes나 invocation lock을 보유하지 않는다. Windows native lock은 `not_run`이다.
- 검증: acceptance-fix dedicated ToolDispatcher/Artifact/in-process `93 passed`, `0 failed`; incremental Fact/Artifact/Execute/Decision focused network-denied `239 passed`, `0 failed`; full `cairn/tests`는 `792 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`; changed Python/test compile과 `git diff --check` pass.

## 다음 작업 순서

1. Unit A final acceptance는 별도 pending으로 유지한다; Unit C에는 추가 review/acceptance loop를 기록하지 않는다.
2. S2a의 wire/replay findings는 보정했지만 final acceptance는 pending이다. Final S2b managed Artifact HTTP boundary findings는 보정하고 로컬 검증했으며 추가 review/acceptance loop를 주장하지 않는다. Controlled Python ToolDispatcher core와 Python Execute bridge는 GPT-6.2 Sol `accepted_with_notes`; Goal wakeup/reconciliation slice, Node Pi SDK boundary와 confirmed SDK finish 뒤 missing runtime-event recovery는 `accepted`다. Actual provider/evaluator/cleanup을 이 lifecycle 완료로 간주하지 않는다.
3. bounded Project status receipt/CAS review, trusted reconciliation, reuse-safe supervisor와 automatic reclaim은 WIP/blocker 상태를 유지한다. Cleanup만으로 `reconciliation_required`를 지우거나 `cleanup_confirmed` producer를 추가하지 않는다.

## 최근 검증

- Actual-provider structural smoke runner offline gate: final smoke+bridge focused `66 passed`; connected smoke/evaluator/ToolDispatcher/bridge `161 passed`; Node `31 passed`; network-denied full Python `1007 passed`와 preserved parser/oracle known failure `1 failed`. Credential LF/EOF/root deadline, pre-effect fixed objective, emitted-turn lower bounds, recovery/receipt response-loss replay, report-agent isolation, leak/publish ordering와 cleanup-unknown 회귀를 포함한다. GPT-6.2 Sol final closure는 P0/P1/P2 없이 offline-tested runner를 `accepted`; 실제 credential/provider/network/evaluator-on-provider는 `not_run`이다.
- Local exact-evidence evaluator: final focused real FastAPI/temp-SQLite and adversarial suite `41 passed`; connected evaluator/ToolDispatcher/Decision/protocol suite `226 passed`; full Python `964 passed` plus the preserved unrelated parser/oracle known failure `1 failed`. Coverage includes derived null-telemetry byte/call budgets, selected-Artifact successful-read charging and truthful zero-charge refusal, exact snapshot projection, finish→Decision horizon, terminal managed-chain rejection, clean Git worktree truth, caller-retained launch pins and measured timing, timeout/cache-token semantics, owner/mode/entry/path/held-inode/fsync filesystem boundaries, exact-byte verdict and false-completion. GPT-6.2 Sol final closure found no P0/P1/P2 and accepted the offline boundary. The child remains credential-free, descriptor-only and sole verdict authority. This is not a provider run, all-attempt accounting, score, solve-rate, latency, cleanup, Windows, or performance result.
- Confirmed SDK finish marker event recovery: focused Step recovery/runtime event/scheduler/protocol/Pi bridge/mock E2E `184 passed`, final malformed-marker closure focused `86 passed`; network-denied full Python `922 passed`와 preserved parser/oracle known failure `1 failed`, `0 skipped`. Real FastAPI/temp SQLite/fake-sidecar cut, worker-independent recovery, strict marker phases, fresh-GET 404 disposition과 stopped/completed response-loss replay를 포함한다. GPT-6.2 Sol final closure는 P0/P1/P2 없이 `accepted`; provider/evaluator/cleanup/Windows는 실행하지 않았다.
- Python Pi SDK Execute bridge: focused `141 passed`; parent focused recheck `101 passed`; full Python `876 passed`와 preserved parser/oracle known failure `1 failed`; Node `31 passed`; frontend `26 passed`와 production build; GPT-6.2 Sol `accepted-with-notes`, P0/P1 없음. Provider/network/model call은 없음.
- Node Pi SDK boundary: offline `npm ci --ignore-scripts --no-audit --no-fund --offline`; `npm test` `31 passed`; generated-registry/ToolDispatcher Python focused `48 passed`; proxy-denied full Python `835 passed`와 preserved parser/oracle known failure `1 failed`; GPT-6.2 Sol `accepted`. Provider/network/model call은 없음.
- Controlled ToolDispatcher acceptance-fix dedicated ToolDispatcher/Artifact/in-process: `93 passed`, `0 failed`, `0 skipped`
- Controlled ToolDispatcher core + incremental Fact/Artifact/Execute/Decision focused, network denied: `239 passed`, `0 failed`, `0 skipped`
- Controlled ToolDispatcher core network-denied full `cairn/tests`: `792 passed`, 보존된 parser/oracle known failure `1 failed`, `0 skipped`
- Controlled ToolDispatcher changed Python/test compile과 `git diff --check`: pass
- S2b final HTTP-boundary fixes: Artifact focused `43 passed`, `0 failed`; full `cairn/tests`: `742 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile과 `git diff --check` pass; findings fixed/local verified, no further review or acceptance loop claimed
- S2a live Fact focused: `27 passed`, `0 failed`, `0 skipped`; full `cairn/tests`: `699 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile과 `git diff --check` pass
- S1/PR-03 Unit C final-convergence focused protocol/recovery/task/scheduler/mock/automation/planning, network denied: `202 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit C final-convergence network-denied full: `666 passed`, 보존된 parser/oracle known failure `1 failed`, `0 skipped`
- S1/PR-03 Unit C changed Python compile과 `git diff --check`: pass
- S1/PR-03 Unit B post-fix decision automation: `64 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit B post-fix decision/planning/server/status/mock/migration focused, network denied: `172 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit B post-fix network-denied full: `618 passed`, 보존된 parser/oracle known failure `1 failed`, `0 skipped`
- S1/PR-03 Unit B post-fix changed Python compile과 `git diff --check`: pass
- S1/PR-03 planning/relevant-event dedicated: `28 passed`, `0 failed`, `0 skipped`
- S1/PR-03 GPT-6.2 recheck planning/server/automation focused: `91 passed`, `0 failed`, `0 skipped`
- S1/PR-03 prerequisite network-denied full: `584 passed`, 보존된 parser/oracle known failure `1 failed`, `0 skipped`
- S1/PR-03 prerequisite relevant-event `EXPLAIN QUERY PLAN`: existing `sqlite_autoindex_events_1 (project_id=? AND event_seq>?)` 사용, new index 없음
- S1/PR-03 prerequisite changed server Python compile: pass
- S1/PR-03 Unit A decision regression: `30 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit A decision/server/goals/status/migration/mock focused: `111 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit A execution/status compatibility focused: `70 passed`, `0 failed`, `0 skipped`
- S1/PR-03 Unit A network-denied full: `556 passed`, 보존된 parser/oracle known failure `1 failed`, `0 skipped`
- S1/PR-03 Unit A changed Python `py_compile`과 `git diff --check`: pass
- S0 focused mock end-to-end including cutoff race, digest, isolation and both offline oracle cases: `22 passed`, `0 failed`, `0 skipped`
- S0 compile/docs/diff checks: test module `py_compile` and `git diff --check` pass
- S0 network-denied full `cairn/tests`: `526 passed`, 아래 원본 known failure `1 failed`, `0 skipped`
- Network-denied status/lifecycle/receipt/server/mock focused: `98 passed`, `0 failed`, `0 skipped`
- Auth middleware/router: `38 passed`, `0 failed`, `0 skipped`
- Frontend unit: `25 passed`, `0 failed`; temporary external `VITE_OUT_DIR` production build pass (chunk-size warning only)
- Network-denied full `cairn/tests`: `520 passed`, 아래 원본 known failure `1 failed`, `0 skipped`
- Network-denied protocol/scheduler/worker/recovery/mock/runtime-event focused: `83 passed`, `0 failed`, `0 skipped`
- B1 mock subprocess: `16 passed`, `0 failed`, `0 skipped`
- 이전 network-denied full `cairn/tests`: `501 passed`, 아래 원본 known failure `1 failed`, `0 skipped`
- 이전 process/local/runtime/cancellation focused: `62 passed`, `0 failed`, `0 skipped`
- Process observation tests: `19 passed`; fake-only ENOSYS fallback, missing waitid attribute, ECHILD/unexpected-error fail-closed, missing SIGKILL root fallback, concurrent cancel ordering, before/after request, timeout/read-error evidence를 포함
- TaskCancellation/HeartbeatLease regression은 focused `test_runtime_logic.py`의 `6 passed`에 포함
- 이전 lifecycle/event/server focused: `66 passed`
- 이전 cleanup exact-type regression: `12 passed`
- Independent review: Project status receipt/CAS 첫 review는 response-loss path, 두 번째는 navigation/auth receipt recovery, 세 번째는 cookie/auth-confirm/draft path, 네 번째 GPT-6.2 Sol review는 auth-router cookie ownership과 boot/refresh/delete/load/toast generation path로 `blocked`; fourth findings fixed, fifth exact-model re-review `pending`. LocalProcess ownership/portability fix GPT-6.1 Sol은 `accepted with notes`; lifecycle event unit과 bounded runtime-terminal producer/recovery foundation은 `accepted`

## 실행하지 않은 검증

- `not_run`: 구현·offline-tested된 actual-provider structural smoke runner의 실제 credential/provider/model/network 호출과 provider trace/evaluator verdict, repeated benchmark/solve-rate, cleanup supervision, Windows native, CLI/SDK bundle comparison 및 performance comparison. Live gate는 source-reviewed `openai` + `gpt-daybreak-blue-latest`로만 제한되며 positive wall/input/output/cost cap 결정이 필요하다. Cap은 provider-side hard stop이 아니고 credential command는 Pi auth state를 refresh/persist할 수 있으며 report agent와 cleanup 증거는 이 smoke에 없다.
- `not_run`: S1/PR-03 Unit A 마지막 historical status/release-lease binding 보정 뒤 final acceptance review; findings fixed 상태는 accepted release가 아님
- `not_run`: Unit C의 별도 live/provider/target acceptance; final convergence findings는 로컬 검증했지만 accepted release나 추가 review loop를 주장하지 않음
- `not_run`: Unit A actual provider/network/target, live Fact, SDK, cleanup/migration 변경과 performance comparison; 성능 향상을 주장하지 않음
- `not_run`: automation architecture/S0 final acceptance review; findings는 수정·로컬 검증했지만 accepted release를 주장하지 않음
- `not_run`: S0의 실제 model/provider/network/target 실행, CTF solve-rate, 반복 분포, production latency/performance 비교; mock 두 sample로 성능 향상을 주장하지 않음
- `not_run`: CLI/SDK transport-only parity; prompt/model-visible context/tool-schema digest가 일치하지 않으면 bundle comparison으로만 기록
- `not_run`: bounded Project status receipt/CAS fourth-review fixes의 다섯 번째 independent exact-model GPT-6.2 Sol re-review; 현재 `pending`이며 automation 우선순위 뒤로 미룸
- `not_run`: 실제 browser multi-user cookie ordering, mounted React confirmation/draft와 실제 운영 DB status response-loss replay; in-process cookie-jar ordering, authenticated clients와 dependency-free frontend unit/build만 검증
- `not_run`: 실제 supervisor 관측에 근거한 `cleanup_confirmed` producer; root-exit/Windows/container 잔존 process가 unknown임
- `not_run`: real DB 또는 실제 provider/target을 사용한 runtime-terminal 전송; fake와 in-process server만 검증
- `not_run`: root-exit child를 reuse-safe하게 소유·reap하는 supervisor wrapper
- `not_run`: ToolDispatcher whole-invocation file lock의 Windows native 동작; POSIX `flock` 결과를 Windows 통과로 간주하지 않음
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
