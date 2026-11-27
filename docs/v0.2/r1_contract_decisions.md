# Rabbit v0.2 R1 계약 결정

이 문서는 PR-02의 첫 구현 단위에서 확정한 범위와 아직 확정하지 않은 계약을 기록한다. 이 단위는 versioned additive migration과 저장 기반만 제공하며 PR-02 전체 완료를 뜻하지 않는다.

## 명시적 migration과 startup

- `cairn migrate --db-path <path>`가 legacy bootstrap/conversion, 기존 auth/product schema 준비, R1 migration을 실행하는 명시적 entry point다.
- `cairn serve`는 `schema_migrations`의 예상 version/source/checksum을 읽어 검증할 뿐 schema를 변경하지 않는다. DB가 없거나 migration이 pending이거나 checksum이 다르면 startup은 fail closed 한다.
- `cairn serve --migrate`는 backup과 copy 검증을 끝낸 운영자가 명시적으로 선택하는 로컬 호환 경로다. Docker Compose의 기본 server command는 migration을 실행하지 않는다. 새 설치와 upgrade 모두 별도 `cairn migrate` 단계가 필요하다.
- 같은 migration의 재실행은 no-op이다. R1 DDL, backfill, migration row는 하나의 짧은 SQLite transaction이며 model, HTTP, process 작업을 포함하지 않는다.

## baseline `source_commit`의 의미

`schema_migrations.source_commit`의 `bbb66eb8197fb667089509463a3a523abc9b15aa`는 migration을 설계하고 검증한 pinned upstream Rabbit baseline을 뜻한다. 실행 중인 fork의 현재 HEAD나 migration을 적용한 운영자의 checkout SHA를 뜻하지 않는다. migration SQL의 결정적 SHA-256은 별도 `migration_checksum`에 저장한다.

## PR-02 분할

이번 첫 단위에는 다음만 포함한다.

- Project/Step/Fact/Finding의 additive R1 column과 legacy backfill.
- `executions`, `events`, `receipts`, `artifacts`, `fact_artifacts`의 제약을 포함한 저장 substrate.
- 기존 Project의 `legacy`/stopped 격리, 열린 lease display 정리, 기존 Finding의 candidate/`legacy_import` 초기화. 명시적 upgrade가 생기기 전 legacy Project의 core mutation, resume/reopen, report enrichment와 product mutation을 거부한다. 읽기와 기존 projection 재구성은 허용한다.
- 종료된 Step의 worker attribution과 기존 screenshot bytes/hash, Finding projection을 보존한다.
- 새 Project의 명시적 `strict_v1` 및 0 revision/generation 저장.

`POST /projects`에는 authenticated actor, RFC 8785 request hash, `Idempotency-Key`, 원래 201 response replay와 K/P/E response header를 domain row와 같은 transaction으로 연결했다. Operator Hint 생성도 Hint, scoped counter, `knowledge_revision`, `hint.created` event와 receipt를 한 transaction으로 commit한다. 아직 포함하지 않는 항목은 나머지 operator/Decide strict mutation의 receipt/revision, trusted reconciliation/cleanup, Artifact upload, tool invocation과 새 endpoint다. 따라서 PR-02는 `in_progress`이며 두 경로만으로 R-AC-04/05/33 전체를 충족했다고 보지 않는다.

## strict 활성화 gate

가이드의 PR 순서에는 계약 의존 충돌이 있다. PR-02의 strict guard는 execution owner, revoke/expire, epoch/generation 검증을 요구하지만 해당 의미는 PR-05가 완성한다. `worker` body나 미검증 header를 임시 권한으로 사용하지 않는다.

일관된 구현 순서는 다음과 같다.

1. PR-02에서 operator와 최초 Project 생성의 actor, RFC 8785 hash, receipt와 revision 원자성을 구현한다. Project 생성과 operator Hint 경로는 연결을 완료했다.
2. execution-scoped Goal/Step/Finding/Decide mutation은 PR-05 identity가 연결될 때까지 fail closed 한다.
3. PR-05에서 claim이 발급한 execution/epoch/generation을 공통 validator에 연결한 뒤 dispatcher 경로를 연다.

Execute claim의 서버 단위는 `/projects/{project_id}/steps/{step_id}/claim`에서 host actor와 key를 검증하고 `execution_id/project_epoch/generation/lease_expires_at`을 서버가 발급한다. 같은 claim replay는 현재 execution이 여전히 active일 때만 원래 Step과 metadata를 반환한다. Dispatcher는 이 claim을 별도 호출하고 응답 header를 불변 identity로 검증해 RunningTask, Execute task, heartbeat lease와 recovery record까지 전달한다.

Step heartbeat와 `/intents/{id}/heartbeat` alias는 동일한 공통 transition을 사용한다. host actor, `Idempotency-Key`, `X-Rabbit-Execution-Id`, `X-Rabbit-Project-Epoch`, `X-Rabbit-Generation`과 현재 owner/project/epoch/generation/active pointer/unexpired lease를 receipt 조회 전에 검사한다. 최초 heartbeat만 claimed→running과 `started_at` 설정을 수행하고 서버 시계로 lease와 Step heartbeat를 연장하며, 동일 key/body/identity replay는 저장 응답을 반환해 다시 연장하지 않는다. heartbeat는 K/P/E를 올리지 않는다.

Dispatcher는 claim 호출 전에 `claim_pending` checkpoint에 worker identity, submission key, 시도 시각을 fsync/rename으로 저장한다. Compose에서는 이 authority journal을 `./datas/runtime/`에 bind mount하고 `CAIRN_RUNTIME_ROOT=/cairn/.runtime`으로 고정한다. Native 기본값은 config directory의 `.runtime`이며, 다른 persistent root는 같은 환경변수로 지정한다. 응답 손실, 성공 응답의 malformed JSON, identity header 손실 뒤에는 replacement claim을 만들지 않고 같은 key의 receipt를 복구한다. 유효 identity를 얻은 뒤에만 checkpoint에 execution tuple과 별도 stable release key를 결합하고 task를 submit한다. Transport/5xx uncertainty만 같은 key로 backoff retry하며, definitive 4xx는 `needs_attention`으로 격리해 다른 Step 선택을 막지 않는다.

Step release와 `/intents/{id}/release` alias는 host actor, idempotency key와 full execution tuple을 요구한다. 활성 execution만 cancel/revoke/finish하고 정확히 일치하는 Step pointer/worker/heartbeat를 지우며 generation을 증가시킨다. lifecycle event, response receipt와 domain transition은 한 transaction이고 같은 key replay는 terminalization 뒤에도 원 응답 metadata를 돌려준다. cleanup/effect certainty가 없으므로 `cleanup_confirmed=0`을 유지하고 `reconciliation_required=1`로 격리해 새 claim을 막는다.

Step conclude와 `/intents/{id}/conclude` alias는 하나의 공통 transition을 사용하며 host actor, idempotency key, full execution tuple과 만료되지 않은 현재 lease를 요구한다. Fact provenance, 선택적 candidate Finding과 기존 취약점 projection, Step·execution 종료, K/P/E 증가, `step.finished` event와 receipt는 하나의 `BEGIN IMMEDIATE` transaction에서 commit한다. 성공 뒤 응답이 유실되면 현재 authenticated owner만 동일 execution·body·key로 원래 receipt를 복구할 수 있고, 새 key나 stale identity는 successor 정보를 노출하지 않는 409를 받는다. Dispatcher는 action 전 durable `commit_key`를 checkpoint하고 불확실한 conclude를 release하지 않으며 동일 command만 replay한다. Transport, malformed success와 5xx는 `commit_pending`으로 같은 key recovery를 계속하고, definitive 4xx는 즉시 `needs_attention`으로 격리한다.

Claim·heartbeat·release·conclude fencing에 더해 strict Execute expiry와 Project stop/resume epoch fence를 연결했다. Expiry는 authoritative `executions.lease_expires_at`만 사용해 active execution을 원자적으로 `expired` 처리하고, 정확히 일치하는 Step tuple만 generation 증가·reconciliation 격리하며 execution별 bounded event를 남긴다. Project stop은 한 transaction에서 epoch를 증가시키고 active execution을 revoke/cancel한 뒤 matching Step을 격리하며, clean resume만 epoch를 다시 증가시킨다. 늦은 tuple은 409로 거절되고 자동 reclaim은 하지 않는다.

Host lifecycle 수신 경로는 `POST /projects/{project_id}/executions/{execution_id}/events`로 확정했다. Production auth를 통과한 internal host actor만 caller-owned `Idempotency-Key`와 canonical execution ID, stored epoch/generation을 제출할 수 있다. 이 경로는 historical lifecycle 예외라 현재 Project epoch/status, lease, active Step pointer를 요구하지 않지만 저장된 execution owner tuple은 receipt 조회 전에 검사한다. RFC 8785 request hash에는 검증된 discriminated body, path, full execution identity가 들어가며 receipt는 execution에 FK로 묶인다.

현재 허용 type은 `runtime_terminal`과 `cleanup_confirmed`뿐이다. 두 type은 execution별 하나의 `runtime_seq`를 공유하며 write lock 아래 기존 typed envelope의 최대값 다음 번호만 받는다. Event payload는 `{runtime_seq,payload}`로 제한하고 actor는 별도 column에 저장한다. 이 write는 Project E만 증가시키며 K/P를 바꾸지 않는다. `runtime_terminal`은 관측 기록일 뿐 succeeded domain 결과, Step quarantine, cleanup 상태를 수정하지 않는다.

`cleanup_confirmed`는 claimed/running execution에는 거부하고 terminal execution의 `cleanup_confirmed`를 false→true로만 바꾼다. 같은 key replay는 원 응답/metadata를 돌려주지만 true 상태의 새 key는 거부한다. Cleanup은 `steps.reconciliation_required`를 지우지 않는다. 따라서 succeeded execution의 clean Step은 cleanup 뒤 stopped Project resume guard를 통과할 수 있지만 cancelled/expired quarantined Step은 cleanup만으로 resume/reclaim할 수 없다.

Lifecycle 수신 단위는 process supervisor나 cleanup caller를 연결하지 않았고 fake cleanup 관측도 만들지 않았다. 이후 단위 label `R1/PR-05 receipt-backed runtime_terminal producer`에서 Execute control outcome의 caller와 worker-independent event-only recovery만 연결했다. GPT-6.1 Sol 최종 재리뷰는 이 bounded producer/recovery foundation을 accepted로 판정했다. Parent promotion이나 PR-05/R1 전체 완료, physical cleanup certainty 또는 multi-writer sequence resynchronization을 주장하지 않는다.

## dispatcher runtime_terminal producer contract map

- `CairnClient.record_runtime_event(project_id, identity, runtime_seq, type, payload, idempotency_key)`는 `/projects/{project_id}/executions/{execution_id}/events`, full identity headers와 caller-owned key를 그대로 사용한다. 성공 response는 strict response model과 요청 execution/sequence/type 일치를 검증한다. Transport, uncertain success, 5xx만 같은 key로 최대 한 번 즉시 재시도한다.
- Step authority record는 claim HTTP 전에 `runtime_seq=0`, explicit `runtime_terminal_recorded=false`와 stable `runtime_terminal_key`를 저장하며 모든 새 recovery 상태에서 세 필드를 검증·보존한다. Event send 전 `runtime_event_pending`에 exact body, target `last+1`, `post_event_status`, 원래 task outcome을 fsync하며 pending terminal의 flag는 반드시 false여야 한다.
- Accepted/replayed response는 returned sequence와 `runtime_terminal_recorded=true`를 함께 저장하고 post status를 복원한다. Transport/uncertain/5xx는 event command만 later retry하며 process action, conclude와 release를 replay하지 않는다. Definitive 4xx는 `needs_attention`이다. Ack 뒤 checkpoint save가 실패하면 durable pending body/key/false flag가 남아 동일 command만 복구한다.
- Scheduler는 active/inactive Project와 claimed/concluded Step의 eligible event checkpoint를 다른 Decide/Execute work보다 먼저 dedicated `run_runtime_event_task(client, project_id, step_id, recovery_store)`에 제출한다. 이 task는 journal을 직접 load하고 stored `ExecuteIdentity`를 검증한 뒤 `report_runtime_terminal`만 호출한다. WorkerConfig/worker identity, driver, container, heartbeat, release, conclude, cancellation, 새 claim을 요구하지 않는다.
- `runtime_event` RunningTask는 Step별 in-flight 중복과 global executor/per-project task capacity에는 포함될 수 있지만 execute release key를 요구하지 않고 `runtime_project_ids`, worker selection/busy, task history, health/failure/rejection cooldown을 변경하지 않는다. Normal `_try_dispatch_project` execute recovery 후보에는 `runtime_event_pending`을 넣지 않는다.
- Actual terminal mapping은 success/commit-pending→`settled`, cancellation→`cancelled`, failed/unhealthy/rejected/needs-attention→`failed`이며 reason은 4096자로 제한하고 `exit_code=null`이다. `summary_pending`에는 emit하지 않는다. `commit_pending` event 성공 뒤에는 `commit_pending`을 복원해 domain receipt만 복구한다. Terminal 중복 판단은 sequence 값이 아니라 explicit flag를 사용한다. flag가 false이면 현재 `runtime_seq+1`에 terminal을 만들고 true이면 만들지 않으므로 향후 다른 tool event가 sequence를 전진시켜도 terminal이 억제되지 않는다.
- Event delivery 상태는 domain outcome을 바꾸지 않는다. 성공 conclusion은 event가 durable pending이어도 `success`를 반환하고 checkpoint가 lifecycle 책임을 보존한다. Recovery store가 없는 경로는 action 전 만든 in-memory caller key로 best effort만 수행하며 durable delivery를 주장하지 않는다.
- 이 producer는 `runtime_terminal`만 만든다. `cleanup_confirmed`, reconciliation clear, reclaim은 구현하지 않았다. Root-exit child, Windows Job/process tree와 container child/sibling의 reuse-safe 잔존 process 관측이 없으므로 cleanup producer는 `not_run`이다.
- Legacy compatibility contract (guide 03 §7.2.7): 이 변경 전 version 1 journal에 필수 execution identity, authority keys, runtime fields 또는 `runtime_terminal_recorded`가 없으면 자동 migration이나 default 주입을 하지 않는다. Source file bytes를 그대로 보존하고 load 결과만 `needs_attention/checkpoint_unreadable`로 격리한다. Scheduler와 direct store-backed task entry 모두 해당 record로 release/action/event/claim/replacement key를 만들거나 source를 덮어쓰지 않는다. 검증된 운영자 import가 별도로 수행되기 전에는 attention 상태로 유지한다.
- 검증 contract: network-denied focused protocol/scheduler/worker/recovery/mock/runtime-event `83 passed`; B1 `16 passed`; full `501 passed`와 보존된 parser/oracle known failure 1건. Fake/InProcess server에서 `runtime_terminal=1`, `cleanup_confirmed event=0`, `execution.cleanup_confirmed=0`을 확인했다. 구현 commits는 `b38e3c1`, `dde7e2f`, `d1b44aa`이며 GPT-6.1 Sol 최종 재리뷰는 추가 finding 없이 bounded foundation을 `accepted`했다.
- 다음 action은 trusted reconciliation 또는 Project status receipt/CAS이며 cleanup emission이 아니다. 실제 DB/provider/target/Docker daemon/Windows/exploit 검증은 `not_run`이다.

## bounded Project status receipt/CAS contract map

- Commit `43e3b9d`는 기존 `PUT /projects/{project_id}/status` body/ProjectMeta 형태를 유지하고 required `Idempotency-Key`와 nonnegative `X-Rabbit-Expected-Project-Epoch`를 추가했다. Authenticated `request.state.actor_id`가 없으면 open mode에서도 401이며 system actor fallback은 없다.
- RFC 8785 envelope는 optional `expected_project_epoch`를 supplied인 경우만 포함하므로 기존 canonical fixture/digest는 바뀌지 않는다. Status hash는 null identity/null expected planning revision과 expected project epoch를 포함한다.
- 하나의 `BEGIN IMMEDIATE`에서 strict project quarantine 확인 뒤 actor-scoped `project:{id}` receipt를 epoch/status 검사보다 먼저 조회한다. Replay는 original ProjectMeta와 project/K/P/E metadata를 반환하고 mutation/expiry/guard를 실행하지 않는다. Same key의 target/epoch 변경은 idempotency conflict다.
- Receipt miss는 exact project epoch를 비교한다. Stale는 current state를 공개하지 않는 bounded conflict이고 receipt를 만들지 않는다. Exact-epoch same-status는 event/epoch/domain 변화 없는 200 receipt다. Legacy와 completed command는 receipt를 만들지 않는다.
- Actual stop은 기존 execution cancellation/revoke, matching Step generation fence와 reconciliation quarantine, compatibility display clear와 Decide clear를 보존한다. Resume은 active/uncertain/reconciliation/cleanup guard를 그대로 유지한다. Transition, lifecycle/status events, ProjectMeta metadata와 receipt는 함께 commit/rollback한다.
- Goal route와 legacy Project completion의 active→completed, reopen의 completed→active는 current-status predicate로 `project_epoch`를 actual transition마다 한 번 증가시켜 ABA를 닫는다. `/status` body에는 completed를 추가하지 않았다.
- ProjectMeta/Summary는 additive nonnegative `project_epoch`를 노출한다. Signed-in App은 `{actorId,projectId,targetStatus,expectedEpoch,signature,key}` 전체와 in-flight ownership을 actor/project key로 보존한다. Projects list와 Workspace는 현재 actor/project의 pending command만 표시·재시도한다. Request path/body/key/expected epoch는 pending command만으로 만들며 matching ID/status와 exact `expectedEpoch+1`만 valid success로 인정한다. 401/403과 transport/unreadable success/5xx는 command를 유지하고 definitive route 4xx 또는 valid success만 동일 pending object를 clear한다. Submission은 actor/auth generation을 capture하고 stale completion의 UI effects를 차단한다. Boot `/me`는 App-level single-flight이며 login follow-up은 이전 probe와 겹치지 않는다. Logout transition은 single-flight이며 모든 auth transition은 confirmation을 cancel한다. Refresh registry는 actor sequence와 actor/project sequence를 단조 보존하고 Workspace background refresh는 draft/modal을 reset하지 않는다. List/detail loads는 latest request, unmount와 auth generation으로 fence한다. Confirmed Project deletion은 dispatch 전후 origin generation을 검사하고 success response에서 origin command만 discard하며 stale toast/load/navigation을 차단한다.
- Protected middleware success와 401/302 및 `/api/auth/me`, `/api/auth/password` invalid-session rejection은 모두 cookie-neutral이다. Middleware는 presented cookie 검증, expired row 삭제, authoritative DB `expires_at` sliding extension을 유지하지만 browser cookie의 fixed register/login `Max-Age` cap을 재발급하지 않는다. Cookie create는 register/login, clear는 explicit logout만 소유한다; wrong-current-password와 password success도 cookie-neutral이다.
- 첫 GPT-6.2 Sol review는 same-view response-loss path, 두 번째는 A/B/list navigation과 auth-before-receipt recovery, 세 번째는 cookie/auth-confirm/draft path, 네 번째는 auth-router cookie ownership과 boot/refresh/delete/load/toast generation path로 이 단위를 block했다. Fourth-review follow-up은 App-level probe, retained refresh registry, auth-fenced Delete/load/toast와 cookie-neutral auth-router regression을 추가했다. 검증은 focused backend `98 passed`, auth middleware/router `38 passed`, frontend `25 passed`, temporary external `VITE_OUT_DIR` production build pass, network-denied full `520 passed`와 기존 parser/oracle known failure 1건이다. 다섯 번째 independent exact-model GPT-6.2 Sol re-review는 `pending`이며 accepted를 주장하지 않는다.
- 이 bounded unit은 cleanup producer, trusted reconciliation clear, reclaim, RBAC claim, Decide work 또는 multi-writer event resync를 구현하지 않았고 PR-05/R1 전체 완료가 아니다.

Trusted reconciliation과 automatic reclaim, Decide execution identity, live Fact/finish 분리는 여전히 blocker다.

## receipt 기반 결정

1. **Actor identity:** 기존 authenticated UI session은 `user:{users.id}`, 현재 단일 internal service token 경로는 `service:dispatcher`를 사용한다. 표시용 `worker` 문자열은 actor identity로 사용하지 않는다. PR-05 execution owner는 이 service actor와 별도 execution ID로 연결한다.
2. **RFC 8785:** Python은 Apache-2.0, dependency-free `rfc8785==0.1.4`를 고정한다. `fixtures/canonical_hash_cases.json`에서 가져온 UTF-8/digest fixture를 Python과 향후 Node sidecar가 함께 검증한다. 일반 `json.dumps(sort_keys=True)`는 request hash에 사용하지 않는다.
3. **Receipt scope:** actor는 unique scope에 포함하고 request hash에는 method, 실제 path, 검증된 body, execution identity와 expected planning revision을 포함한다. 인증 secret과 idempotency key 자체는 hash에서 제외한다. `project-create` receipt는 Project 삭제 transaction에서 FK를 분리해 key tombstone으로 보존한다.
4. **Client retry:** frontend는 유효한 Project ID를 읽기 전에는 pending creation key를 지우지 않는다. Receipt-backed Project/Hint의 동일 입력 retry만 원래 key 사용을 안내한다. Receipt가 없는 writer의 unreadable success는 이미 반영됐을 수 있다고 표시하고 상태 확인 전 재제출을 권하지 않는다.

## automation 우선순위와 다음 work contract

- 현재 solver contract는 [automation architecture](automation_architecture.md)다. Candidate A의 Server-owned immutable snapshot, atomic `PlanDelta`, consumed-K를 base로 하고 Candidate B의 terminal Fact invariant와 managed-CLI parity, Candidate C의 explicit parity `not_run` rule만 graft했다.
- S0는 기존 mock Decide → Execute → Decide chain 주변의 test-only offline scripted measurement다. Fresh temporary DB와 report-agent isolation, explicit mock backend/profile, fixed seed/source revision, full public workload fixture digest, unique sample ID, external verdict, weighted milestone, timeout과 monotonic elapsed/first-valid timing을 기록한다. 하나의 monotonic deadline과 serialized `between_dispatch_rounds` cutoff를 쓰며 remaining budget으로 Future wait를 제한하지만 process hard cancellation을 주장하지 않는다. Provider usage/cost와 unavailable tool counts는 `null`이다.
- S0의 accepted/rejected 두 sample은 모두 Rabbit `completed`에 도달하지만 external oracle만 `solved`를 정한다. Deadline 뒤 처음 관측한 `completed`는 `timeout=true`, external `censored`, unsolved/milestone 0/first-valid `null`로 serialize한다. Expected evidence는 test oracle에만 있고 Objective/초기 graph, fixture digest와 manifest/result에 넣지 않는다. Manifest/result pair는 각 sample의 `tmp_path` 아래에 쓰고 다시 strict parse한다.
- S0는 production schema/table/API/scheduler를 추가하지 않으며 CTF solve-rate 또는 production latency baseline이 아니다. Focused mock file은 `22 passed`; network-denied full은 `526 passed`와 보존된 parser/oracle known failure `1 failed`; compile과 diff check는 pass했다.
- 두 GPT-6.2 timing/digest/isolation review에서 확인한 finding은 absolute deadline, `concurrent.futures.wait` snapshot, cutoff-before-status-read와 회귀로 보정했다. Final acceptance는 pending이며 accepted를 주장하지 않는다. `not_run`: 실제 provider/network/target, 반복 분포/성능 비교, managed-CLI/SDK parity. 성능 향상이나 PR 완료를 주장하지 않는다.
- S1/PR-03 Unit A의 immutable Decision claim/snapshot/heartbeat/release는 구현됐고 GPT-6.2 review findings 및 마지막 historical status/release-lease binding은 fixed, final acceptance는 pending이다. Unit B prerequisite인 retained planning-writer P/E와 relevant-event eligibility는 구현됐고 GPT-6.2 Sol rereview에서 `accepted`됐다. Atomic `PlanDelta` + consumed-K와 Unit C Dispatcher 전환은 별도 `not_run`이다. 그 다음 S2는 SDK-first가 아닌 controlled CLI live Fact와 finish의 existing-owned-Fact-or-one-final-Fact invariant다. Resource/dependency admission, context view와 SDK parity는 뒤따른다.
- bounded Project status CAS는 `in_progress`, fifth review는 `pending`이며 current automation priority 뒤로 미뤘다. Trusted reconciliation, automatic reclaim와 cleanup blocker는 해소됐다고 보지 않는다.

## S1/PR-03 Unit A immutable Decision claim contract map

- Internal host만 `POST /projects/{project_id}/decisions/claim`, snapshot GET, heartbeat와 release를 호출한다. 모든 POST는 bounded caller key를 요구하고 execution/project epoch/generation으로 heartbeat/release를 fence한다. 기존 `/decide/*`와 `/reason/*` body/route는 유지하지만 active automated Decision과 겹치지 않는다.
- Claim은 `BEGIN IMMEDIATE` 아래 actor/project/key receipt를 current graph/status보다 먼저 복구한다. Miss에서만 elapsed automated Decision과 compatibility lease를 정리하고 strict active Project를 검사한다. `build_project_detail` projection을 display lease 설정 전에 한 번 만들고 RFC 8785 bytes가 8 MiB 이하인지 확인한다. YAML export나 model/network 호출은 사용하지 않는다.
- Existing schema의 `kind=decide` execution, owner actor, epoch/generation, immutable input K/P/E, snapshot JSON/SHA-256, lease와 partial unique index를 그대로 쓴다. Migration version/statements/checksum은 바꾸지 않았다.
- `decision.claimed`는 execution/display/snapshot/receipt와 같은 transaction에서 기록한다. Snapshot graph의 K/P는 claim 직전 projection이고 stored input E는 own claimed event가 만든 sequence다. Claimed event와 transient display lease는 stored snapshot bytes를 다시 만들거나 수정하지 않는다.
- Same actor/project/key/body claim replay는 receipt envelope와 ProjectMeta identity/display, immutable execution metadata를 검증하고 `decision.claimed`의 request hash, submission-key SHA-256, original lease, worker/trigger와 input K/P/E/snapshot commitment를 확인한 뒤 original result를 반환한다. Historical lease는 mutable live heartbeat lease와 같을 필요가 없다. Heartbeat replay도 body/metadata/original lease syntax를 검증하고 release replay는 `dispatcher_release` status/reason과 exact `decision.released` event를 요구한다.
- Snapshot GET은 current internal actor가 stored execution owner인지와 project/execution/kind/epoch/generation을 검증하고 persisted UTF-8 bytes만 반환한다. Heartbeat는 exact current active tuple의 lease를 한 번 연장하고 same-key replay에서 재연장하지 않는다. Release/expiry/completion은 exact generation display만 지우므로 stale command가 successor display identity를 지우지 않는다. Completion은 active Decision을 `project_completed`로 terminalize하고 one terminal event를 같은 transaction에 기록한다.
- Shared `build_project_detail(conn, project_id, project_row=...)`가 ordinary GET과 claim의 유일한 ProjectDetail projection이다. Facts는 origin-first/id, Steps/Goals/Findings/Hints는 기존 primary key 뒤 unique ID tie-breaker로 total-order되며 source SQL ordering도 explicit하다. Claim path는 export를 호출하지 않는다.
- GPT-6.2 Unit A review findings는 fixed이고 final acceptance는 `pending`이다. Decision regression `30 passed`, decision/server/goals/status/migration/mock focused `111 passed`, execution/status compatibility `70 passed`, network-denied full `556 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`다. Provider/network/target, Unit B/C, live Fact, SDK, cleanup, migration, performance comparison은 `not_run`; 성능 향상은 주장하지 않는다.
- Unit B prerequisite contract: retained Step create/update(priority/goal/abandon), compatibility intent create, Goal create/update/delete/complete, compatibility Project complete와 reopen은 semantic state가 바뀔 때 caller transaction 안에서 P와 bounded planning event를 한 번만 증가시킨다. No-op PATCH는 revision/event가 없고 reopen은 Fact 때문에 K도 한 번 증가한다. Variable ID audit metadata는 exact count와 첫 32개 sorted sample만 기록하고 command relation은 source 전체를 저장한다. Route authenticated actor가 authority이고 request의 creator/worker는 display data다. Compatibility completion은 canonical Goal event, intent alias는 canonical Step event를 쓴다. Execute conclude의 existing one K/P/E `step.finished`는 그대로 authoritative하다.
- Relevant-event contract: durable allowlist는 정확히 `step.finished`, `decision.released`, `decision.expired`, `decision.continue_required`다. `decision.claimed/applied/incomplete/cancelled`, planning CRUD, heartbeat/runtime telemetry와 replay는 제외한다. Summary의 `decision_event_pending`은 acknowledged E보다 새 allowlisted event의 Server-owned `EXISTS`이며 raw E inequality는 금지한다. Summary revision/generation field는 Python fixture compatibility를 위해 additive default를 가진다.
- GPT-6.2 prerequisite finding은 수정했고 Sol rereview는 `accepted`다. Verification은 dedicated `28 passed`, planning/server/automation focused recheck `91 passed`, network-denied full `584 passed`와 보존된 parser/oracle known failure `1 failed`, `0 skipped`다. Query plan은 existing events PK `(project_id,event_seq)`를 사용한다. DDL/schema/checksum/index, PlanDelta, consumed-K, Dispatcher, live Fact, SDK, migration/security 변경과 performance claim은 없다.

## rollback 경계

임의 down-migration은 제공하지 않는다. 새 writer를 중지하고 DB/artifact/checkpoint의 일치하는 backup과 호환 binary를 복원한다. migration 실패 시 R1 transaction은 R1 row와 R1 column/table을 함께 rollback하지만, 그 전에 실행된 legacy bootstrap/conversion은 기존 명시적 이행 동작으로 남을 수 있으므로 운영 migration 전 backup이 필요하다.
