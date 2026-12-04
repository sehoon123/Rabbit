# V14 packages 3–12: project review authority fences, availability, operator review and capacity

The server admission brake owns authority. The dispatcher interlock below adds
suppression, not permission. V16 installs the server-owned membership marker
but enrolls no project. The [offline enrollment procedure](v14-release-procedure.md#enrollment-day-explicit-opt-in-offline)
owns explicit enrollment with an operator-attested coverage cut.
Membership survives until whole-project deletion and is independent
of the review ledger. An absent marker after a successful lookup bypasses the
review admission brake; unreadable membership or missing/invalid governed
coverage denies fresh work. An `observed` head is not itself authorization.

## P3 server route matrix

All paths retain their existing authentication, request identity and state checks.
Here “replay” means one accepted by the **existing** receipt/fence rules, not any
request with a reused key. Fresh decisions share the same `BEGIN IMMEDIATE` with
allocation; the elapsed decision is checked again after preparation/readback.

| Server path | Fresh mutation | Exact replay / readback / cleanup when held |
| --- | --- | --- |
| `POST /projects/{id}/decisions/claim` | Gate and charge one Decide claim | Existing committed claim replay; state/snapshot reads, release and expiry unchanged |
| `POST /projects/{id}/steps/{step}/claim` | Gate and charge one Execute claim | Existing committed claim replay; `/claim/receipt` is proof-only (missing is not a claim); release and expiry unchanged |
| `POST /projects/{id}/decide/claim`, `/reason/claim` | Gate and charge one new compatibility lease, no synthetic graph claim event | Same-worker no-refresh readback and existing compatibility release unchanged |
| `POST /projects/{id}/steps`, `/intents` | Gate with or without a worker; charge only when creation assigns a worker, no synthetic graph claim event | No creation replay lane |
| `POST /projects/{id}/artifacts` | Gate fresh registration after receipt discrimination, do not charge | Existing exact receipt replay and artifact reads unchanged |
| `POST /projects/{id}/steps/{step}/reconcile`, `/retry-approval` | Gate `retry_safe`: it clears quarantine and advances generation; do not charge | Existing exact receipt replay, authenticated cleanup evidence and no-retry disposition unchanged |
| Authenticated Stop, cancellation and cleanup evidence | Not fresh grants | Existing epoch/generation/cleanup proof and retirement rules unchanged |

A successful twelfth claim commits its charge and the typed claim-budget hold in
one transaction. At the elapsed cutoff, including exact equality, elapsed takes
precedence over a prospective twelfth charge. If due after preparation, the
server rolls back provisional work, commits the elapsed hold, and then returns
`409 PROJECT_REVIEW_REQUIRED` (`retryable: false`, `hold_persisted: true`). The
same code with `hold_persisted: false` means denial without a confirmed durable
hold, e.g. when a clock, coverage or write fault prevents confirmation.

The independent watchdog seeks membership in pages of at most 64 projects and
uses the index of unresolved top-level Goals. Time due is the trusted anchor
plus four wall-clock hours, including downtime. Detection is the actual server
sample in the serialized evaluation; this can lag due time. An operator-visible
time requires a separate post-commit observation, not an estimate fabricated by
the brake. No watchdog result substitutes for the admission recheck.

## P4 server write route matrix

Source anchors below are relative to `cairn/src/cairn/`. The P3 fences above
also cover both direct Step creation routes (`server/routers/steps.py:create_step`
and `server/routers/intents.py:create_intent`), artifact registration
(`server/artifacts.py:register_artifact`) and both retry-authorizing reconciliation
routes (`server/executions.py:reconcile_step_retry_safe_command`). P4 does not
charge claims. It reuses `server/project_review_admission.py:review_write_transaction`
for the fresh write and its receipt, if any. The final elapsed check uses the
unresolved roots from **before** staging: completing a Goal in the pending
transaction cannot remove it from that transaction's review check. If the
cutoff is due, the staged fresh writes roll back before the hold is recorded.

| Server path | Fresh authority denied under review | Replay / preservation when held | Source anchor |
| --- | --- | --- | --- |
| `POST /projects/{id}/decisions/{execution}/apply` | Every unapplied PlanDelta, including Step creation, completion and no-op results | Exact committed Apply replay only, with existing claim, frozen-basis and receipt validation | `server/automation.py:apply_plan_delta` |
| `POST /projects/{id}/decisions/{execution}/heartbeat` | New Decide lease extension and heartbeat commitment | Existing exact receipt/heartbeat-chain replay, never a lease extension | `server/automation.py:heartbeat_decision` |
| `POST /projects/{id}/steps/{step}/facts` | New worker Fact publication | Existing exact publication replay | `server/executions.py:publish_fact_command` |
| `POST /projects/{id}/steps/{step}/finish` | Finish even if the outcome Fact was already published | Existing exact finish replay | `server/executions.py:finish_step_command` |
| `POST /projects/{id}/steps/{step}/conclude`, `/intents/{step}/conclude` | New conclusion, Fact and optional Finding | Existing exact conclude replay, including alias-specific request binding | `server/routers/steps.py:conclude_transition`, `server/routers/intents.py:conclude` |
| `POST /projects/{id}/steps/{step}/heartbeat`, `/intents/{step}/heartbeat` | New Execute lease extension and heartbeat commitment | Existing exact receipt/heartbeat-chain replay, with current execution checks; no lease extension | `server/routers/steps.py:heartbeat_transition`, `server/routers/intents.py:heartbeat` |
| `POST /projects/{id}/decide/heartbeat`, `/reason/heartbeat` | Every compatibility Decide lease refresh | No heartbeat receipt; same-worker **claim** readback remains a no-refresh operation | `server/routers/projects.py:heartbeat_project_decide`, `heartbeat_project_reason` |
| `POST /projects/{id}/complete`, `/goals/{goal}/complete` | Legacy and explicit Goal completion outside Apply, including any project completion/cancellation it would trigger | No completion receipt; authenticated Stop and actual cancellation evidence remain separate | `server/routers/projects.py:complete_project`, `server/routers/goals.py:complete_goal` |
| `POST /projects/{id}/goals` | New root or sub-Goal | No creation receipt | `server/routers/goals.py:create_goal` |
| `POST /projects/{id}/findings` | Direct Finding publication | No publication receipt; existing Finding reads unchanged | `server/routers/findings.py:create_finding` |
| `PATCH /projects/{id}/goals/{goal}` | Changed priority or description | No-op readback unchanged | `server/routers/goals.py:update_goal` |
| `PATCH /projects/{id}/steps/{step}` | Changed priority or Goal binding, including changes submitted together with abandonment | No-op readback and pure abandonment unchanged; no bypass for quarantine | `server/routers/steps.py:update_step` |

Host-bound commands keep host-only ownership checks. The compatibility,
completion, creation, publication and PATCH routes that already accept both
host and session credentials enforce the same refusal for both. Receipt
validation stays ahead of the fresh-work check; replay neither clears a hold
nor grants another write. These review fences do not apply without membership;
see the P7 matrix for the intentional exceptions to unenrolled live parity.

### Preserved release, evidence and negative-only lanes

| Server path | Existing behavior while held | Source anchor |
| --- | --- | --- |
| Decide/Execute `/release`, Intent `/release`, compatibility `/decide/release` and `/reason/release` | Valid releases and historical replay where supported keep existing ownership and quarantine checks | `server/automation.py:release_decision`, `server/routers/steps.py:release_transition`, `server/routers/intents.py:release`, `server/routers/projects.py:release_project_decide` / `release_project_reason` |
| Project list, detail, lifecycle, export and campaign reads; Decision `/state` | Existing strict and compatibility expiry still materializes where already supported; expiry is not cleanup proof | `server/routers/projects.py:list_projects` / `get_project` / `get_project_lifecycle`, `server/routers/export.py:_load_project_data`, `server/campaign_service.py:build_campaign_synthesis`, `server/automation.py:get_decision_state` / `expire_decision_executions`, `server/services.py:expire_workers` / `expire_decide_leases` |
| Execute `/claim/receipt`, Decide `/snapshot` and execution state reads | Existing proof-only lookup and owner/receipt checks; an absent receipt never allocates work | `server/routers/steps.py:claim`, `server/automation.py:get_decision_snapshot` / `get_decision_state`, `server/routers/runtime_events.py:get_execute_execution_state` |
| `PUT /projects/{id}/status` with `stopped` | Authenticated Stop and its existing receipt are unchanged; Stop fences epoch and quarantines uncertain work | `server/routers/projects.py:update_project_status` / `_stop_project` |
| `POST /projects/{id}/executions/{execution}/events` | `runtime_terminal` (including cancellation) and `cleanup_confirmed` still accept valid owned evidence and exactly replay receipts; terminal evidence alone does not confirm cleanup | `server/routers/runtime_events.py:record_runtime_lifecycle_event` |
| `PUT /projects/{id}/executions/{execution}/trace` | Terminal, owner-bound diagnostic upload and replay; does not grant authority for a Fact | `server/execution_traces.py:put_execution_trace`, `server/executions.py:publish_fact_command` |
| Offline cleanup attestations | Existing exact attestation predicates and replay; no synthetic Stop, outcome or cleanup confirmation | `server/cleanup_recovery.py:attest_host_reboot` / `attest_process_absence` / `exact_cleanup_attestation` |
| `DELETE /projects/{id}/goals/{goal}`, pure Step abandonment, `POST /projects/{id}/steps/{step}/retry-decline` | Only unused active sub-Goal deletion, ordinary Step abandonment and existing execution-bound no-retry/retirement under their own checks | `server/routers/goals.py:delete_sub_goal`, `server/routers/steps.py:update_step` / `decline_step_retry` |
| `POST /projects/{id}/hints` | Existing hint creation and receipts for review, including stopped/completed projects; no hold reset | `server/routers/hints.py:create_hint` |
| `POST /projects/{id}/evidence/commands` | Existing session-only evidence commands (including supersession and retraction); not verified progress or authorization to resume | `server/routers/evidence.py:submit_evidence_command` |
| Report Finding status, screenshot attachment and refresh | Existing report projection/enrichment only; does not create native Findings, register execution artifacts, or issue work | `server/routers/vulnerabilities.py:update_vulnerability_status` / `batch_update_vulnerability_status` / `upload_vulnerability_screenshot` / `refresh_vulnerabilities`, `server/finding_projection.py:sync_project_findings` |
| `POST /projects`, project title and whole-project deletion | New project instance, presentation-only edit, and existing authorized lifetime/deletion rules are not fresh work on a held instance | `server/routers/projects.py:create_project` / `update_project_title` / `delete_project` |

## P5 lifecycle route matrix

Resume and Reopen are fresh-work transitions, not ways to clear a review hold.
Their fences use the serialized review write transaction without charging a
claim. An otherwise valid fresh transition is denied with non-retryable
`409 PROJECT_REVIEW_REQUIRED`; `hold_persisted` distinguishes a durable hold
from a refusal caused by a coverage, clock or write fault.

| Server path | Fresh mutation under a hold | Replay / preservation when held | Source anchor |
| --- | --- | --- | --- |
| `PUT /projects/{id}/status`: Resume (`stopped` → `active`) | Deny before `_build_resume_plan`, including a Stop with `operator_retry_on_resume` whose cleanup proof would otherwise allow auto-reconciliation and a generation advance | Existing epoch, request identity and exact status receipt validation stay in place. Same-status no-ops are not fresh transitions. An accepted historical receipt neither changes current status nor authorizes a launch. | `server/routers/projects.py:update_project_status` / `_resume_project` / `_build_resume_plan` |
| `POST /projects/{id}/reopen` | Deny before reactivating completed Goals, clearing their completion metadata and sources, recording an external-feedback Fact and concluded Step, or reactivating the project at a new epoch. Reopen must not turn completed-Goal retirement back into eligibility. | No receipt lane. Existing authentication, completed-state, lease expiry and execution cleanup checks remain. | `server/routers/projects.py:reopen_project` |
| `PUT /projects/{id}/status`: Stop (`active` → `stopped`) | Authenticated Stop remains allowed and fences the epoch and quarantines uncertain executions; a hold is not a Stop. | Existing Stop receipts and replay checks unchanged. Stop does not confirm external cleanup. | `server/routers/projects.py:update_project_status` / `_stop_project` |
| `POST /projects/{id}/executions/{execution}/events` and other proof-checked cleanup lanes above | Cancellation and cleanup evidence remain accepted under the existing ownership, identity and proof requirements. A hold never suppresses cancellation evidence. | Existing receipt bodies, hashes and exact replay rules unchanged. Terminal evidence alone does not confirm cleanup. | `server/routers/runtime_events.py:record_runtime_lifecycle_event`, `server/cleanup_recovery.py` |

**K=0 is not fixed here.** Outside a hold, an initially serviced project with
zero knowledge revision, no eligible Step and no relevant event still has no
Decide trigger after Resume. P5 does not fabricate a Fact, decrement the
acknowledgement below zero, or emit a synthetic continuation. P8 owns operator
review and closure, which do not require Decide and must also work at K=0.

## P6 dispatcher interlock matrix

The server fence remains the authority. `/projects` adds a negative-only
`project_review_held` field to `ProjectSummary`: a persisted `held`,
`under_review` or `closed` head suppresses dispatch only with verified membership.
A retained V14/V15 head does not enroll a project. `false` or absent never grants
work. A typed `409 PROJECT_REVIEW_REQUIRED` with `retryable: false` denies that
operation; it is not `STALE_DECISION_FENCE`, a worker rejection, or a retryable
transport error. `hold_persisted: true` latches the project instance. An
unpersisted refusal suppresses work during a counted backoff (capped at 60
seconds), without establishing a durable hold. After backoff, ordinary server
admission or a healthy scheduling projection for a scheduling-capacity refusal
can resolve the transient block; a false summary alone cannot.

| Dispatcher path | Decision under review | Proof / preservation | Source anchor |
| --- | --- | --- | --- |
| Fresh Decide and Execute claims | Skip known blocked instances. A durable refusal leaves a terminal claim journal. A definite unpersisted denial before any execution is acquired keeps the original claim key, retry count and deadline for a fresh server admission check. | No receipt-only retry of a definitively denied claim; acquired executions and pending commits keep their existing recovery rules. | `dispatcher/scheduler/loop.py:_try_dispatch_project` / `_dispatch_decision` / `_dispatch_execute` |
| Decide snapshot/running recovery and Execute submit/summary recovery | No recovery launch or lease renewal after known denial; each process start still requires fresh fenced admission | A successful claim receipt only binds an execution. The final Decide heartbeat must explicitly say `X-Rabbit-Receipt-Replayed: false`; replay remains historical proof only, even when the lease in the receipt is unexpired. | `dispatcher/tasks/decide.py:_run_decide_task` / `_admit_running_decision`, `dispatcher/tasks/execute.py:_run_execute_task_once` / `_run_pi_sdk_task`, `dispatcher/runtime/heartbeat.py:HeartbeatLease` |
| Execute fallback summary and format repair | No model launch under review, even for summarization; the pre-spawn server check is also required here | Frozen output can still use the existing receipt recovery below | `dispatcher/tasks/execute.py:_try_conclude_fallback` / `_run_process` |
| Pending Decide Apply/Release, Execute Conclude, runtime terminal and cleanup | No process, heartbeat, or new claim in these lanes | Historically valid exact receipts and trusted proof retain their checks. Fresh Apply/Conclude with no receipt can still receive a terminal refusal; retain the original journal, do not retry the write. | `dispatcher/scheduler/loop.py:_try_dispatch_decision_receipt` / `_try_dispatch_execute_commit_replay` / `_try_dispatch_runtime_event`, `dispatcher/tasks/decide.py:_apply_pending`, `dispatcher/tasks/execute.py:run_execute_commit_replay` |
| Existing in-flight work | A confirmed hold requests local cancellation and, when active, uses the existing authenticated, epoch-bound Stop route once per instance/epoch, with a stable idempotency key. An unpersisted refusal does not cancel unrelated tasks or send Stop. | Neither Stop, a returned task, nor lease expiry proves exit. The internal status `project_reviews` exposes `cleanup_unconfirmed` until proof-aware status clears it; an unacknowledged cancellation remains an escalation. | `dispatcher/scheduler/loop.py:_contain_project_reviews`, `dispatcher/internal_api.py:build_status_snapshot`, `server/routers/projects.py:list_projects` / `update_project_status` |

Between a server hold commit and dispatcher observation, an old summary,
current execution state or successful receipt still gives no new authority.
The server refuses the next fresh command, including the independent heartbeat
immediately before process release. The dispatcher view, latch and cancellation
are defense in depth, not an atomic fence on an already-started or concurrently
releasing external process. No Stop or cleanup receipt is manufactured by the
dispatcher. A timeout or 503 consumes the in-memory Stop reservation for that
instance and epoch; the same dispatcher process does not resend after recovery.
If the request never reached the server, the project remains active and held.
Read current lifecycle and epoch; if still active and held, use the existing
manual authenticated Stop (`PUT /projects/{id}/status` with `stopped`) against
that epoch. Escalate if Stop or external exit cannot be confirmed, and keep
fresh work fenced. A restarted dispatcher with a confirmed active hold may
resubmit once with the same key and expected epoch. The server can apply the
missing transition or replay it without another effect. Neither Stop nor a
returned task proves cleanup. P13 owns the containment race and restart suite.

## P7 completed-Goal and availability route matrix

**Unenrolled parity exceptions.** P7's completed-Goal fresh claim denial
(`409 STEP_GOAL_COMPLETED`) and associated availability counts apply even
without membership. The project list also serializes `project_review_held: false`
for unenrolled projects. The byte-identical regression covers frozen Decision
snapshot and Apply receipt bytes, not live responses or fresh Execute eligibility.

| Server path | Fresh denial / live availability | Replay / preservation | Source anchor |
| --- | --- | --- | --- |
| `POST /projects/{id}/steps/{step}/claim` | For an otherwise admissible fresh claim, a completed owning Goal gives non-retryable `409 STEP_GOAL_COMPLETED`; a non-null reference without a valid Goal **in the same project** gives non-retryable `409 INVALID_STEP_GOAL_REFERENCE`. This graph rule applies independently of review enrollment. `NULL` remains genuinely unassigned. Existing claim checks, including ownership, quarantine and review refusals, still apply. | This check is only on the missing-receipt path. `/claim/receipt` and valid exact replay keep their original authority checks; no changes to an already claimed, quarantined, concluded or abandoned Step. | `server/executions.py:claim_execute` (not `check_execute_claim_target`), `server/routers/steps.py:claim` |
| `GET /projects`, `GET /projects/{id}` and scheduling continuation pages | Exclude completed-Goal and invalid-Goal bindings from ordinary unclaimed counts and generation candidates. The live detail's optional `step_goal_blockers` maps affected unclaimed, nonquarantined Step IDs to `retired_by_goal` or `invalid_step_goal_reference`. `availability_blockers` reports denials separately from the graph. | All Steps and sources remain. Existing `claimable-v2` subset and exact quarantine count/bounded sample are unchanged; quarantine IDs are never repurposed as retirement. Live annotations are not part of `ProjectDetail` used for freezes, exports or receipts. | `server/routers/projects.py:list_projects` / `get_project`, `server/models.py:LiveProjectDetail` |
| `GET /projects/{id}/lifecycle` | Retirement and invalid bindings do not count as runnable. More than 64 quarantines already bar ordinary automated Execute dispatch, even with other ordinary candidates; report `reconciliation_required` and the exact count for an incomplete sample. `availability_blockers` also explains `project_review_required` and, for an active project with no work admissible, `no_admissible_frontier`. A review denial reports `attention_required`, `can_resume=false`, and `autonomous_work_available=false`. | Existing current executions, valid Decision triggers, cleanup and quarantine states remain visible. Incomplete sampling does **not** add a server-wide quarantine rule: an otherwise valid direct authenticated claim can still succeed. `resume_blockers` and the existing lifecycle enums are not repurposed. | `server/routers/projects.py:_read_project_work_availability` / `get_project_lifecycle`, `server/project_review_admission.py:project_review_blocks_fresh_work` |
| Decision claim/snapshot/Apply and the existing status/cleanup lanes | No new admission rule in those paths. Availability is not the frozen/staged useful-frontier predicate; an existing valid Decision trigger is neither synthesized nor invalidated by these reads. | No Step, Goal, source, event, acknowledgement, hold or receipt is written by the projection. Existing expiration materialization remains; no continuation event, automatic disposition, replacement or new work is issued. | `server/automation.py:build_decision_snapshot` / `apply_plan_delta`, `server/routers/projects.py:get_project` / `get_project_lifecycle` |

## P8 operator review route matrix

These v1 paths require an authenticated **session operator**, not a host or
internal worker token. They apply only to projects with governed membership.
They do not need a Decide trigger and are usable at K=0; starting or closing
review is not a planning or knowledge event. No live v5, retry approval, or
replacement work is added.

| Server path / command kind | Accepted operation | Replay / preservation | Source anchor |
| --- | --- | --- | --- |
| `GET /projects/{id}/review/v1` | Read a compact, non-cacheable report from one committed SQLite snapshot. | May be opened repeatedly; does not record a view, materialize expiry, load `ProjectDetail`, freeze a Decide package, or replay runtime history. | `server/routers/project_review.py:get_project_review_report`, `server/project_review_report.py:render_review_report` |
| `POST /projects/{id}/review/v1/commands`: `review_started` | `held` → `under_review`. | An exact replay of a previously accepted command returns its original revision, kind, resulting state, and `recorded_at`, even after later commands. It neither re-applies nor charges it. | `server/project_review.py:prepare_review_submission` / `start_review` |
| Same POST: `criterion_verified` | Only `under_review`. A session operator supplies a named criterion and its statement, a top-level Goal, and an existing authenticated operator evidence event in the same project. Evidence time comes from that event. Retractions are not positive evidence. A cited binding must be the Fact's current assertion and match the current condition generation. A superseded Fact or either Fact in a confirmed conflict cannot supply current binding credit. | The same criterion and basis cannot be credited twice. A different basis for an already-verified criterion requires explicit revocation first. Signed offline evidence intake awaits a verifier. | `server/project_review.py:verify_criterion`, `server/evidence.py:read_operator_review_evidence` |
| Same POST: `criterion_revoked` | Under review, revoke by the original `verified_revision`. After closure, the same command only records a correction when the server resolves the verified binding's exact successor as a later retraction. The server adds `retraction_event_seq` to the appended revocation; callers do not supply it. | A fresh duplicate does not append. No existing record or receipt changes. A closed correction returns `state: closed`; it never reopens review, clears holds, re-arms admission, or grants credit. | `server/project_review.py:revoke_criterion`, `server/evidence.py:read_operator_review_evidence` |
| Same POST: `work_disposition` | Only `under_review`. `insufficient_evidence` annotates a Step; `same_reviewed_request_as` references an earlier disposition for a different Step in the same project. `retired_no_retry` is irrevocable on an ordinary unclaimed, unconcluded, non-quarantined, non-abandoned open Step of a stopped project. | Records project-scoped Step identity, reviewed generation and, where applicable, the prior disposition revision and Step identity. Never changes a Step, counterfeits a conclusion, or replaces the execution-bound cleanup/retry-decline path. | `server/project_review.py:record_work_disposition` |
| Same POST: `review_closed` | `under_review` → `closed`, with a documented disposition. | Administrative only. Holds, claim accounting, reconciliation and unconfirmed cleanup remain. No re-open/re-arm transition is introduced. | `server/project_review.py:close_review`, `server/project_review_admission.py:ProjectReviewAdmission.prepare_fresh_work` |

The operator POST uses `expected_review_revision` and `Idempotency-Key`, not
planning/epoch authority. Under `BEGIN IMMEDIATE` it binds the session actor and
project/key to a canonical request hash, distinguishes an exact committed retry
before checking the live revision, and appends via the P2 ledger writer. Changing
the payload or revision under an accepted key conflicts. V21 adds only the
closed-to-closed retraction correction to the monotone review-head guard; the
record and hold immutability guards and prior migrations remain unchanged. No
legacy command receipt or graph record is changed by review.

**Trust boundary.** The server authenticates the session and the cited project's
stored operator event, checks the root and current binding (including generation),
and enforces the ledger's append-only history and stability of a previously
recorded criterion statement. It does **not** prove prior declaration, the
independence of the evidence author and reviewer, evidence relevance, or the
honesty of the enrollment coverage cut. The same session can create an evidence
binding, supply a criterion ID and statement for the first time, and verify it.
A human must establish prior declaration, relevance, independent review, and
an honest, quiescent cut. Neither session authentication nor a matching event
sequence establishes those properties.

**Compact report fields and limits.** The response is at most 32 KiB UTF-8.
It gives `api_version`, `project_id`, `project_status`, `project_epoch`,
`event_seq`, `state`, `review_revision`, `policy`, `coverage_started_utc`,
`coverage_start_event_seq`, `last_evaluated_utc`, `fresh_claims_since_coverage`,
`fresh_claim_limit`, `elapsed_limit_seconds`, and `observed_at`. `observed_at`
is a server clock sample for this read, not first notification or proof of human
receipt; unavailable/backward time produces `null` ages and visibility.

- `holds`: every first occurrence (at most the five schema reasons), ordered by
  `review_revision`, with `reason`, `review_revision`, `project_epoch`,
  `event_seq`, `due_at`, `detected_at`, `operator_visible_at`, and typed `basis`.
  The basis carries the policy/cut and either the charged count, the elapsed
  root and verified/observation anchor, or the reconciliation count and sample
  completeness. Unknown due times are `null`. No storage/capacity measurements
  are written by P8; see P9–P11 below for the added diagnostics.
- `root_progress`: up to 16 top-level roots by ID, with `root_incarnation`,
  `status`, `last_verified_progress_at` (or `null` for unknown),
  `seconds_since_verified_progress`, and `observation_age_seconds`.
  Includes exact `total` and `unresolved_total`, a `limit`, and a `partial`
  truncation flag. The elapsed evaluator and this report exclude explicit
  revocations and cited bindings that have been replaced, retracted, or become
  generation-stale. They also exclude bindings whose Fact has been superseded
  or is an endpoint of a confirmed conflict at the read's event sequence.
  A conflict candidate alone is not a confirmation. Credit recomputes without
  a separate revocation command; verification receipts and recorded hold bases
  are historical and unchanged.
- `step_blockers`: up to 16 blocked Steps by ID, with `step_id`, `blocker`, and
  `retirement_review_revision` when applicable, plus exact `total` and `counts`,
  `limit`, `partial`, and `dispatcher_reconciliation_sample_complete` (the P7
  64-quarantine cutoff, independent of the 16-row report sample). Reconciliation
  takes priority over review retirement, then completed/invalid Goal binding.
  `lifecycle_blockers` retains the existing base cleanup/reconciliation signals.
  This is a compact sample, not P11's exhaustive audit copy or planner input.
- `inconclusive_conclusions`: exact `total` and up to 16 `step_id` / `fact_id`
  links by Step ID, with `limit` and `partial`. Each row is a concluded Step
  linked to its recorded `inconclusive` outcome Fact, including retained
  conclusions before enrollment. This counts recorded conclusions, not
  attempts, claim charges, or progress. The P11 audit class lists the full
  set when a copy fits its capacity limits.

The frontend accepts the separate `availability_blockers` review denial in a
lifecycle response. If `project_review_required` is present, it requires
`can_resume=false`, `autonomous_work_available=false`, and `attention_required`,
including when a stopped or completed project has no legacy resume blockers.
No artificial resume blocker or new UI workflow is introduced.

A committed claim or receipt is not permission to launch or renew while
held. A hold does not perform Stop or prove that a process exited. Cleanup
remains unconfirmed without trusted evidence. Do not deploy the partial brake.

## P9 Decision capacity route matrix

| Server path | Capacity refusal or diagnostic | Replay / preservation |
| --- | --- | --- |
| `POST /projects/{id}/decisions/claim` | The existing 8 MiB snapshot and enabled evidence projection ceilings retain their check order. A measured hard refusal on a governed instance records `context_capacity_exhausted` before responding. | No new lease, charge or receipt. Exact prior claim replay is unchanged. No new v4 check at freeze. |
| `POST /projects/{id}/decisions/{execution}/apply` | A verified retained projection refusal can record before staging. A governed staged snapshot, evidence or v4 required-prefix refusal rolls back all Apply work first. A separate writer transaction rechecks the project instance, retained projection, current execution and immutable input before recording a `prospective_apply` basis. | Prospective does not mean the retained graph exceeded the cap. A stale recheck gives an unconfirmed denial. Exact prior Apply replay and ungoverned Apply are unchanged. |
| `POST /projects/{id}/decisions/{execution}/capacity-report` | A host-only, at most 1 KiB report names the stored Decision identity, SHA-256, selected-v4 policy and typed first refusal. The server reproduces the measurement from the stored snapshot before accepting it. Invalid or stale reports return `409 PROJECT_REVIEW_REQUIRED` with `hold_persisted: false`; a verified report outside governed coverage returns `204` without a hold. | No grant, graph write, lease refresh or command receipt. A verified current repeat does not append another hold. The dispatcher journals and submits the report before releasing; pin mismatches are not reports. |
| Initial scheduling `GET /projects/{id}` → `POST /projects/{id}/scheduling/capacity-report` | A measured evidence projection `413` on the host's scheduling read carries its typed measurement and project instance/epoch. The host-only, 1 KiB report reproduces that exact refusal against the current full projection before recording a `scheduling_read` basis. | An unmeasured `413` is not a report. The GET does not record a hold, and the report cannot create a lease, charge, graph write or command receipt. The scheduler still denies work on the failed read. |
| `GET /projects/{id}/review/v1` | The compact report reads the first committed capacity hold without loading the refusing graph. | Operator-only, non-mutating; valid historical review commands, release, Stop and cleanup still use their own fences. |

V18 adds only `context_capacity_exhausted` to the monotone review head guard's
hold allowlist. Prior migrations and all other transition/fence rules are intact.
The refusal uses the existing non-retryable `PROJECT_REVIEW_REQUIRED` contract.
`hold_persisted: true` is returned only after commit. The first occurrence is
immutable and is never cleared by a restart, input edit or smaller projection.
The report's `basis.capacity` gives `basis_version`, `source`, `component`,
`observed_value`, `unit`, `limit`, `is_lower_bound`, `item_count`, `policy`, and
`project_created_at`, plus the measured `snapshot_sha256` when available and the
execution/generation, input snapshot SHA and Apply request digest where applicable.
It contains no planner or evidence text.

A governed staged Apply emits an advisory server warning at **26,214 UTF-8
bytes**, using the selected-v4 cumulative required prefix with component counts
before optional fitting. This does not change required or optional planner
bytes, change a limit, or itself record a hold. The P9 record's 2.4 ms median
at the 10,000-Fact shape was an in-memory verification measurement, not
end-to-end Apply latency. Retained storage and audit paging are P11.

## P10 dispatcher context capacity matrix

| Dispatcher path | Capacity handling | Preservation |
| --- | --- | --- |
| Selected-v4 snapshot pin build (`dispatcher/scheduler/loop.py:_dispatch_decision`) | The shared serializer measures cumulative required UTF-8 bytes before optional fitting. At **26,214 bytes** or more the dispatcher warning log includes exact bytes and component counts. A hard refusal logs its typed first overflowing component and never starts a model. | Advisory only: no hold for the warning, no new planner input, no omission or reordering to fit. A pin mismatch is not a capacity report. |
| Decision receipt recovery (`dispatcher/tasks/decide.py:_release_pending`) → `POST /projects/{id}/decisions/{execution}/capacity-report` → Decision `/release` | Journal the selected-v4 refusal with its stored execution, snapshot SHA-256 and policy. Send it via the existing host-authenticated, 1 KiB P9 route **before** release. A verified 204 (ungoverned) or confirmed durable capacity hold permits the existing release; uncertain delivery can retry the same report, while a rejected report does not release. For a rejected report, the exact Decision state read can prove its execution terminal and retire the delivery block, retaining the report and the existing input-change check. | No model, new lease or graph write for reporting. Terminal proof is not cleanup or hold clearance. An unchanged, already handled build refusal does not submit another report. The server’s recorded hold remains in force regardless of input changes. |
| Fresh dispatch after a released local budget block (`dispatcher/scheduler/loop.py:_try_dispatch_project`) | Keep the instance and revision checks. Compare the digest of the shared required component rows and the selected-v4 evidence condition heads/assertion bindings, not the claim identity, lease or release event sequence. Changed material is rechecked; unchanged inputs remain blocked across restarts. | No selected-v5 sheet or substitute package. Pre-P10 journals with a stored snapshot can be compared against the same material without retrying an unchanged refusal. Ungoverned reports do not enroll or hold the project. |

## P11 retained storage and operator audit route matrix

| Server path / seam | Measurement or projection | Preservation |
| --- | --- | --- |
| Existing reviewed fresh-authority paths and independent review watchdog | With an explicit storage policy, measure already retained bytes for governed project instances. A warning is advisory. At or above the hard limit, verified bytes (including a known lower bound) latch `storage_high_water` in a separate review record. The fresh path commits the hold before returning non-retryable `409 PROJECT_REVIEW_REQUIRED` with `hold_persisted: true`. A clock, policy, or write fault that prevents confirmation is not a durable hold. | No fresh write on the refused path; prior receipt replay, Stop, cleanup and operator disposition retain their own checks. No deletion, pruning, archiving, synthetic event or limit reset. A stored hold remains authoritative after a smaller measurement or policy change. |
| `GET /projects/{id}/review/v1` | Session-only report adds `storage` (latest observed component bytes/unknowns) and `audit` (capture and page paths). An existing storage hold's `basis.storage` gives the version, `retained_total` component, observed bytes, limit, lower-bound flag, measurement seam, time and project instance. | No scan of filesystem evidence, no storage measurement or mutation on report reads. Current observation is separate from the durable first occurrence. Existing P8 samples still say `partial` when truncated. |
| `POST /projects/{id}/review/v1/audit` | Session operator captures a complete compact projection of one committed SQLite read snapshot. Access is scoped to governed membership and the authenticated session. Returns the snapshot ID, cutoff and supported work classes. | Capture can scan within its own read transaction, but cannot become a planner input, load Decision context or replay authority. Returns explicit capacity refusal rather than a silently sampled copy. No graph or review mutation. |
| `GET /projects/{id}/review/v1/audit/{work_class}?snapshot=…[&cursor=…]` | The same authenticated session pages `open_work`, `quarantines`, `unsuperseded_errors`, `criterion_verifications`, or `inconclusive_conclusions` in stable ID order. At most **32 rows** and **16 KiB UTF-8** per response. Continue with `next_cursor`; a null cursor ends the list. | No source-table scan, offsets or recounts per page. A cursor is specific to its copy and class. Every page gives the same cutoff, exact total or explicit unknown and candidate count. These lists are not sampled (`partial: false`). Bounded excerpts include `description_truncated` and the original record kind and ID for restricted operator lookup. |

**Storage policy.** Set the server environment variable `CAIRN_RETAINED_STORAGE_POLICY`
only to a trusted, absolute JSON policy path. No policy is the default: no
measurements or storage holds. Thresholds are deployment policy, with
`0 < warning_bytes < limit_bytes`; no values are recommended here. The file can
specify `decision_journal_roots` and `execute_journal_roots` as lists of the
absolute dispatcher **namespace** directories, and a `projects` mapping keyed
by project ID. Each value must bind the exact `project_created_at` and may
specify `evidence_notes_dir` (that instance's workspace `evidence/` directory)
and `staging_roots` (the attributable retained package/graph directories or
one level of their attempt directories, including read-only container mounts
when available). Root lists must be non-overlapping; an explicit empty list
asserts there is no source of that kind. Omitted, inaccessible or unattributable
sources are unknown, not zero. A server restart is needed after changing a
loaded policy file. Migration enrolls no project.

`rabbit:retained-payload-bytes:v1` covers finding 6's six retained components:
UTF-8 SQLite Decide snapshots; current and archived dispatcher JSON journals;
Execute graph YAML payloads (the exact persisted JSON value bytes are split
out of journals, plus separately retained `graph.yaml` files); per-Step
`evidence/<step-id>.md`; actual SQLite artifact BLOBs; and the staged test-history
lookup manifest, lookup pages and index shards. SQLite accounting is scoped to
the project, and journal records are checked for their project and instance.
Notes and staged files are charged by matching filenames in the configured
directories, not by checking their contents for an instance identity. Configure
exclusive directories for each instance: validation does not check overlap
across project mappings, so shared or reused directories can charge another
project's or an earlier instance's bytes. Measurement is of logical retained
payload bytes, not SQLite page/WAL allocation, file-system block usage, or
unscoped temporary storage. Filesystem samples are read-only but not part of
the SQLite snapshot; a transient directory not attributable to the instance,
or a container without a configured read-only source, remains unknown.

The storage check sees retained bytes before staging fresh work; a write can
raise the next measurement. The P8 report exposes the latest in-process
sample with `known_bytes` and nullable exact bytes per component, not a live
disk scan. The cache keeps at most 256 project instances; an evicted sample
reports `unmeasured` even without a restart. A warning is advisory, not a
persistent notification. A durable hold is independent of this cache. New
storage observations neither reopen operator review nor change the existing
monotone transitions.

**Known storage cost with the opt-in enabled.** Fresh governed admission and
each watchdog member can read and decode the configured journal namespaces
under SQLite's writer reservation before filtering records by project. A
64-member page bounds projects, not bytes scanned, lock time, or interference
with other writers (including those for unenrolled projects). An invalid
policy can also log once per member on each pass without deduplication. Keep
the opt-in off until scans are bounded and can run outside the writer reservation
with a short recheck before persisting a hold, and repeated policy-failure logs
are rate-limited. These mitigations are future work.

**Known disabled-account session limitation.** Setting `users.disabled` blocks
new logins only. Existing sessions remain authenticated and eligible for sliding
renewal until logout, expiry, or password-change session invalidation. A password
change invalidates the user's other sessions, not the one used to change the
password. There is currently no account-deactivation UI.

**Audit consistency.** The first membership/instance lookup in the explicit
SQLite `BEGIN` pins the committed snapshot, including WAL. Step classifications,
Fact supersession and dispute history, counts, project epoch/event sequence and
review revision are taken from that view. The wall-clock `captured_at` is an
observation, not the snapshot fence. Later pages seek only the frozen, sorted
copy by last ID; they recheck live session and membership/instance, not live
work rows. `open_work` includes claimed as well as unclaimed ordinary open
Steps, and retains explicit retirements as such; quarantines remain separate.
Validated evidence relations identify superseded errors and disputed Facts.
If that history is unavailable, errors are still listed as candidates;
`total_known: false`, `total: null` and `supersession: "unknown"` do not claim
there are zero unresolved errors. `listed_total` counts the candidates.
`criterion_verifications` lists historical verification records, including
ones that no longer earn credit, ordered by revision. It gives `verified_revision`
(the reference needed for revocation), the root and criterion IDs, a bounded
statement excerpt, evidence basis and time, and the original `recorded_at`.
Retain the verification command receipt; the audit helps find its revision and
is not a receipt replay or a statement that the evidence still earns credit.
`inconclusive_conclusions` lists recorded conclusions, not attempts. Each row
uses `record_kind: inconclusive_conclusion`, the Step ID as `id`, the linked
outcome `fact_id`, and a bounded Fact excerpt. Its exact total is taken from
the captured cut and does not depend on the supersession projection; the
recorded outcome is historical, not a current evidence verdict.

Copies are in-process, session-bound and non-cacheable: one capture at a
time, up to four copies, 50,000 rows or 8 MiB of encoded row bodies per copy,
and a five-minute expiry. Expiry or server restart requires a new capture;
if capacity is unavailable, the route explicitly refuses rather than dropping
rows. Discarding a transient page projection does not discard any source
record, file or cleanup evidence. V19 adds **only** `storage_high_water` to
V18's review-head guard allowlist. It does not modify earlier DDL or add a
persistent copy table/index.

## P12 offline pause intake matrix

| Path / seam | Accepted operation | Replay / preservation |
| --- | --- | --- |
| Offline copy only: `server/project_review_pause_intake.py:initialize_no_progress_store` / `record_no_progress_request` | An already reviewed, focus-specific `no_progress_requested` names `(project_id, project_created_at, execution_id, applied_event_seq)`, its frozen basis and attempt window, and a typed limitation and review prerequisite. The caller supplies the real Apply event; intake checks the existing terminal Decision and its stored basis on first delivery. | In the caller's `BEGIN IMMEDIATE`, retain the canonical request and exact reviewed group (separate 8 KiB byte bound) in one immutable row. Exact delivery returns the original; either request or payload change conflicts. No acknowledgement, planning event, Step, Fact, hold or authority. |
| Offline P8 report rendering: `server/project_review_report.py:render_review_report` | An offline caller can pass a bounded selection of retained referrals as the separate `no_progress_requests` item class, without including reviewed payload or model prose. | No referral scan or change to `GET /projects/{id}/review/v1` live bytes. No new endpoint, live schema migration, production intake caller, admission rule or authority. |

The request SHA-256 commits the RFC 8785 request bytes, including the payload's
SHA-256. Replay compares both original byte strings. The offline extension is
installed explicitly, not by Rabbit startup or migration. Focus/root, anchor
and blocker come from the caller's checked frozen review inputs. Intake validates
their typed representation and causal window, not v5 evidence or history.
`resume_on` is a necessary human/evidence condition for review, not permission
to continue; a referral is not proof that even the focus is impossible, much
less that every project goal is blocked. The mechanism still owns project-wide
trip decisions. Invalid reviews or historical vetoes are not model stops.
