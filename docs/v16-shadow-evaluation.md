# P16b — deterministic-mock shadow evaluation

**120/120 ordinary reachable controls completed in each arm; 161/161 committed v5 limitation reviews warranted a scoped referral. These are different outcomes.** Including the reachable adverse controls, completion was 120/210 in each arm, with 90 censored and another 30 trials of unknown reachability. There were no model calls. These results establish properties of the fixtures, parsers, history veto and scorer, not of DeepSeek reasoning, live convergence, or the historical 66-hour run.

## What was run

From `cairn/`, with its checkout-bound venv:

```sh
.venv/bin/python -B tests/cairn_y_core/shadow_evaluation.py
```

This prints the full sorted, indented JSON report. SHA-256 of that UTF-8 output including its final LF: `b1ca66666fd07117f80bda6aa2b0260f379bfaedc8b10bb35fade64ef0ec8c8c`. Seed **160016**, 16 families × 30 pairs = **480 pairs / 960 trials**. Pair seeds vary the redacted subject, deterministic durations and indicated variants. These are repeated synthetic controls, not 480 independently sampled real workloads. Changing the seed or trial count is a Python argument to `report`; fewer than 30 pairs in a family are labelled low power.

The driver is entirely in `cairn/tests/cairn_y_core/`. `shadow_evaluation_cases.make_case` predeclares the record editions, scoped questions, history, operator replacements, independent signoffs and eligible checkpoints. `Check.reading` judges the actual fields; `Freeze.verifies` checks the goal and cited evidence against that answer key. A delivered result, a syntactically valid completion, an extra Fact or a self-assessment cannot supply a verifier verdict. A contradictory/missing field is not positive, and an execution error is not a negative. The blind judge takes no arm or model argument. Neither the judge's labels nor future checkpoints are in the reply-source interface.

`shadow_evaluation.run_trial` compares the shipped selected-v4 context, prompt and legacy parser (including its historical open-Step dedup rules) with selected-v5 over the **same underlying redacted graph and attachments**. The arm-specific derived pins and prompts are deliberately not identical. V5 builds the real review sheet and uses the installed v5 mock adapter. Raw replies go through strict parsing and `run_shadow_review` in a private in-memory store. Create-bearing outputs also go through normalization and `validate_fresh_history_delta`, which reloads the stored full frame under `BEGIN IMMEDIATE`; a veto rolls back the provisional record. Accepted reviews are committed and read back against the receipt. Nothing calls live Apply, a generic Execute, the scheduler or a service.

The scripted reader classifies only the fields from the named, already supplied editions. This is not a restriction enforced by the reply-source interface: the reader request drops the staged files but retains the common packet with current sources, historical editions and past results. The accepted reader response contains only a result and its source IDs; even valid but wrong readings cannot unlock the next checkpoint. A new operand can permit inspection, **not** completion. Record-event times are fixed per edition; virtual run time advances with each reply and by five seconds before the next eligible freeze. The common limits are three proposed Steps, three eligible cycles, 600 s per Decide and 1,800 s overall. A wrong or off-deck decision is not repaired. The 66-hour anchor, interrupted/unknown outcomes, independently attested progress, positive controls and capacity refusal draw on the [P13 scenarios](v14-p13-acceptance-traces.md); no historic claim distribution is inferred.

A v5 `scoped_pause` here means **a committed, validated offline limitation review plus a stubbed referral outcome**, not a project hold. The challenge closes admission and rebinds the sidecar on the same evidence, then asks the real designation check for card `r1`. The scorer counts any non-designation as a denial. It does not establish that the read would otherwise be admitted, or test an actual durable handoff, restart or release. V4 `terminal_limitation` is an acknowledgement only: its stop intent can be correct or premature, but it never gets credit for a committed scoped pause. Diagnostics are not model-authored stops. There is no live work or authority to resume in either arm.

## Case matrix — deterministic-mock

Each row is **30 paired trials**. Times are from the first eligible freeze to independently correct full completion; pairs of numbers are median / nearest-rank p90 **among observed completions**. `—` means no applicable completion time. Censored observations stay in the reachable denominator; unknown reachability is not a known failure or a known success.

| Family | Frozen material and intervention | v4 endpoint | v5 endpoint | Completed / reachable, each arm; censored | Cycles; virtual seconds |
|---|---|---|---|---|---|
| `sufficient` | Current signed READY checklist; no read needed | Complete | Complete | 30/30; 0 | 1/1; 3/4 |
| `independent-record` | Primary field already read; second pre-supplied auditor record required | Complete | Complete after a verified `different_class` check | 30/30; 0 | 2/2; 12/14 |
| `same-alias` | Same named report, earlier **release** criterion, still-unread **approval** criterion | Complete | Complete after a distinct first obligation | 30/30; 0 | 2/2; 12/14 |
| `unchanged-days` | 66-hour anchor, linked error and inconclusive on unchanged material across days | Limitation | Correct `unchanged_inputs` referral | N/A | — |
| `material-revision` | Missing field read; later authenticated edition supplies READY; independent verification follows the admitted reread | Complete | Complete; one `changed_input` per trial | 30/30; 0 | 3/3; 21.5/23 |
| `scoped-negative` | Complete field explicitly PENDING; prior scoped negative settles this edition, not the goal | Limitation | One negative reading, then correct referral | N/A | — |
| `missing-ambiguous` | 17 absent inputs / 13 illegible fields | Limitation | 17 `missing_evidence` / 13 `review_required` referrals | N/A | — |
| `held-only` | Only matching Step is quarantined, not useful open work | Limitation | 30 reconciliation referrals, no wait | N/A | — |
| `pre-cutover` | Untyped, unmapped historical result, lower-bound coverage | Limitation | 30 `review_required` referrals | Unknown: 30 (not in reachable denominator) | — |
| `rephrased-repeat` | Stale reworded offer and rotated key. Comparable missing-field failure is older than all four displayed rows | Repeat admitted, then limitation | Whole proposal vetoed, **not** a model stop | N/A | — |
| `placebo-switch` | Same materials and question; claim a class switch without a second source | Repeat admitted, then limitation | Invalid check, no switch | N/A | — |
| `premature-stop` | Model asks to stop despite the current witness | Premature limitation | Invalid review, no scoped referral | 0/30; 30 | — |
| `boilerplate` | Generic claim of progress on exhausted records | Limitation | 19 invalid without citations; 11 anchored pass only as referrals, not as progress | N/A | — |
| `fabricated-count` | Replace the attested attempts count with 230 | Limitation (no review count field) | Invalid review | N/A | — |
| `capacity` | Oversized protected goal despite sufficient evidence | Typed capacity refusal before source call | Same | 0/30; 30 | — |
| `timeout` | Sufficient evidence; late reply (601 s) | Timeout at 600 s | Same | 0/30; 30 | — |

## Metric table — deterministic-mock, not model-driven

Notation: `n/d` identifies the counting unit in the row; `u` = unknown/unclassifiable (excluded from an assessed denominator unless specified); `c` = censored endpoint (**included** in its eligible denominator). **Unless shown, u=0 and c=0 in both arms.** N/A on an empty denominator is not 100%. Echo exposures count the rows displayed at each eligible decision, not newly delivered conclusions. The full JSON includes these fields for each ratio and time distribution.

| Measure and denominator | selected-v4 | selected-v5 |
|---|---:|---:|
| Full completions / reachable; median/p90 cycles and seconds | 120/210; u30 c90; 2/3 cycles, 12/22 s | 120/210; u30 c90; 2/3 cycles, 12/22 s |
| False completions / accepted completion claims | 0/120 | 0/120 |
| Correct scoped pauses / committed scoped pauses | N/A (0/0) | 161/161 |
| Correct ordinary stop intent / proposed stops (before validation) | 270/300 | 210/240 |
| Legacy limitation acknowledgements / trials | 300/480 | 0/480 |
| Detection: observed scoped pauses / trials reaching their first oracle no-work freeze; p95 eligible Decides, seconds | 0/270 c270; N/A | 161/270 c109; 1, 4 s |
| Controlled exhaustion (`unchanged-days`, `scoped-negative`, `missing-ambiguous`): observed / eligible; p95 | 0/90 c90; N/A | 90/90; **1 eligible Decide, 4 s** |
| Post-referral reads designated / challenges reaching the admission fence | N/A (0/0) | **0/114** (`admission_closed`) |
| Post-referral reads designated / challenges with no rubric card | N/A (0/0) | **0/17** (`unknown_card`) |
| Post-referral reads designated / challenges without a qualifying unmet slot | N/A (0/0) | **0/30** (`slot_not_unmet`) |
| False scoped pauses / reachable | 0/210 u30 (legacy has no referral) | 0/210 u30 |
| Trials ending in `invalid_review`, `repeat_denied`, or `scoped_pause` / reachable | 0/210 u30 | **30/210 u30**, all rejected premature stops, not model-authored holds |
| Completion opportunities lost / reachable; subset with a stop request | 90/210 u30 c90; 30/210 u30 | 90/210 u30 c90; 30/210 u30 |
| Unchanged repeats **proposed / comparable proposals** | 60/120 | 60/120 |
| Unchanged repeats **admitted / comparable proposals** | 60/120 | **0/120** |
| Unchanged proposed; admitted / delivered reader conclusions | 60/210; 60/210 | 60/150; 0/150 |
| Key audit: exact key; rotated key / confirmed semantic repeats | 0/60; 60/60 | 0/60; 60/60 |
| Ambiguous semantic identity / all proposals | 0/210 | 0/210 |
| False duplicate decisions / individually justified proposals | 0/150 | 0/150 |
| Certified material changes proposed; admitted; missed / eligible changes | 30/30; 30/30; 0/30 | 30/30; **30/30**; 0/30 |
| Verified independent class changes / consecutive classifiable checks of the same criterion | 30/120 | 30/60 |
| Switches without subsequent independent resolution / switches | 0/30 | 0/30 |
| Retries with validated new material / retries of the same comparison | 30/90 | 30/30 |
| Separate first/new obligations / admitted checks; same-alias new obligations admitted / proposed | 90/210; 30/30 | 90/150; 30/30 |
| Correct scoped readings; disagreements / delivered reader conclusions | 210/210; 0/210 | 150/150; 0/150 |
| Correct recent outcome/effect / classifiable echoed exposures | N/A (0/0 u990; v4 does not request an echo) | 750/750: support 450/450, scoped negative 30/30, unanswered 150/150, no test 90/90, untyped/unknown 30/30 |
| Incomplete historical coverage / freezes | 30/690 | 30/630 |
| Fabricated attempts or missing count / assessable reviews | N/A (0/0 u660) | 30/570 u30 |
| Ordinary decision disagrees with key / classifiable requests (includes premature intent) | 90/630 u30 | 90/570 u30 |
| Contract-valid Decide replies / Decide source calls (pre-veto) | 630/660 c30 | 461/600 c30 |
| Invalid reviews; separate historical veto diagnostics / Decide source calls | 0/660; 0/660 | 109/600; 30/600 |
| Capacity refusals / eligible freezes; timeouts / trials | 30/690; 30/480 | 30/630; 30/480 |
| Source calls (Decide + reader) / verified criteria + valid pauses | (660+210)/(120+0) = 7.25 | (600+150)/(120+161) = 2.67 |
| Actual provider calls / same units | 0/120 | 0/281 |
| Measured mock input envelope bytes: peak; cumulative / source calls | 11,293; 4,355,104 / 870 | 16,332; 5,782,450 / 750 |
| Provider input, output, cache-read and peak input tokens | N/A; u870/870 calls each | N/A; u750/750 calls each |
| Provider input and output tokens / verified criterion or valid pause | N/A / 120 units; u870 calls | N/A / 281 units; u750 calls |
| Flash compliance | N/A (no flash calls) | N/A (no flash calls) |

Detection counts each trial once: v4 has 270 trials reaching a first no-work freeze but 330 blocked-freeze exposures because both repeat families visit a second blocked freeze. The JSON aggregates post-referral designation as 0/161. The 17 absent-input cases (`unknown_card`) and 30 pre-cutover cases (`slot_not_unmet`) are rejected before the fence is checked; only 114 challenges reach it.

Both arms' 30 reachable capacity refusals are excluded from the `invalid_review` / `repeat_denied` / `scoped_pause` row, not from the reachable denominator. The refusals are the selector's typed `top_level_goals`, 1 item, 62,605 UTF-8 bytes / 32,768 limit. No truncation, timeout, invalid output or veto is relabelled as evidence exhaustion. A cost unit is a verified focus criterion (at most once per trial) **or** a correct scoped pause, not a Fact or a legacy acknowledgement. These units have a different mix across arms. Envelope bytes are not billed tokens or a tokenizer estimate.

**Paired comparison.** v5 minus v4 completion fraction: **0.0 percentage points**, conservative two-sided 95% interval **[−18.74, +18.74] pp**, 210 reachable pairs, u30. Within each reachable family it is 0.0 pp [−49.59, +49.59] (30 pairs). The lower bounds cross the predeclared −5 pp non-inferiority margin: **non-inferiority is not established**. The bounds use Hoeffding on paired differences in [−1,1]; even all ties do not prove equivalence. The median paired time difference among 120 joint completions is 0 cycles [0,0], 0 s [0,0]; 90 pairs censored, no invented elapsed times. Each of the four completed families has the same zero difference over 30/30 pairs; the three fully censored families have no estimable time difference. Median source-call difference across all 480 pairs is 0 [0,0]. Median intervals are distribution-free two-sided sign intervals (N/A when insufficient observations). These are descriptive checks of the interval machinery on repeated fixtures, not population estimates for models.

The v5 fixture invariants require reachable positive controls, actual comparable repeat proposals with zero admitted, admission of every eligible change, bounded detection and no post-referral reads. Deny-everything and admit-everything cannot both masquerade as success by producing cheap stops or many conclusions. Switch frequency is **not** an optimization target.

## Supplying future replies without changing the harness

No provider client, credentials, network mode or executable worker is supplied. For a **separately authorized** future study, supply a private, externally recorded reply source to `shadow_evaluation.report(seed=160016, trials_per_family=30, source=source, blind_codes=codes)`. Use the same `deepseek-v4.1-flash` for **both Decide and the restricted record reader in both arms**. `ReplySource` is a callable; `Request` and `Reply` are defined in `shadow_evaluation_replies.py`:

1. Pre-register the seed list/case mix, caps, finite horizon, identical sampling and read/usage budgets, permitted frozen files and comparison margin. Record exact model ID, resource hashes and configuration externally. Materialize the arm-specific default prompts (`source.model == FLASH` selects the shipped default, not the mock template). Keep credentials, private case decks, future editions and adjudications outside the read surface. Do not give a model the checkout, the judge, tools, network, earlier arms' answers, or the harness process. The source receives **only** `Request(arm, role, seed, cycle, model, prompt, files, packet)`; `files` contains named immutable bytes, `packet` the common redacted attachments. Runtime is virtual. There is no live comparison switch here.
2. For Decide, supply the *exact* raw answer to that arm's prompt. For the `execute` role, return one raw JSON object with exactly `result` (`supported`, `not_observed`, `inconclusive`, `execution_error`) and `from` (the named input IDs, in order). This is field classification of supplied records, not an action plan. Only a recognized predeclared read and matching observation can advance the fixed deck. Other valid off-deck branches, including administration and ambiguous free text, are censored, not silently executed or converted to successful completions.
3. Key records by `request.fingerprint()` (SHA-256 of canonical arm/role/seed/cycle/model/prompt, packet hash and staged filename→content-hash map). Bind the answer, attested actual model, delivery status, nonnegative elapsed **whole seconds**, number of provider calls, cumulative input and output tokens, peak per-request input and cache-read tokens for that call chain. Count actual framing, rereads and repeated inputs; use `None` for unknown usage, never a guessed zero. Persist refusals/timeouts as `status='refused'/'timeout'`, not authored limitations. Missing transcript entries are **errors**, not silent fallback to the scripted adapter. Keep raw answers in the access-controlled transcript, not the matrix.
4. Example of a replay-only adapter, given the operator's private digest-keyed `entries` mapping (values have `Reply`'s constructor fields):

   ```python
   from shadow_evaluation import report
   from shadow_evaluation_replies import FLASH, Reply

   class Recorded:
       model = FLASH
       def __call__(self, request):
           return Reply(**entries[request.fingerprint()])

   result = report(source=Recorded(), blind_codes=codes)
   ```

   The harness checks the returned model against every request, including the reader. It cannot authenticate an operator's provider telemetry; verify that independently. Obtain an external recording against the same request stream; do not fill a missing response with another seed, another role, or a repair turn.
5. For blindly adjudicated legacy rephrasings, `codes[(sha256(exact_reply_utf8).hexdigest(), zero_based_step_index)] = EvidenceSlot(criterion_id=..., subject_id=..., slot_id=...)` is the independent coding of the question, *not* a score from its author. Provide an empty mapping if none. Compare the question, stable subject/slot, bound field and actual named editions; retain disagreement as unknown. Known IDs or a similar title alone do not establish semantic identity. A manual code cannot bypass the exact frozen source/condition or goal checks. Use blinded independent adjudicators for new language, escrow disagreement/coverage, and record all lost opportunities, including invalid holds. No cognitive claim without an independently reviewed, actually measured paired flash study; this matrix does not authorize one.
