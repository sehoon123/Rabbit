# V14 P13a: containment acceptance traces

These are offline, in-process acceptance tests of the landed brake. They do not
rerun the historical assessment or start a worker, model, external process,
service lifespan or watchdog. The P13 race, restart and clock-boundary suite is
separate. The existing [P3–P12 route matrix](v14-p3-project-review-admission.md)
remains the contract for the individual handlers.

## Scenario matrix

Finding numbers refer to Astra's V14 challenge. Test modules below are under
`cairn/tests/cairn_y_core/`.

| Scenario | Findings | Observable acceptance criterion |
| --- | --- | --- |
| `test_project_review_acceptance_traces.py::test_66h_shape_claim_budget_wins_and_only_proof_survives_hold` | F4, F5, F12 | A recent coverage cut admits the routed prefix and commits the twelfth claim with the claim-budget hold, before elapsed time is due. The next fresh Execute claim and a fresh Decide claim return a durable, non-retryable review refusal. Pre-hold receipt replays and post-hold proof operations preserve accepted evidence without granting writes or adding charges. |
| `test_project_review_acceptance_traces.py::test_66h_shape_elapsed_refuses_would_be_twelfth_without_watchdog` | F6, F12 | A loaded overdue prefix is still observed with 11 charges and no hold. The first would-be twelfth claim records the elapsed hold and refuses before committing another claim. The report separates due, detected and visible times, using observation age, not a fabricated progress date. Further requests never re-arm it; existing receipts remain exact. |
| `test_project_review_acceptance_controls.py::test_below_cutoff_admits_work_without_treating_delivery_as_progress` | F4, F5, F12 | Below both limits, both compatibility Decide aliases, modern Decide and Execute, and both creation routes work. A generated Sub-Goal, a `supported` conclusion and a scope-bounded `not_observed` result do not verify the root. Counting only fresh grants leaves the project observed with seven charges and no hold. |
| `test_project_review_acceptance_controls.py::test_independent_milestone_uses_evidence_time_without_rearming_claim_budget[current]` | F4, F12 | A separately attested criterion in the middle of the covered trace lets fresh work through after four hours of observation age. The report uses evidence time, not approval time. Existing charges survive; the twelfth grant commits a **claim-budget review**, not elapsed stagnation, even though the root remains open. The exact claim replays; fresh Apply, heartbeat and further claims are refused. |
| Same milestone test, `[corrected]` and `[old_evidence_delayed_approval]` | F4, F12 | Revocation removes credit without adding a later anchor. Delayed approval of old evidence uses that evidence's timestamp, not the newer approval. Both give elapsed holds at their corresponding cutoffs without issuing the next claim. |
| `test_project_review_acceptance_controls.py::test_89_90_goal_boundary_uses_typed_capacity_not_silent_denial[89-fit]` and `[90-refuse]` | F11, F12 | Both server freezes succeed. In the shared growth fixture (10,000 Facts and one open Step), the 89-Goal required prefix fits at 32,735 UTF-8 bytes without omitting required Goals or work. At 90 Goals the first refusal is `global_progress_overview` at 32,897 bytes against 32,768. The host reports it against the frozen digest; the server independently records and returns a typed `context_capacity_exhausted` refusal without another grant or any evidence change. The same report and claim receipts can be recovered without extending authority. This is not a universal Goal count limit. |

**Milestone result, not a shipped pre-hold workflow.** The milestone fixture
writes its attestation directly to the ledger. Verified progress cannot be
recorded through shipped operator surfaces while work is eligible:
`criterion_verified` requires `under_review`, and entering review requires a
hold. Even with credible progress evidence, four hours on an unresolved root
on the shipped path measures observation age, not proven stagnation. See
[enrollment day](v14-release-procedure.md#enrollment-day-explicit-opt-in-offline).

## What the 66-hour shape establishes

Both fixtures have **230 Fact rows, 241 Step rows spanning 66 hours, one open
root Goal, and no verified criterion**. Imported rows are opaque inventory; their
presence does not attest a claim or an outcome. The plain success of delivering
an `inconclusive` or `execution_error` conclusion does not make it progress.

- **Claim-budget first:** a recent coverage cut with 5 real Decide claims and
  7 real Execute claims; 2 accepted inconclusive results, 1 execution error,
  a publication followed by release, and an intermediate publication without
  a finish. The other Steps and Facts are retained input, not work that the
  brake is expected to produce.
- **Elapsed first:** 8 Decide and 3 Execute charges supplied as historical
  ledger input, independently of the Step and Fact counts; a distinct
  pre-cut receipt corpus has 1 accepted inconclusive result, 2 execution errors,
  and 2 publications followed by release. The historical coverage cut is
  overdue at admission, with a prospective twelfth claim queued. No clock is
  replaced or advanced, and no watchdog runs. The graph ratio is identical
  despite different charges, outcomes and quarantine counts.

The elapsed and milestone cases load dated checkpoints, not a time-series replay
of the live brake. The turn that grants or refuses work goes through the real
admission transaction and the running wall clock. The cap case exercises real
below-cutoff commits instead of loading the last-slot charge or hold. Exact
distributions, timings, and causal conclusions about the historical 66-hour run
cannot be inferred from any of these fixtures.

## Authority and proof surface exercised

| Surface | Would-be fresh authority | Observable positive control / retained evidence |
| --- | --- | --- |
| Modern claims and compatibility Decide claims | New keys or leases refused. The elapsed case refuses the prospective last slot; the budget case refuses the first post-cap request. | Below-cutoff claims are admitted. Matching modern claim proof returns the same body and authority headers; compatibility same-worker readback below cutoff adds no charge. |
| Execute/Intent mutation, Step/Intent creation, and artifacts | Fresh heartbeat, publication, finish, conclusion, both creation routes with and without worker assignment, and artifact registration are refused under hold. | Exact accepted conclusion, publication, heartbeat and artifact receipts replay; the original lease, hash, body and authority metadata are not renewed or rewritten. |
| Decide Apply and heartbeat | A last-slot claim receipt cannot authorize a fresh Apply or lease extension. | A committed Apply in the trace replays exactly. The held project does not receive a new Step, event or receipt for refused work. |
| Release, expiry, Stop, and runtime cleanup | New Resume and both `retry_safe` entry points refuse; unauthenticated Stop cannot change state. | Valid release and materialization of an already-due lease quarantine without certifying cleanup. Authenticated Stop advances epoch and cancels; a matching cleanup confirmation is accepted and exactly replayable. Earlier expiry events, releases, cleanup evidence, and all earlier Facts and Steps remain retained. |
| Selected-v4 capacity report | A held project cannot acquire a fresh claim even if a prior claim was valid. | The 89 side still builds the required context, while the 90 side reports the exact first overflowing component and preserves the original frozen Decision and its receipt. |

Retention assertions compare committed rows and receipt bytes, not just counts.
Release, expiry, and cleanup can change an execution's lifecycle fields; these
changes do not delete Steps, Facts, source links, artifacts, accepted receipts
or event history, and do not reset the review ledger. The cleanup payloads in
this fixture are inert proof-path inputs, not evidence that an external
process actually ran or stopped.
