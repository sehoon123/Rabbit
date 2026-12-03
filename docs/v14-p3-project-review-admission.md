# V14 package 3: project review admission

This is a server authority brake, not a launch interlock. V16 installs the
server-owned membership marker but enrolls no project. The coordinated release
procedure (and later operator tooling) owns explicit enrollment with a verified
coverage cut. Membership survives until whole-project deletion and is independent
of the review ledger. An absent marker after a successful lookup preserves legacy
behavior; unreadable membership or missing/invalid governed coverage denies fresh
work. An `observed` head is not itself authorization.

## Server route matrix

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

P4/P5 close the remaining server write/lifecycle seams, P6 owns process-launch
suppression (an accepted claim or receipt is not permission to launch after a
hold), and P8 owns operator review. Do not deploy the partial brake.
