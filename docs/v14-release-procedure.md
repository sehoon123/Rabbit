# V14 release and rollback procedure (corrected after the final-gate review)

This record corrects the release procedure gaps found by the final-gate reviews
(Astra findings 1 and 4; Sol findings 1 and 2) and documents the matched-restore
rehearsal performed after the initial release.

## Corrected release order

1. Verify main is clean, pushed, and gates green (full backend suite, evaluator, frontend).
2. Verify no active projects and the dispatcher idle. Record the executable revision
   currently deployed, before changing the release checkout.
3. **Stop all writers** — unload both launchd services, confirm their processes
   and any other database writers have exited, and verify the server port is free —
   before touching the service-visible checkout. (The initial release swapped the
   tree while services ran; with RunAtLoad and KeepAlive a restart in that window
   would have run new code against the old database. No incident occurred, but the
   order was wrong.)
4. **After all writers exit**, take the authoritative database backup (SQLite backup
   API, including committed WAL changes) and verify its schema version and integrity.
   Repeat any earlier backup: consistency alone does not include writes accepted
   after that snapshot. Retain the journals and workspace artifacts from the same
   quiescent cut as applicable (see [INSTALL.md](../INSTALL.md)). Pair that final
   matched set with the old executable revision from step 2. Keep writers stopped
   through cutover.
5. Rehearse the forward migration on a copy of the backup; verify schema, integrity,
   foreign keys, and that overlay tables are empty (no enrollment).
6. Update the release checkout to the release commit; verify its venv imports the
   release tree (`python -I`).
7. **Deploy the UI bundle as one unit**: the built index.html and the matching
   assets/ directory together. The build artifacts are gitignored; a clone does not
   contain them — copy them explicitly from a verified build of the same commit onto
   the release tree's filesystem at this step. (The initial release verified only the
   HTML; the assets were missing and the UI could not mount. Repaired and verified
   post-review.)
8. Migrate the live database explicitly; verify schema and integrity.
9. Reload the services; verify the port, an authenticated API response, BOTH asset
   URLs from the release origin with digest comparison (after the reload — the
   origin cannot serve while the writers are stopped), and the dispatcher log.
10. Record the new release commit separately from the rollback pair: the final
    pre-cutover backup set and its matching old executable revision.

## Enrollment day (explicit opt-in, offline)

Installing or migrating the brake enrolls **no** projects, and project creation
still does not enroll one. A project without membership is **unprotected by
this brake**. A session-authenticated `GET /projects/{id}/review/v1` returns 404
for an existing, unenrolled project; a false `project_review_held` summary does
not distinguish unenrolled from observed. Enroll one selected instance before
relying on the brake. Rehearse the command and readback on an isolated copy.

1. **Establish quiescence before taking the cut.** Disable new dispatch first;
   keep it off when creating a new project for enrollment. For existing work,
   drain in-flight Decide and Execute work and any compatibility leases through
   the normal release, Stop, and cleanup paths as applicable. Verify there are
   no pending launches or still-running external workers for the selected
   project. Stop the dispatcher, API server, and all other database writers;
   keep them stopped through the offline write. Take a consistent backup of the selected
   database including WAL. A stopped service, a Stop receipt, and expiry are
   not process-exit or cleanup proof.
2. **Attest the cut yourself.** As the local POSIX account that owns the database
   file, with SQLite write access to the database and its directory, select the
   explicit deployment database path. Keep that path under operator control;
   do not give workers access. With writers still off, independently verify the
   project ID and instance (`created_at`) and read that project's current
   `projects.event_seq`. Record the trusted UTC time of this quiescent cut to the
   second, and confirm zero fresh claims after it. For example (replace the path
   and project ID with the checked ones):

   ```sh
   DB=/absolute/deployment/path/rabbit.sqlite
   sqlite3 -readonly -header "$DB" \
     "SELECT id, created_at, project_epoch, event_seq FROM projects WHERE id = 'proj_001';"
   date -u +%Y-%m-%dT%H:%M:%SZ
   ```

   Require exactly the intended row. Use the recorded sequence and time, not a
   guess, a historical graph snapshot, or a value derived from Facts, Steps or
   prior work. The event-sequence comparison is a fence, not proof there were
   no claims; some compatibility grants do not emit a graph claim event. The
   human operator is responsible for an honest coverage cut and independently
   verified quiescence; the matching sequence and enrollment record do not
   prove either.
3. **Write and verify while offline.** Use the release CLI with the explicitly
   checked `CUT_EVENT_SEQ` and `CUT_UTC` values from step 2:

   ```sh
   cairn enroll-project-review --db-path "$DB" --project-id proj_001 \
     --coverage-start-event-seq "$CUT_EVENT_SEQ" --coverage-started-utc "$CUT_UTC" \
     --confirm-dispatch-quiescent
   ```

   There is no HTTP or worker-token enrollment action. The CLI requires a
   current migrated database; it refuses a busy writer, a recorded undrained
   execution/lease, a changed sequence, an invalid cut, or any existing marker
   or head (including a partial overlay). It does not repair, replace, re-arm,
   or backfill. Under one `BEGIN IMMEDIATE` the CLI writes the membership marker
   and zero-claim head and reads both back. A failed write or readback rolls back
   both. Record the success JSON **after commit**: `previous_state: unprotected`
   → `state: observed`, `review_revision: 0`, `fresh_claims_since_coverage: 0`,
   and the matching `project_id`, `project_epoch`, `event_seq`,
   `coverage_start_event_seq`, `coverage_started_utc`, and `enrolled_at`. No
   pre-cut claim or progress is credited. Repeating the invocation refuses
   without changing the cut, count, revision, or state. On failure, keep dispatch
   off and investigate; do not just substitute the latest sequence after a
   mismatch. Re-establish and attest a quiescent cut if enrollment did not commit.
4. **Confirm the live view before enabling dispatch.** Start only the API server
   on the verified database first, with other clients/dispatch still quiescent.
   Using a session operator (not a worker token), read `GET /projects/{id}/review/v1`.
   Match the returned project and coverage fields to the committed JSON. An
   unchanged cut has `observed` at revision 0, no holds, and zero fresh claims.
   The watchdog can already record a due hold, including after downtime; if
   held, use review below. If missing, different or unavailable, keep dispatch
   off and investigate. Observed means the brake is measuring covered work,
   **not** that dispatch or any action is authorized.

### Before the first hold

The operator can read the compact review report and record ordinary operator
evidence. **Verified progress cannot be recorded through shipped operator
surfaces while work is eligible.** `criterion_verified` requires `under_review`,
and `review_started` requires `held`. Ordinary evidence, a worker conclusion
(including `supported`), or a worker's self-assessment is not a verification.
The [independent milestone fixture](v14-p13-acceptance-traces.md#scenario-matrix)
shows that an independently attested criterion can shift the elapsed anchor to
its evidence time, but it writes the attestation directly; it is not an operator
invocation. For an unresolved root on the shipped path, `last_verified_progress_at`
is unknown before the first hold, and the four-hour clock measures **observation
age since the cut**, including downtime, even if the operator already has
credible progress evidence. An observation-age hold is a review prompt, not a
finding of stagnation or an unreachable goal.

### At and after the first hold

The twelfth fresh claim project-wide commits its charge and the hold together
if the elapsed cutoff is not already due. Its receipt is not permission to launch.
At four hours for an unresolved root, the watchdog or a fresh admission check
can latch the elapsed hold; if due when checking a prospective twelfth claim,
including equality, elapsed wins and the claim is refused. Capacity,
reconciliation or configured storage can hold earlier. Due time, server detection,
and human observation are distinct. Use the report's hold reason, typed basis,
and times; `hold_persisted: false` is a refusal without a confirmed durable hold.

Fresh work and renewal are fenced. The dispatcher suppresses dispatch and may
request cancellation and submit an epoch-bound Stop for a confirmed active hold.
Verify lifecycle and cleanup independently; if Stop is unconfirmed, use the
existing authenticated Stop/escalation path. Neither a hold nor Stop proves an
external process exited. Valid historical receipt and cleanup paths remain.

From `held`, the session operator can inspect the report and audit, issue
`review_started`, and use the [P8 review commands](v14-p3-project-review-admission.md#p8-operator-review-route-matrix)
to attest or revoke a criterion under review, record dispositions and close.
Humans must establish that the criterion was declared beforehand, that the
reviewer is independent of the evidence author, and that the evidence actually
supports the criterion. The same session can create a binding and verify it;
the server authenticates the event and checks the binding, not independence.
Retain verification receipts. The paged `criterion_verifications` audit class
lists the original `verified_revision` needed for revocation even when the
binding is no longer credited. A later retraction removes credit from progress
reads without another command. After closure, `criterion_revoked` can document
that correction only if the server finds the exact successor retraction of the
verified binding. Use the current `expected_review_revision` and the command's
`Idempotency-Key`. Closure and post-closure correction never clear the hold or
re-arm admission; neither permits Resume or fresh work.

## Matched-restore rehearsal (performed on isolated copies)

- Restored `rabbit.sqlite.release-backup-v13` to a scratch path: schema V1–V13,
  integrity ok.
- Ran the old code (`d9edf97`) against the restored database on a scratch port:
  clean startup, no migration rejection. The initial `/projects` probe returned
  401 without accepted authentication. The [superseding authenticated probe](v14-release-acceptance-evidence.md#restore-stack-authenticated-read-and-runtime-inventory)
  on the restored V13 database returned `200 []`.
- Rebuilt the old UI from committed `d9edf97` source and deployed the rebuilt
  `index.html` with its matching assets. HTML, JavaScript, and CSS returned 200
  from the scratch origin, which proves asset delivery only. The historical bundle
  (`index-B85-lOud.js`) was unavailable; functional equivalence was not demonstrated.
  The [cold-cache browser mount](v14-release-acceptance-evidence.md#cold-cache-browser-mount-observed-and-recorded)
  was for the **new** release: its assets loaded at 200, and the unauthenticated
  `/api/auth/me` probe correctly returned 401.

## Rollback procedure (corrected)

Use the matching pre-cutover backup and executable revision for the release being
rolled back. The concrete backup and revision below are the V13 rehearsal pair.

1. Stop all writers and confirm they have exited; confirm the port is free.
2. Restore the database from `rabbit.sqlite.release-backup-v13`.
3. Check out `d9edf97` in the release checkout.
4. Rebuild the frontend from that source (temp outDir per the build discipline) and
   deploy index.html plus assets/ together into the static directory.
5. Reload the services; verify the port, an authenticated endpoint, and both asset
   URLs.
6. Note: the restored graph is the empty post-cleanup state (0 projects), so no
   journal or workspace state needed matching; a rollback with live data must also
   retain matching journals and workspace artifacts per INSTALL.md.
