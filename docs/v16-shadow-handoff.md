# V14 P16a — offline shadow pause handoff

This is a **test-only** integration of the selected-v5 shadow review with the P12 negative-only intake. There is no production caller, schema migration, live v5 Apply, or change to admission. P16 evaluation is separate.

## Two commitments, one offline transaction

The in-process fixture runs Rabbit's unmodified Claim and terminal-limitation Apply, including their receipt checks, before the handoff. It copies the committed SQLite history. The handoff never emits an Apply event: the `decision.incomplete` event sequence comes from the fixture's real Apply, not from the v5 reply or an increment of the basis sequence.

- **Real Apply:** The Claim and Apply validators require exact canonical legacy `ProjectDetail` bytes; adding a `decision_review` member would invalidate that stored snapshot. P12 receives the legacy basis (digest, knowledge/planning revisions and basis sequence) and checks the existing terminal execution and event on initial delivery.
- **Shadow review:** The test adds a trusted P14 `decision_review` projection to the exact retained graph. Removing just that member must reproduce the retained bytes, byte for byte; the claim digest and project instance, execution, epoch, generation, revisions, and basis sequence must match. P15a checks the separate v5 snapshot digest and resources and retains the canonical request, exact validated reply, and receipt. P15b's create-only veto does not author a limitation, and a veto result cannot be handed off as one.
- **Referral:** Only a validated terminal limitation becomes `no_progress_requested`. Focus, root, as-of time, anchor, attempts, code, blocker, condition, and description come from the checked review. The P12 canonical request binds the payload digest. The compact canonical payload holds `shadow_review_request_sha256` and `shadow_snapshot_sha256`; the full review and reply remain in P15a's rows. The description is bounded untrusted text (384 UTF-8 bytes), not an instruction or report prose.

The **offline** caller owns `BEGIN IMMEDIATE` on one copy. One enclosing savepoint covers the P15a receipt and review (key: project instance, execution ID, **basis** sequence) and the P12 row (key: project instance, execution ID, **applied** sequence). The caller's commit makes all three rows visible together; either write's failure unwinds the pair even if the caller catches the error. A caller rollback removes both. The fixture's already committed Claim/Apply is outside this boundary and is never rewritten. Exact replay verifies and returns the retained pair without DML; changed canonical bytes conflict (the P15a request also commits the exact reply bytes). One missing side is invalid history, not a fresh delivery.

## Validation matrix

Controls are in `cairn/tests/cairn_y_core/test_shadow_pause_handoff.py`.

| Boundary | Positive control | Negative or replay control |
|---|---|---|
| Source Apply and frozen binding | Actual terminal Apply, child focus and distinct root, one real prior concluded attempt | Invented Apply sequence is rejected by P12; a different graph or claim generation cannot be used as the v5 view |
| Atomicity | One review, one review receipt, one referral; a second connection sees none before commit | `AFTER INSERT` failure at the referral and explicit caller rollback leave all three rows absent |
| Identity and bytes | Ignore the response, reconnect, and recover the original; reused project, goal, execution and sequence IDs with a different creation instant remain independent | Changed limitation bytes conflict; a missing committed side cannot be backfilled |
| Code and condition | `unchanged_inputs` / `missing_evidence` → `material_input_change`; `review_required` / `allowance_exhausted` → `operator_disposition`; `reconciliation_required` → `operator_reconciliation` | Each code rejects both other conditions. Malformed output, wrong frozen root, or a 385-byte description yields only bounded `invalid_review` |
| Authority and visibility | The governed fixture's existing admission is unchanged before and after, as are all non-sidecar rows. P8's explicit offline projection shows the focus referral and the other active root | No new hold, revision, event, Fact, Step, receipt of authority, or automatic continuation. The default report does not read the offline tables; even the explicit projection omits model prose |

A referral is for this focus, not proof that every goal is blocked; `resume_on` is a necessary review condition, never permission to proceed. No live enablement follows from these controls. A live v5 integration would require a separately approved production seam; this fixture does not select one.
