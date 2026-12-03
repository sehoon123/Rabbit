# V14 P15a — frozen shadow review enforcement

Selected-v5 (`rabbit:decision-context:selected-v5` / `evidence-review-v1`) remains offline and non-actuating. `dispatcher.shadow_review_pipeline.run_shadow_review` accepts canonical P14 claim snapshot bytes, their identity and project instance, and trusted contract bytes. It either accepts one directly supplied raw reply or uses the pinned, in-process mock; it has no provider, repair, live Apply/Execute, or pause-intake route. It does not normalize to a PlanDelta. Read the stored text as a diagnostic, not as evidence of progress, instructions, or work authority.

## Offline record seam for P16

`server.shadow_review_store.initialize_shadow_review_store` explicitly creates the tables on a private scratch SQLite store under the caller's `BEGIN IMMEDIATE`. This is not a migration. Access is through the trusted offline caller only: keep the database and its SQLite side files in a private directory, restrict copies to diagnostic readers, and do not put this data in logs, reports, project hints, or planning inputs. No prompt is stored.

Both tables use the key **`(project_id, project_created_at, execution_id, basis_event_seq)`**, where the sequence is the **frozen claim basis**, not an `applied_event_seq`. No graph event, Step, Fact, live receipt, or P12 referral is synthesized.

| Table | Fields beyond the key |
|---|---|
| `offline_shadow_review_records` | `request_json` (canonical RFC 8785 bytes, ≤32 KiB) and `untrusted_reply_utf8` (exact, validated UTF-8 answer, ≤1 MiB, including original member order and whitespace) |
| `offline_shadow_review_receipts` | `request_sha256` (lowercase SHA-256 of the exact `request_json` bytes) |

`request_json` has exactly these members:

| Member | Meaning |
|---|---|
| `basis` | `project_id`, `project_created_at`, `execution_id`, `project_epoch`, `generation`, `knowledge_revision`, `planning_revision`, `event_seq`, `snapshot_sha256` from the checked P14 `SnapshotRef` |
| `resources` | P14 pin: `policy`, `contract`, `prompt_group`, `prompt_sha256`, `contract_sha256`, `max_steps`, `main_utf8_bytes`, `retrieval_utf8_bytes`, `review_utf8_bytes`, `history_initial_utf8_bytes` |
| `context_sha256` | P14 canonical package-map digest including the exact sheet; staged history pages are bound by its manifest |
| `disposition` | The strict parser's ordinary result kind; diagnostic only |
| `review` | `goal_id`, seven-member `window`, `missing`, `gap_ref`, `recent` in frozen order, and bounded untrusted `statement` |
| `checks` | In reply proposal order; each association carries exactly `goal_id`, `source_fact_ids`, `check`. The typed check includes its `card_ref`, cases, designated relation and conditional references, and bounded untrusted `why`. No created Step IDs. |
| `terminal_limitation` | `null` or the validated `code`, `blocker_ref`, `resume_on`, and bounded untrusted `description`. `resume_on` is a necessary condition, not authority. |
| `untrusted_reply_sha256` | SHA-256 of the exact retained answer bytes; binds all validated text, including any completion, administration, or advisory conflict text, without turning it into another typed output. |

The two rows are inserted, checked and released together within one savepoint and the caller's transaction. The returned `ShadowReviewRecord` exposes only `key`, `request_sha256`, `request_json`, and `untrusted_reply_utf8`; it is provisional until the caller commits. Same-identity submission verifies the original pin, canonical request and exact reply; no second record or mock invocation. A differing pin/reply conflicts. For known committed history, use `read_shadow_review_record` (and the previously retained commitment if available); it errors on absence rather than trying fresh work. The separate receipt detects a missing review even on ordinary resubmission; an orphan review is also invalid. The database's guards and receipt detect inconsistent history, not replacement of the entire database by a party with write access to all trusted copies.

## Enforcement matrix

Paths below are relative to `cairn/src/cairn`. Controls are in `tests/cairn_y_core/test_shadow_review_pipeline.py`.

| Boundary | Enforcement | Control |
|---|---|---|
| Frozen basis and prompt | `dispatcher/shadow_review_pipeline.run_shadow_review` derives the P14 v5 pin (including original snapshot/instance/identity checks), verifies the installed prompt and supplied contract digests, and renders only the pinned staged bytes in one pass. A constructible zero-step P14 fixture is inert: this boundary requires `max_steps >= 1` like the existing renderer/parser. | Real frozen sheet, exact text inserted once with inert placeholder-shaped evidence and hints. Wrong snapshot, instance, resource or zero limit never reaches the mock. |
| Strict reply and pinned references | `dispatcher/shadow_decide.parse_pinned_decide_output` checks the complete raw answer against the same package and full snapshot-only card bindings. P15a never invokes plan normalization. | Real v5 mock check, wait, witnessed completion and limitation; ordered echo and checks. A mixed valid/out-of-scope reply (collection, command, network, active retry, missing/unoffered card, foreign source or rewritten description) is rejected in full. Prose fields are untrusted diagnostics, not an operation language. |
| Malformed, contradictory, or failed delivery | `ShadowReviewValidationFailure` returns exactly `invalid_review` and the P14 review-material fingerprint (not the volatile claim identity/time). Oversize UTF-8, invalid replies and transport failures write nothing and do not become a limitation; no repair or repeat invocation. | Garbage/refusal, duplicate keys, bad echo, contradictory branches, failed transport, raw bounds, and a mock fixture with no warranted disposition. Invalid text absent from returned diagnostics, logs and stored rows. |
| Immutable atomic write and replay | `server/shadow_review_store` uses separate immutable receipt and review rows, canonical/digest readback, and no update/delete/replacement. A partial or forged row is invalid history. | Reopen and exact replay, conflicting identity submissions, reused display IDs, suppressed/failed write rollback, missing/tampered sidecar or receipt. Replay never calls the mock or writes anything. |
| No changes to old pins or runtime | New offline modules only; no caller in the live scheduler, journal, worker driver, API, DB migration, or P12 pause intake. | Existing legacy pin byte goldens and full backend/evaluator gates. |

Independent comparable-history, witness and relation admission beyond the supplied frozen records remains P15b. P16 owns atomic integration with the offline negative-only intake and its real applied-event identity, and evaluation. Neither the record nor a validation failure grants authority to resume work.
