# V14 P14 — selected-v5 shadow review sheet and pins

`rabbit:decision-context:selected-v5` / `evidence-review-v1` is an **offline, read-only** selection policy. It does not opt a live claim into v5, change any live allowlist/default, or create a runnable Step. The trusted input provider is an interface: an offline state owner supplies redacted, attested criterion, record, lineage, current-use and frontier inputs in its claim transaction. Goal descriptions, Finding prose and model assertions do not supply them. Full-history admission and applying replies are outside this package.

## Capability matrix

| Pin policy (`rabbit:decision-context:` prefix) | Required main | Evidence reuse/originals | Test history | Finding summary | Review sheet |
|---|---|---|---|---|---|
| `full-v1` | Historical full canonical bytes for the digest; stages `selected-v1` | As `selected-v1` | As `selected-v1` | No | No |
| `selected-v1` | Original selected 32 KiB path | Original annex/index | Original summaries, no grouped pages | No | No |
| `selected-v2` | Historical 32 KiB path | Bounded originals | Grouped legacy pages included in the file map | No | No |
| `selected-v3` | Historical 32 KiB path | Bounded originals | Lookup pages bound via ordered manifest; initial ≤8 KiB | No | No |
| `selected-v4` (**live default**) | Historical 32 KiB path | Bounded originals | Lookup pages; initial ≤8 KiB | Bounded, when nonempty | No |
| `selected-v5` (**offline only**) | Same 32 KiB cap and six protected sections, in the same first-refusal order | Bounded originals; no generic recent Facts, repeat producer descriptions or optional Step-note excerpts in the initial main view | Lookup pages; initial ≤2 KiB | Bounded, advisory, when it fits | `decision-review.json` ≤6,144 bytes **inside** 16 KiB combined retrieval |

The six protected sections are origin/project metadata, full top-level goals, global goal progress, ordinary open Steps, unsuperseded execution errors, and authoritative evidence corrections/reviews. The main file does not point to or inline the sheet. The v5 prompt resource names it; only the prompt renderer inlines it.

## Binding sheet JSON

Exact top-level keys: `goal_id`, `window`, `missing`, `gap_ref`, `recent`, `cards`, `completion_witness_fact_ids`, `blockers`, `frontier`, `coverage`. Integers are exact nonnegative I-JSON integers (≤2⁵³−1); UTC instants are calendar-valid `YYYY-MM-DDTHH:MM:SSZ`. Graph identifiers retain their exact bytes (up to 256 UTF-8 bytes in the projection, or the existing smaller field bound); local handles are `[A-Za-z0-9._-]{1,64}`. Required bounded display or case text is nonblank, ≤512 UTF-8 bytes, without controls. No identifier, literal case, witness or required binding text is truncated.

- **Focus and window:** `goal_id` is selected by `(claim_generation − 1) % n` over sorted eligible active goal IDs from the trusted inventory. Empty eligibility is a system diagnostic. `window` has **exactly** `basis_seq`, `as_of`, `root_goal_id`, `anchor_kind`, `anchor_seq`, `anchor_at`, `attempts_since`. The trusted root anchor is the most recent independently verified criterion closure, otherwise activation if known, otherwise `coverage_start`; the anchor cannot follow the basis in sequence or time. Foci on the same root share the anchor. `attempts_since` counts distinct, attested normal Execute conclusions for that root after the anchor; it is not a count of Steps, Facts, provider turns or receipts. Attested former sub-goal lineage preserves root attribution when that sub-goal is removed; unresolved attribution remains unknown.
- **Current gap:** `missing` is the number of still-unverified predeclared criteria for this focus, or `null` when unbound. `gap_ref` is an outstanding criterion handle, `unbound` when `missing=null`, `null` when `missing=0`. Only zero carries nonempty `completion_witness_fact_ids`, a sorted distinct Fact ID list from the verifier/operator, never guessed from graph presence.
- **Recent attempts:** latest four attested `step.finished` links for the focus (all if fewer), newest `event_seq` first, not wall-clock order. Each row has `step_id`, `fact_id`, `event_seq`, `execution_id` (canonical UUID), `question`, `observation`, `strategy_class` (`read_field`, `cross_record`, `unclassified`), `result` (`supported`, `not_observed`, `inconclusive`, `execution_error`, `untyped`), `takeaway_ref`, `takeaway`, `condition_status`. `takeaway=null` and `takeaway_ref="not_recorded"` mean that no value or limitation was attested on that Fact. `question_truncated` / `observation_truncated` appear as `true` only when the corresponding excerpt was shortened at a character boundary. `condition_status` is `usable`, `condition_unrecorded`, or `conflict_candidate` (keep the historic effect), or `superseded`, `confirmed_conflict`, `bound_generation_stale`, `condition_retracted`, `unusable_dependency` (effect `unusable`). A corrected row still carries its historical `result`.
- **Cards:** up to `min(3, max_steps)` in stable criterion/slot order. A card has `card_ref`, `goal_id`, `from` (canonical nonempty Fact ID list), `description`, `strategy_class` (`read_field` or `cross_record`), `cases` (`expect_case`, `falsify_case`, `unknown_case`, distinct handles), `relation`, `test_key`, `test_question`, `test_condition_fact_ids` (0–8 canonical IDs, ≤128 UTF-8 bytes each) and optional `test_method`. `first` omits `prior_step_id` and `change_ref`; `different_class` requires `prior_step_id` only; `changed_input` requires both. These are **server-designated** bindings from the trusted comparable-history inventory, not freely selectable labels. Full-history veto is P15; a missing join or short sample cannot establish `first`.
- **Blockers:** records have exactly `code`, `blocker_ref`, `resume_on`. `unchanged_inputs` / `missing_evidence` → `material_input_change`; `review_required` / `allowance_exhausted` → `operator_disposition`; `reconciliation_required` → `operator_reconciliation`. Incomplete inventory is not exhaustion. A `resume_on` condition conveys no permission.
- **Frontier:** `focus_open_step_ids` (sorted distinct admissible Step IDs), `focus_open_count`, `project_open_count`, `focus_quarantine_count`, `project_quarantine_count`. Counts come from the frozen authority and the exact quarantine set, not the cards or visible history sample.
- **Coverage:** `history_complete`, `inventory_complete`, `attempts_since_lower_bound` (booleans), `total_focus_concluded`, `older_focus_concluded`, `unassigned_since`, `unknown_since`, `legacy_untyped_focus`, `omitted_cards` (counts), `remaining_allowance` (authenticated count or `null`), `dispositions` (counts for `released`, `expired`, `cancelled`, `retired`, `abandoned`, `feedback`, `incremental`), `card_bindings` (keyed by offered `card_ref`). A card binding carries `criterion_ref`, `subject_ref`, `slot_ref`, `operands` (one or two `{fact_id, artifact_id, content_sha256, provenance_ref, field}` named immutable records), `predicate` (`{operator, value}`: `equals` with a fixed literal, or `fields_equal` with `null` value), `condition_heads` (`{scope_id, generation}` records), `case_meanings` (bounded text keyed by the three case roles), and, when designated, `prior` (an attempt row even if older than the four) and/or `change` (`{change_ref, event_seq, fact_id, description}`). The full trusted criterion/subject/slot identities and the authority commitment stay snapshot-only.

For cognition §3 the **reply** `recent` item still has exactly six keys: `step_id`, `fact_id`, `strategy_class`, `result`, `takeaway_ref`, `effect`. The reply copies the seven-key window and the `missing`/`gap_ref` values. Its `check.relation`, conditional references and cases must match the designated card; the extra sheet fields are never extra reply keys.

## Freeze, budgets and recovery

- `freeze_shadow_decision_snapshot` checks the explicit project instance and revisions inside the caller-owned transaction and captures the one claim basis, trusted projection and typed resource pin. It does not commit, issue a lease, or edit ordinary `ProjectDetail`, receipts or HTTP. The snapshot-only `decision_review` member is neither optional for v5 nor synthesizable during recovery. Compare the original SHA-256 and exact claim basis before use. There is no live query on recovery.
- The resource pin names the contract, `default` or `mock` prompt group, SHA-256 of the exact versioned prompt and contract resources, `max_steps` and byte limits. Only the marked offline `snapshot_pending` store can load the pin; no-marker journals retain their historical live convention. The pinned group resolves `decide.v5.md`; a missing/changed resource or mismatched snapshot/pin quarantines instead of substituting a different version. Actual templates and parser are the sibling's files.
- The package SHA-256 is over the RFC 8785 `{filename: UTF-8 contents}` map including `decision-review.json`. The ordered history manifest commits each lookup name and content digest; the lookup files do not expand the file-map hash. The shadow capacity fingerprint includes required graph material, sheet/binding material and resource limits, not the lease or volatile claim time/sequence. Live typed capacity reporting remains v4-only.
- `review + index + annex ≤ 16,384` serialized bytes. The fitter counts JSON escaping and UTF-8, allocates optional excerpt bytes after required rows and shares that space across questions/observations. If even their minimum forms cannot fit, `decision_review` reports serialized bytes, limit and required item count (attempts, cards, blockers, witness and focus-open IDs). This is a non-runnable diagnostic, not a model limitation. The 8 MiB server freeze guard and earlier 32 KiB main refusals still apply.

## Measured budget, offline

These fixtures are **synthetic**, not a reconstruction of the reported 66-hour run. The 66-hour shape has 230 Facts, 241 Steps and 200 fixture-attested conclusions. Growth shapes model the audit counts with 4,500 historical Steps and 1 or 500 open; their unmatched history is explicitly marked unknown. The measured 90-goal case happens to cross at the next required member even though it has zero unresolved failure rows: the measurement is the **cumulative** main encoding, not an isolated row size.

Measured bytes use the real selector and frozen file encodings. The offline harness renders the exact cognition §3 default prompt with intact operator hints and the exact pinned sheet once in the user message. It serializes a deterministic JSON chat frame: start, read main, then read index and annex; when lookup pages exist, read their manifest and one page. Each request includes the entire conversation prefix. It does not exhaust every available page or simulate off-lane tool calls.

| Fixture | Snapshot B | Sheet B | Main B | Sheet+index+annex B | Optional rereads B | Peak request B | Cumulative request B |
|---|---:|---:|---:|---:|---:|---:|---:|
| 66 h / 230 Facts / 241 Steps | 191,250 | 4,536 | 32,688 | 16,122 | 15,411 | 64,015 | 294,796 |
| 1k Facts / 1 Goal / 1 open | 1,788,396 | 931 | 1,732 | 16,001 | 15,070 | 25,281 | 55,252 |
| 10k Facts / 1 Goal / 1 open | 4,452,396 | 931 | 1,732 | 16,002 | 15,071 | 25,282 | 55,254 |
| 1k Facts / 89 Goals / 1 open | 1,813,088 | 931 | 32,701 | 16,001 | 15,070 | 60,180 | 159,949 |

| Refused fixture | First refusal | Observed B / limit B | Item count |
|---|---|---:|---:|
| 50k Facts / 1 Goal / 1 open | `snapshot_bytes` | 16,292,396 / 8,388,608 | n/a |
| 1k Facts / 90 Goals / 1 open | `unresolved_failures` | 32,787 / 32,768 | 0 |
| 1k Facts / 1 Goal / 500 open | `open_steps` | 85,790 / 32,768 | 500 |
| 1k Facts / 100 Goals / 500 open | `global_progress_overview` | 36,456 / 32,768 | 100 |

**Token proxy only:** *ByteLex-4* splits into Unicode word runs, whitespace runs and single punctuation/symbol characters, and counts up to four UTF-8 bytes per lexeme unit. It is sensitive to JSON punctuation and wrapper escaping, not a learned tokenizer or an estimator validated against flash. “Wrapper” is the residual in the actual serialized harness frame after subtracting the raw content estimates; it includes quoting/escaping, system/tool instructions and role metadata. No provider calls, messages billed, cache reads or latency were measured. Provider usage and cache telemetry are **unavailable**, not zero token costs.

| Fixture / comparison | Instructions | Sheet | Main / evidence | Optional rereads | Wrappers | After main only | Peak | Cumulative |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Design target (provider input tokens, not proxy units) | 2,300 | 3,200 | 10,500 | 2,700 | 1,000 | — | 19,700 | — |
| 66 h (ByteLex-4 proxy) | 2,445 | 2,037 | 14,738 | 7,037 | 5,374 | 22,819 | 31,631 | 145,006 |
| 1k / 1 Goal (ByteLex-4 proxy) | 2,343 | 435 | 814 | 6,687 | 1,919 | 4,096 | 12,198 | 26,361 |
| 10k / 1 Goal (ByteLex-4 proxy) | 2,343 | 435 | 814 | 6,687 | 1,919 | 4,096 | 12,198 | 26,361 |
| 1k / 89 Goals (ByteLex-4 proxy) | 2,343 | 435 | 16,318 | 6,687 | 5,849 | 23,530 | 31,632 | 84,663 |

The byte limits alone do not guarantee a provider input envelope. In this offline proxy the 66 h and 89-goal shapes exceed the nominal budget after the main read even before optional rereads. These are measurements, not tuned outcomes or a basis for trimming required inputs. Provider-token admission and actual cache-aware costing need independent offline validation before any provider use.

Reproduce from `cairn/` in a clean checkout with its isolated venv. The
[shipped default prompt](../cairn/src/cairn/dispatcher/prompts/default/decide.v5.md)
matches the measured literal byte for byte. Verify the pinned digest and wrap
those bytes in the fence expected by the offline measurement helper:

```sh
.venv/bin/python -I -B - <<'PY'
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sys

sys.path.insert(0, str(Path('tests/cairn_y_core').resolve()))
from test_decision_review_budget import measure_budget

prompt = Path('src/cairn/dispatcher/prompts/default/decide.v5.md').read_bytes()
if sha256(prompt).hexdigest() != 'd3d98fdd9039c13b1f104b025ed1cba202121754e61e529cf50a0f7c09d700dc':
    raise SystemExit('The default prompt does not match the measurement pin')
with TemporaryDirectory(prefix='rabbit-p14-budget-') as scratch:
    design = Path(scratch) / 'prompt.md'
    design.write_bytes(b'```text\n' + prompt + b'```\n')
    print(json.dumps(measure_budget(design), indent=2))
PY
```
