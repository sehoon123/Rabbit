# Rabbit Korean UX — Projects list unit

Base: `145c704ace9541459a56b9715d84dcd4603e39c1`

## Design and ownership

Public Cairn/Cairn_Y material describes a deliberately small, goal-directed engine whose append-only Fact/Goal/Step graph externalizes shared memory, evidence, and the causal path produced by Decide and Execute. Rabbit localization is presentation ownership only: the frontend owns translated UI framing and locale-bound display formatting, while Cairn/server truth remains authoritative.

This unit localizes only `ProjectsPage`, `ProjectCard`, and `ProjectCampaignPreview`. Korean remains the default and English remains the runtime alternative. Project and campaign IDs, titles, origin/goal/hints/descriptions, campaign narrative/evidence, Worker/provider/tool names, wire statuses, request bodies, idempotency keys, UTC/storage values, and raw server messages are not translated or rewritten. Existing provider-bound `Asia/Seoul` formatters remain display-only. Known project and goal statuses use the existing runtime label helpers; unknown wire values remain raw.

Project-load, delete, and reopen client-owned messages now remain dictionary descriptors until render. Delete confirmation descriptors are resolved with the currently rendered locale, including after the dialog opens. Raw server messages and uncertainty still take precedence. Existing auth-generation fences, status-command identity and retries, delete discard behavior, create/text submission keys, request paths/bodies, and uncertain-response handling are unchanged.

## Evidence and narrow-width behavior

- Flat Korean/English dictionaries cover all UI-owned visible, ARIA, placeholder, filter, loading, empty, error, confirmation, pagination, and action labels in the three bounded components.
- Source-range tests require literal dictionary and descriptor keys and reject Han UI literals in exactly `ProjectsPage`, `ProjectCard`, and `ProjectCampaignPreview`.
- Project-card and campaign evidence models preserve raw title, ID, Worker, trigger, and campaign lead identity. Source tests reject `clampText` in the bounded range.
- Project title/ID, Worker/trigger, and campaign lead preserve line breaks and use `overflow-wrap: anywhere`; the former two-line campaign clamp and hidden overflow were removed.
- An installed headless Chrome fixture at a 280px content width used the production CSS. It preserved all five long multiline Korean/URL fixtures byte-for-byte, reported every fixture horizontally reachable, and confirmed campaign lead `pre-wrap`, `overflow-wrap: anywhere`, no line clamp, visible overflow, and a 704.92px full rendered height.

## Validation

- `npm ci --offline`: passed; 77 packages audited, 0 vulnerabilities. npm reported its existing allow-scripts advisory for esbuild/fsevents.
- `npm test`: passed, 63/63.
- Temporary production build (`VITE_OUT_DIR=/tmp/rabbit-ko-projects-list-prod npm run build`): passed.
- Temporary graph-preview build (`npm run build:graph-preview`, output under `/tmp/rabbit-graph-preview`): passed.
- Both builds emitted only the existing large-chunk advisory.
- Bounded source scan: zero Han lines in the exact three-component range; dictionary parity and literal-key checks passed.
- `git diff --check`: passed.

## Deferred inventory

The exact remaining frontend screen inventory is: the new-project creation modal and shared text-action form chrome; project workspace/inspector/timeline and full campaign UI; vulnerability lists, filters, drawer, report composer, and export-record UI; Worker management; templates; non-language settings/health UI; and password-change UI. Server reports and report-agent behavior, report exports, Markdown/CSV/JSON/YAML contracts, and DOCX/PDF generation/font handling also remain deferred.

Known accepted P2 deferred with the vulnerability report screen: one report-draft failure can be presented twice through both `reportError` and `reportHint`. This unit does not change that report UI or behavior.

Native IME composition and screen-reader interaction were not run. No generated server static files, dependency/lock files, Python/server/schema/provider/model/benchmark paths, user database, report/export code, DOCX, or PDF files are part of this unit.

## Exact-review closure

The blocking findings on candidate `3415c98478557a818a497550d08ab60968049f31` are closed in the follow-up commit:

- Restored the exact locale-independent persisted reopen seed `补充验证或重新探索`. The localized placeholder is now presentation-only. The actual `TextActionModal` draft controller initializes once, so a locale rerender changes chrome without resetting edited text or changing the stable `prepareSubmission` signature/key.
- Added optional `cancelLabel` support to `TextActionModal`. Only the Projects-list Reopen consumer passes `t("common.cancel")`; every other caller retains the prior `取消` default.
- Connected Reopen to a tested request builder preserving `/projects/{id}/reopen`, `POST`, `body.description`, and `creator: "Human"`. A controller/request regression opens equivalent Korean and English drafts, proves untouched bodies/signatures/keys equal the base, switches presentation locale around an edited draft, and verifies Korean/English Cancel labels.
- Strengthened source coverage to require the raw evidence model values in the rendered JSX, every `t()` key to be literal, all referenced keys to exist in both dictionaries, the stable seed at the Reopen call, and the single localized Cancel override.

Follow-up validation passes 64/64 frontend tests. Native IME and screen-reader interaction remain not run.
