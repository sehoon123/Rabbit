# Rabbit Korean UX first slice — worker report

Base: `f81703528bfb73875fdbba1913ec9dfa564e3769`

## Implemented

- Added a dependency-free React i18n provider with flat frozen `ko-KR` and `en` dictionaries.
  - `ko-KR` is the validated default; `en` is the fallback.
  - Locale selection persists under `rabbit-locale` and updates the root `lang` attribute.
  - Named `{token}` text interpolation does not render HTML.
  - Development missing-key warnings are deduplicated. The reviewed Korean fallback allowlist currently contains only `locale.englishName`.
- Changed pre-hydration HTML language to `ko-KR` and wrapped `App` in the provider.
- Translated the bounded shared surfaces: boot/session feedback, login/register, top navigation and vulnerability subnavigation, global search, common confirm/modal/toast defaults and accessibility names, and the notification panel.
- Added an interface-language selector to the existing settings modal. Switching locale changes presentation only; IDs, evidence, task types, enum values, request payloads, and stored product data remain unchanged.
- Added `Asia/Seoul` date-time, date, time-of-day, date-key, offset-date-key, and relative-time presentation helpers. Notification grouping, vulnerability date filtering/trend bucketing, dashboard/Worker refresh times, and existing shared date rendering now use the common presentation path without rewriting API timestamps.
- Replaced module-time translated enum metadata with runtime label helpers for severity, project, goal, step, Worker, confidence, source, health, outcome, and notification level. Unknown values remain visible as the raw code and warn once in development.
- Injected runtime translation into API fallback errors, Worker test messages, and graph labels. Graph projection still preserves source descriptions, IDs, statuses, and evidence.
- Added translated close names to modal and toast icon buttons.
- Guarded the clickable vulnerability-row Enter handler against both React/native IME composition while retaining ordinary Enter and Space activation.

## Validation

Commands run from `cairn/frontend` unless noted:

- `npm ci --offline --ignore-scripts` — passed; 76 packages installed from the offline cache, 0 vulnerabilities reported.
- `npm test` — passed; 41/41 Node tests.
- `npm run build` — passed with Vite 6.4.3; 1,899 modules transformed. The existing large-chunk warning remains (`index` JS about 2.9 MB / 897 KB gzip).
- `git diff --check` — passed.
- Bounded source scan:
  - shell/top-nav/global-search range: no Han literals;
  - login range: only the documented `验证码` server-error compatibility recognizer remains;
  - `api.js`, `utils.js`, `graphModel.js`, `workerPresets.js`, common UI, and notification component: no Han literals.
- Vite regenerated tracked `cairn/src/cairn/server/static/index.html` during validation; it was restored from Git. No generated static output is included in this change.

Tests added or updated cover:

- Korean/English lookup, fallback, named interpolation, dictionary parity, and deduplicated missing warnings;
- locale validation, storage persistence, and root `lang` application through DOM-free fakes;
- Seoul date crossing UTC midnight, date keys, and relative seconds/minutes/hours/days;
- runtime enum label switching, stable `decide`/`execute` values, and raw unknown fallback/warning;
- notification grouping across Seoul midnight;
- graph/API/Worker translator injection;
- translated common close/clear accessibility names;
- composed Enter ignored and ordinary Enter/Space accepted.

## Remaining frontend inventory (deliberately outside this slice)

`App.jsx` still has Chinese user-visible strings in these product-specific screens:

- audit log and dashboard cards/actions;
- project lists, project forms, workspace, inspector, timeline, campaign narrative headings, and project action dialogs;
- most vulnerability report filters/actions/charts/drawer/report-composer/export-record UI (runtime severity labels and IME handling are already converted);
- most Worker console labels/forms/errors (runtime statuses, outcomes, test-success messages, and Seoul refresh time are converted);
- templates, password dialog, and the non-language portions of system settings/health.

The remaining extraction should reuse the same dictionaries and runtime label/date helpers. Legacy Chinese recognizers for server errors/template category inference must remain explicit compatibility inputs rather than visible translations.

## Deferred server/report blockers

Per the bounded first-slice scope, no Python server report, repair-state, Markdown/CSV, DOCX, or PDF code was changed.

- `report_template_service.py` still needs stable repair-status normalization while keeping review `confirmed` separate from repair `fixed` and accepting legacy Chinese values.
- deterministic report fallback/model report-locale contracts and user-facing Markdown/DOCX output remain Chinese-dependent.
- CSV/JSON/YAML compatibility must be decided explicitly rather than silently translating stable schemas.
- Korean DOCX needs licensed East Asian font handling and style-preservation checks.
- PDF still uses unembedded Chinese `STSong-Light` / GB1 configuration without a Korean-capable embedded font or `/ToUnicode`; Korean render/search/copy cannot be accepted yet.
- No provider/model call, benchmark, push, server report generation, or document-generation test was run.

## Exact-review remediation follow-up

Candidate reviewed: `85fb4cd4acfc16dc5601c6e8a205bbae86688259`.

All eight proven findings were remediated without translating additional product screens or changing server/report contracts:

- Removed the mutable formatter locale and API translator singletons. Provider formatters now close over their own locale. API uncertainty/download fallback errors and Worker completion messages carry stable `messageKey` plus named params, and `Toast` resolves them with the provider active at render. Raw server detail/payload and `error.uncertain` remain intact.
- Wrapped the standalone graph preview in `I18nProvider`, added its own locale selector, and added a dedicated Vite graph-preview entry build.
- Added labels for actual wire values `tentative` and `ok` while preserving those values.
- Required own properties for dictionary, enum, and metadata lookups. Provider missing-key history now survives its locale switches in a provider-owned ref.
- Guarded access to the `localStorage` property itself, kept root `lang` updates independent from persistence, and applied the same minimal guard to existing theme boot/persistence.
- Added translated notification-level screen-reader text, unread count and expanded state to the bell, and native `aria-pressed` filter buttons in place of incomplete tab semantics. Notification titles and bodies remain server-authored raw content.
- Made locale-bearing formatters explicit/context-bound; validated dates before presentation/clamping; retained host-local parsing for zone-less timestamps; and made epoch zero, invalid/infinite input, and future heartbeat behavior deterministic.
- Changed reachable English count text to count-neutral wording.

### Follow-up validation

Run from `cairn/frontend` unless stated otherwise:

- `npm ci --offline --ignore-scripts` — passed; 76 packages installed, 0 vulnerabilities reported.
- `npm test` — passed; 48/48 Node tests.
- `VITE_OUT_DIR=/tmp/rabbit-ko-production-build npm run build` — passed; Vite 6.4.3 transformed 1,899 modules. The pre-existing large-chunk warning remains (main JS about 2.91 MB / 898 KB gzip).
- `npm run build:graph-preview` — passed; the standalone `tests/graph-preview.html` entry transformed 1,899 modules and emitted to `/tmp/rabbit-graph-preview`. The same large-chunk warning remains.
- `git diff --check` — passed.
- Generated tracked server static output was not touched; both builds used temporary output directories.

New/updated tests cover delayed API completion followed by locale-dependent render, independent translators/formatters, provider-scoped warning history across locale switches, inherited `constructor`/`toString`/`__proto__` keys, denied `localStorage` property access, contract-shaped `tentative`/`ok` payloads, raw server payload preservation, epoch/invalid/infinite/future date behavior, Seoul time-of-day and trend offsets, zone-less parsing under a non-Seoul host timezone, and count-neutral English output.

### Exact remaining limits

- Parent validation mounted the built standalone preview in installed headless Chrome, observed three canvases, switched `ko-KR` to `en`, reloaded with the persisted `en` preference, and observed matching `document.lang` with no runtime exception. This did not inspect canvas label pixels or the notification accessibility tree.
- Native Korean IME behavior was not exercised; only the existing composition-event unit coverage remains.
- The existing Vite chunk-size warning remains and was not expanded into performance work.
- The product-screen and server/report/document-generation inventory above remains deliberately deferred. No server/PDF/DOCX code, generated static snapshot, dependency, benchmark, provider call, or wire/storage/schema value changed.

## Second rereview remediation follow-up

Candidate rereviewed: `d3123053eb4c84bd5708ada9ebaba615c39c08df`.

All six remaining bounded findings were remediated:

- Screenshot upload and report draft/regenerate inline errors now retain message keys, named parameters, raw messages, and uncertainty, then resolve keyed text with the provider current at render. The screenshot malformed-success regression verifies refresh-before-retry guidance instead of the generic upload fallback.
- Project-status completion, session expiry, and empty-detail fallback use stable keyed toast descriptors. Raw server detail remains raw. The same stale-translation pattern was removed from connected async logout and global-search fallback toasts.
- `I18nProvider` now has explicit `ownsLocaleSideEffects` ownership. Only the production and standalone preview entries opt in to saved-preference reads/writes and `document.lang`; non-owning providers default to `ko-KR` and have no shared side effects.
- Vulnerability filter initialization and persistence use guarded storage access, and persistence catches denied `setItem` calls.
- The notification bell is a disclosure with `aria-expanded` and `aria-controls` linked to a stable panel ID, without a false dialog popup claim.
- Campaign goal tone metadata requires an own property; prototype-key tests cover `constructor`, `toString`, and `__proto__` label and tone fallback.

### Second follow-up validation

Run from `cairn/frontend` unless stated otherwise:

- `npm test` — passed; 50/50 Node tests.
- `VITE_OUT_DIR=/tmp/rabbit-ko-production-build npm run build` — passed; Vite transformed 1,899 modules.
- `npm run build:graph-preview` — passed; Vite transformed 1,899 modules into `/tmp/rabbit-graph-preview`.
- `git diff --check` — passed.
- Both builds retained the pre-existing large-chunk warning and used temporary outputs; tracked generated static remained unchanged.

Parent subsequently ran the installed headless-Chrome mount/switch/reload check described above. Native Korean IME and screen-reader runs remain not-run. No dependency, server/report/document, generated static, wire/UTC/evidence, provider/model, benchmark, or push work was added.

## Final connected-consumer closure

The final connected scan fixed the remaining auth and project-status consumers:

- Login and registration now retain malformed-success uncertainty descriptors and resolve them with the current locale instead of advising a potentially duplicate retry. Intentional 400/401/409/422/429 summaries remain distinct.
- Every project-status completion creates a fresh toast descriptor, so consecutive confirmations restart dismissal.
- Structurally mismatched project-status responses now use `api.incompleteReceipt`, preserve uncertainty, and retain same-submission retry behavior.
- The notification bell exposes `aria-controls` only while its controlled panel is mounted.

Parent validation after these changes: `npm test` 51/51, production and graph-preview builds 1,899 modules each, and `git diff --check` passed. The Chrome mount/switch/reload result remained as recorded above.
