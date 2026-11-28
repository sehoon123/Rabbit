# Rabbit Korean UX — Audit and Dashboard unit

Base: `1dd3bd5bd24532bdbe3362c254a3d2e441a55ed5`

## Design and ownership

Public Cairn/Cairn_Y material describes a deliberately small, goal-directed search engine whose append-only Fact/Goal/Step graph externalizes memory and preserves the evidence and causal path produced by Decide and Execute. Rabbit-specific localization is therefore a presentation concern only: the frontend owns translated UI framing and locale-bound display formatting; it does not own graph facts, audit evidence, domain values, or server truth.

This unit localizes only `AuditPage`, `DashboardPage`, and the dashboard chart helpers they render. Korean remains the default, English remains the fallback/runtime alternative, and display timestamps use the provider-bound `Asia/Seoul` formatter. The API, UTC source timestamps/storage, wire schemas and enum values, project/Worker/vulnerability IDs, audit action/summary/detail/actor/target evidence, graph/provider/model behavior, and server-authored errors remain unchanged. Known project/Worker/severity values receive existing runtime display labels; unknown values remain raw.

Async load fallbacks now remain message descriptors until render so a locale switch cannot leave stale client-owned text. Raw server errors and uncertainty still take precedence and are preserved.

## Validation coverage

- Flat Korean/English dictionary parity and named interpolation remain covered.
- Audit/Dashboard Korean and English labels, count/ID/time interpolation, runtime enum switching, and raw unknown enum fallback are covered.
- A deterministic source-range test checks `AuditPage`, `DashboardPage`, and their three dashboard chart components for complete dictionary keys and rejects Han literals. There are no reviewed raw compatibility literals in these ranges; server-provided Han evidence can still render unchanged at runtime.
- Audit summary, detail, actor, and target evidence use one pure row model with no clamping. Audit-only `pre-wrap`/`overflow-wrap: anywhere` styling preserves line breaks and long unbroken values in the visible row; `title` remains optional supplemental text.

## Exact-review remediation

The two blocking P1 findings on candidate `2989791959b80a0bd3cd604f38c58956e668dd19` are closed in this follow-up:

- Removed audit-only nowrap, ellipsis, and overflow clipping from summary/detail/target cells and applied a shared evidence wrapping class. A multiline/long-token fixture checks exact row-model output, direct page use, no `clampText` in `AuditPage`, four visible wrapping-class connections, and the CSS contract.
- Added page-connected `pageLoadErrorDescriptor` use in both load callbacks. Tests create the descriptor under Korean, resolve it after switching to English, preserve a raw uncertain server message, scan all literal dictionary-key references (including descriptor arguments), and require both page load keys explicitly.

No server evidence, wire/UTC value, API behavior, navigation, or role changed.

## Deferred inventory

The exact remaining frontend screen inventory is: projects and new-project/reopen UI; project workspace/inspector/timeline/campaign UI; vulnerability lists, filters, drawer, report composer and export-record UI; Worker management; templates; the non-language settings/health UI; and password-change UI. Server reports and report-agent behavior, report exports, Markdown/CSV/JSON/YAML contracts, and DOCX/PDF generation/font handling are also deferred.

Known accepted P2 deferred with the vulnerability report screen: one report-draft failure can be presented twice through both `reportError` and `reportHint`. This unit does not change that report UI or its behavior.

No generated server static files, dependency or lock files, Python/server code, provider/model paths, benchmark paths, user database, wire schema, report/export code, DOCX, or PDF code are part of this unit.
