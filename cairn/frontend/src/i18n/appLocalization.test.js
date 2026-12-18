import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { createTranslator, DICTIONARIES, resolveLocalizedMessage } from "./core.js";
import { projectListActionBlockReason } from "../projectLifecycle.js";
import {
  TASK_TYPES,
  auditRowModel,
  goalStatusLabel,
  pageLoadErrorDescriptor,
  projectCampaignEvidenceModel,
  projectCardEvidenceModel,
  projectStatusLabel,
  reviewStatusLabel,
  severityLabel,
  workerStatusLabel,
} from "../utils.js";

const appSource = readFileSync(new URL("../App.jsx", import.meta.url), "utf8");
const styleSource = readFileSync(new URL("../styles.css", import.meta.url), "utf8");

function sourceRange(start, end) {
  const startIndex = appSource.indexOf(start);
  const endIndex = appSource.indexOf(end, startIndex + start.length);
  assert.notEqual(startIndex, -1, `missing source range start: ${start}`);
  assert.notEqual(endIndex, -1, `missing source range end: ${end}`);
  return appSource.slice(startIndex, endIndex);
}

const auditSource = sourceRange("function AuditPage(", "function AuthPage(");
const dashboardSource = sourceRange("function DashboardPage(", "function ProjectsPage(");
const projectsSource = sourceRange("function ProjectsPage(", "function NewProjectModal(");
const newProjectSource = sourceRange("function NewProjectModal(", "function ProjectWorkspace(");
const workspaceSource = sourceRange("function ProjectWorkspace(", "export function GraphCanvas(");
const traceLoadSource = sourceRange("  const loadExecutionTraces = useCallback(", "\n  useEffect(");
const workspaceChromeSource = workspaceSource.replace(traceLoadSource, "");
const traceHistorySource = sourceRange("function ExecutionTraceHistory(", "function Inspector(");
const inspectorSource = sourceRange("function Inspector(", "function ProjectCampaignPanel(");
const campaignPanelSource = sourceRange("function ProjectCampaignPanel(", "function CampaignListBlock(");
const intentModalSource = sourceRange("function IntentModal(", "function TextActionModal(");
const textActionModalSource = sourceRange("function TextActionModal(", "function VulnerabilitiesPage(");
const vulnerabilitiesSource = sourceRange("function VulnerabilitiesPage(", "function ExportRecordsView(");
const exportRecordsSource = sourceRange("function ExportRecordsView(", "function summarizeSeverity(");
const vulnerabilityItemSource = sourceRange("function VulnerabilityItem(", "function VulnerabilityDrawer(");
const vulnerabilityDrawerSource = sourceRange("function VulnerabilityDrawer(", "function ProofPacket(");
const proofPacketSource = sourceRange("function ProofPacket(", "function VulnerabilityNarrativeCard(");
const narrativeSource = sourceRange("function VulnerabilityNarrativeCard(", "function InfoBox(");
const evidenceSource = [vulnerabilityItemSource, vulnerabilityDrawerSource, proofPacketSource, narrativeSource].join("\n");
const decideQueueSource = sourceRange("function decideWaitTone(", "function WorkersPage(");
const workerSource = sourceRange("function WorkersPage(", "function TemplatesPage(");
const workerEditorSource = sourceRange("function WorkerEditor(", "function workerEnvKeys(");
const localizedRanges = [
  auditSource,
  dashboardSource,
  sourceRange("function VulnerabilityTrend(", "function VulnerabilityItem("),
];

test("every App form guards submit-capable keydowns during IME composition", () => {
  const forms = [...appSource.matchAll(/<form\b[^>]*>/g)];
  assert.ok(forms.length > 0, "no App forms found");
  const unguarded = forms
    .filter(([tag]) => !/\bonKeyDown\s*=\s*\{\s*preventComposedEnterSubmit\s*\}/.test(tag))
    .map(({ index }) => appSource.slice(0, index).split("\n").length);
  assert.deepEqual(unguarded, [], "missing form IME keydown guard at App.jsx line(s)");
});

test("new project and workspace shell use complete bilingual chrome keys", () => {
  const source = `${newProjectSource}\n${workspaceChromeSource}`;
  const keys = new Set([...source.matchAll(/\b(?:t\(|messageKey:|pageLoadErrorDescriptor\(error,)\s*"([\w.]+)"/g)]
    .map(([, key]) => key));
  for (const key of [
    "projects.new", "projects.created", "workspace.loading", "workspace.unavailable", "workspace.graphLayout",
    "workspace.concludeTitle", "workspace.addHint", "workspace.completeTitle", "projects.reopenProject", "workspace.renameTitle",
  ]) assert.ok(keys.has(key), `missing L2 chrome key: ${key}`);
  for (const key of keys) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
      assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
    }
  }
  assert.ok(!/\p{Script=Han}/u.test(source), "Han UI literal in L2 source");
  assert.doesNotMatch(source, /\bt\(\s*(?:project\.|form\.|selectedStep\.|PROJECT_REOPEN_DESCRIPTION_SEED)/);
  assert.match(workspaceSource, /\{\s*project\.title\s*\}/);
  assert.match(workspaceSource, /\{\s*project\.id\s*\}/);
  assert.match(workspaceSource, /\bdefaultValue\s*=\s*\{\s*project\.title\s*\}/);
  assert.match(newProjectSource, /\bbuildProjectCreateBody\(\s*form\s*\)/);
  assert.match(workspaceSource, /\bbuildProjectHintRequest\(\s*project\.id,\s*content,\s*submissionKey\s*\)/);
});

test("workspace resume submits directly after confirmation", () => {
  const resume = sourceRange("  const resumeProject = async () =>", "  const completeProject = async");
  for (const key of ["projects.resumeConfirmTitle", "projects.resumeConfirmMessage", "projects.resume"]) {
    assert.match(resume, new RegExp(key.replace(".", "\\.")));
  }
  assert.match(resume, /if \(ok\) await updateStatus\("active"\)/);
  assert.doesNotMatch(resume, /authority|epoch/);
});

test("workspace success and fallback descriptors switch locale without translating raw server evidence", () => {
  const source = `${newProjectSource}\n${workspaceChromeSource}`;
  const successes = [...source.matchAll(/\brunAction\(\s*\{\s*messageKey:\s*"([\w.]+)"/g)].map(([, messageKey]) => ({ messageKey }));
  for (const key of ["projects.created", "workspace.renamed", "workspace.stepCreated", "workspace.stepConcluded",
    "workspace.hintAdded", "workspace.completed", "projects.reopened"]) {
    assert.ok(successes.some(({ messageKey }) => messageKey === key), `missing success descriptor: ${key}`);
  }
  assert.doesNotMatch(source, /\brunAction\(\s*(?:["'`]|t\()|\b(?:title|message|confirmLabel):\s*t\(/);
  const loadKey = workspaceChromeSource.match(/\bpageLoadErrorDescriptor\(\s*error,\s*"([\w.]+)"/)?.[1];
  assert.equal(loadKey, "workspace.loadFailed");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  for (const descriptor of [...successes, pageLoadErrorDescriptor({}, loadKey)]) {
    assert.notEqual(resolveLocalizedMessage(descriptor, ko), resolveLocalizedMessage(descriptor, en));
  }
  const raw = "서버 원문\nhttps://example.test/trace?note={title}\n原始证据";
  const error = pageLoadErrorDescriptor({ message: raw, uncertain: true }, loadKey);
  for (const t of [ko, en]) {
    assert.equal(resolveLocalizedMessage(error, t), raw);
    assert.equal(projectStatusLabel(t, "future_status"), "future_status");
  }
  assert.equal(error.uncertain, true);
});

test("project trace, inspector, and campaign chrome use complete bilingual keys", () => {
  const source = [traceLoadSource, traceHistorySource, inspectorSource, campaignPanelSource].join("\n");
  const keys = new Set([...source.matchAll(/\b(?:t\(\s*|messageKey:\s*|traceLoadErrorDescriptor\(\s*error\s*,\s*)"([\w.]+)"/g)]
    .map(([, key]) => key));
  for (const key of [
    "trace.listLoadFailed", "trace.documentLoadFailed", "trace.warning", "trace.exitCode", "trace.toolCount",
    "inspector.details", "inspector.sections", "inspector.reviveStep", "inspector.stepRevived", "inspector.sourceEvidence",
    "scope.goalCompletion", "scope.reviewScope", "scope.unverified", "projects.campaignHeading",
    "projects.campaignUnavailableHelp", "campaign.signals",
  ]) assert.ok(keys.has(key), `missing L3 chrome key: ${key}`);
  for (const key of keys) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
      assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
    }
  }
  assert.ok(!/\p{Script=Han}/u.test(source), "Han UI literal in L3 source");
  assert.doesNotMatch(inspectorSource, /\brunAction\(\s*(?:["'`]|t\()/);
  assert.match(inspectorSource, /\bgoalStatusLabel\(t, goal\.status\)/);
  assert.match(inspectorSource, /\bstepStatusLabel\(t, "unclaimed"\)/);
  assert.match(inspectorSource, /\blocalizedSeverityLabel\(t, finding\.severity\)/);
  assert.match(campaignPanelSource, /\bconfidenceLabel\(t, finding\.confidence\)/);
  assert.match(inspectorSource, /\bfactKindMeta\(t, fact\.kind\)/);
  assert.match(inspectorSource, /\btestResultMeta\(t, fact\.test_result\)/);
  assert.match(inspectorSource, /<FactEvidenceLinks factIds=\{factInputIds\}/);
  assert.match(inspectorSource, /<FactEvidenceLinks factIds=\{step\.from \|\| \[\]\}/);
  assert.match(inspectorSource, /const checkedSteps = steps\.filter\(\(step\) => step\.to \|\| step\.concluded_at\)/);
  assert.match(inspectorSource, /const notCheckedGoals = goals\.filter/);
  assert.match(inspectorSource, /const inconclusiveFacts = facts\.filter/);
});

test("campaign and inspector keep stored evidence out of translation", () => {
  for (const [source, expressions] of [
    [campaignPanelSource, ["campaign.lead", "campaign.summary", "finding.title", "finding.summary", "finding.source_id"]],
    [inspectorSource, ["detail.project.title", "fact.description", "step.description", "goal.description", "finding.description", "finding.kind", "hint.content", "event.description"]],
  ]) {
    for (const expression of expressions) {
      const raw = new RegExp(`\\{\\s*${expression.replaceAll(".", "\\.")}\\s*\\}`);
      assert.match(source, raw, `${expression} must render raw`);
    }
    assert.doesNotMatch(source, /\bt\(\s*(?:detail\.|campaign\.|fact\.|step\.|goal\.|finding\.|hint\.|event\.)/);
  }
  assert.doesNotMatch(campaignPanelSource, /\b(?:clampText|JSON\.stringify)\(/);
});

test("vulnerability and export list headings, actions, counts and ARIA use bilingual keys", () => {
  const source = `${vulnerabilitiesSource}\n${exportRecordsSource}`;
  const keys = new Set([...source.matchAll(/"((?:vulnerabilities|exportRecords|nav|common|search|review|projects|inspector)\.[\w.]+)"/g)]
    .map(([, key]) => key));
  for (const key of ["nav.reportOverview", "nav.exportRecords", "vulnerabilities.results", "vulnerabilities.importTemplate", "exportRecords.download"]) {
    assert.ok(keys.has(key), `missing L4 chrome key: ${key}`);
  }
  for (const key of keys) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
  }
  assert.match(vulnerabilitiesSource, /\baria-label\s*=\s*\{\s*t\("vulnerabilities\.search"\)/);
  assert.match(exportRecordsSource, /\baria-label\s*=\s*\{\s*t\("exportRecords\.download"\)/);
  assert.match(vulnerabilitiesSource, /\bclientReportDownloadFilename\(project\?\.title\)/);
  assert.ok(!/\p{Script=Han}/u.test(source), "Han UI literal in L4 source");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.notEqual(ko("nav.exportRecords"), en("nav.exportRecords"));
  assert.notEqual(ko("vulnerabilities.importTemplate"), en("vulnerabilities.importTemplate"));
  assert.equal(ko("vulnerabilities.results", { count: 4 }), "결과 4개");
  assert.equal(en("vulnerabilities.results", { count: 4 }), "Results: 4");
  assert.equal(ko("exportRecords.download"), "다시 내보내기");
  assert.equal(en("exportRecords.download"), "Export again");
});

test("vulnerability and export messages wait for the current locale and keep raw errors and filenames", () => {
  const source = `${vulnerabilitiesSource}\n${exportRecordsSource}`;
  const descriptors = [...source.matchAll(/\bmessageKey:\s*"([\w.]+)"/g)].map(([, messageKey]) => ({ messageKey }));
  const willResolve = new Set(descriptors.map(({ messageKey }) => messageKey));
  for (const key of ["vulnerabilities.refreshed", "vulnerabilities.mdExported", "exportRecords.exported", "exportRecords.deleted", "exportRecords.cleared", "exportRecords.deleteTitle", "exportRecords.clearMessage"]) {
    assert.ok(willResolve.has(key), `missing deferred key: ${key}`);
  }
  assert.doesNotMatch(source, /\brunAction\(\s*(?:["'`]|t\()|\b(?:title|message|confirmLabel):\s*t\(/);
  const filename = "원본 {filename}\n报告https://example.test/x?y=1.docx";
  const deleteKey = exportRecordsSource.match(/\bmessageKey:\s*"([\w.]+)"\s*,\s*messageParams:\s*\{\s*filename:\s*record\.filename/)?.[1];
  assert.equal(deleteKey, "exportRecords.deleteMessage");
  const confirmation = { messageKey: deleteKey, messageParams: { filename } };
  const raw = `서버 원문\n${filename}`;
  const error = pageLoadErrorDescriptor({ message: raw, uncertain: true }, "exportRecords.loadFailed");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.notEqual(resolveLocalizedMessage(confirmation, ko), resolveLocalizedMessage(confirmation, en));
  for (const key of ["vulnerabilities.refreshed", "exportRecords.exported", "exportRecords.deleted", "exportRecords.clearMessage"]) {
    const descriptor = descriptors.find(({ messageKey }) => messageKey === key);
    assert.notEqual(resolveLocalizedMessage(descriptor, ko), resolveLocalizedMessage(descriptor, en));
  }
  const fallback = pageLoadErrorDescriptor({}, "exportRecords.loadFailed");
  assert.notEqual(resolveLocalizedMessage(fallback, ko), resolveLocalizedMessage(fallback, en));
  for (const t of [ko, en]) {
    assert.ok(resolveLocalizedMessage(confirmation, t).includes(filename));
    assert.equal(resolveLocalizedMessage(error, t), raw);
  }
  assert.equal(error.uncertain, true);
});

test("vulnerability and export lists preserve route, wire, selection, and raw data wiring", () => {
  assert.match(vulnerabilitiesSource, /\b(?:severityViews|statusViews)\[view\]/);
  assert.match(vulnerabilitiesSource, /\bObject\.hasOwn\(severityViews, view\)/);
  assert.match(vulnerabilitiesSource, /setFilters\(\(prev\) => \(prev\.search === route\.search \? prev : \{[^}]*search: route\.search \|\| ""/);
  assert.match(vulnerabilitiesSource, /\bparams\.set\("vulnerability_ids", selected\.join\(","\)\)/);
  assert.match(vulnerabilitiesSource, /apiRequest\(`\/api\/vulnerabilities\/\$\{encodeURIComponent\(vuln\.id\)\}\/status`,\s*\{\s*method: "PATCH",\s*body: \{ status \}/);
  assert.match(vulnerabilitiesSource, /apiRequest\("\/api\/vulnerabilities\/batch\/status",\s*\{\s*method: "POST",\s*body: \{ ids: selectedIds, status \}/);
  assert.match(vulnerabilitiesSource, /downloadFromApi\(`\/api\/vulnerabilities\/export\?\$\{params\}`, `\$\{title\}\.md`\)/);
  assert.match(vulnerabilitiesSource, /`\/api\/report-templates\/\$\{encodeURIComponent\(active\.id\)\}\/export\?project_id=\$\{encodeURIComponent\(filters\.project_id\)\}`/);
  assert.match(vulnerabilitiesSource, /selected=\{selectedIds\.includes\(vuln\.id\)\}/);
  assert.match(vulnerabilitiesSource, /\{project\.title\}/);
  assert.match(exportRecordsSource, /downloadFromApi\(`\/api\/vulnerabilities\/export\?\$\{params\}`, record\.filename\)/);
  assert.match(exportRecordsSource, /apiRequest\(`\/api\/vulnerabilities\/export-records\/\$\{record\.id\}`, \{ method: "DELETE" \}\)/);
  for (const rawField of ["scope", "project_name", "filename"]) assert.ok(exportRecordsSource.includes(`{record.${rawField}}`));
  assert.doesNotMatch(`${vulnerabilitiesSource}\n${exportRecordsSource}`, /\bt\(\s*(?:vuln\.|record\.|project\.|route\.|filters\.)/);
});

test("vulnerability route filters admit only own severity and review view keys", () => {
  assert.match(vulnerabilitiesSource, /\bconst viewSeverity\s*=\s*Object\.hasOwn\(severityViews, view\)\s*\?\s*view\s*:\s*"";/);
  assert.match(vulnerabilitiesSource, /\bconst viewStatus\s*=\s*Object\.hasOwn\(statusViews, view\)\s*\?\s*view\s*:\s*"";/);
});

test("export format badges use only own aliases and preserve unknown format text exactly", () => {
  assert.match(exportRecordsSource, /\{\s*Object\.hasOwn\(formatLabels, record\.format\)\s*\?\s*formatLabels\[record\.format\]\s*:\s*record\.format\s*\}/);
});

test("vulnerability row and drawer preserve raw review labels and the ignored-only muted tone", () => {
  for (const source of [vulnerabilityItemSource, vulnerabilityDrawerSource]) {
    assert.match(source, /\bconst ignored\s*=\s*vuln\.status\s*===\s*"ignored";/);
    assert.match(source, /<Badge\s+tone=\{\s*ignored\s*\?\s*"muted"\s*:\s*"success"\s*\}>\s*\{reviewStatusLabel\(t, vuln\.status\)\}/);
  }
  const rawStatus = "Future-Review 原文";
  for (const locale of ["ko-KR", "en"]) {
    assert.equal(reviewStatusLabel(createTranslator(locale), rawStatus), rawStatus);
  }
});

test("vulnerability row, drawer, packet and draft chrome use bilingual keys and accessible controls", () => {
  const keys = new Set([...evidenceSource.matchAll(/"((?:vulnerability|vulnerabilities|proofPacket|reportDraft|common|inspector)\.[\w.]+)"/g)]
    .map(([, key]) => key));
  for (const key of ["vulnerability.openDetails", "vulnerability.select", "vulnerability.export", "vulnerability.detailsNav",
    "proofPacket.copyRequest", "proofPacket.copyResponse", "proofPacket.expand", "reportDraft.regenerate", "reportDraft.model"]) {
    assert.ok(keys.has(key), `missing L5 chrome key: ${key}`);
  }
  for (const key of keys) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
  }
  assert.ok(!/\p{Script=Han}/u.test(evidenceSource), "Han UI literal in L5 source");
  for (const source of [vulnerabilityItemSource, vulnerabilityDrawerSource]) {
    assert.match(source, /\breviewStatusLabel\(t, vuln\.status\)/);
    assert.match(source, /\bseverityMeta\(t, vuln\.severity\)/);
  }
  assert.match(vulnerabilityDrawerSource, /\baria-label=\{t\("common\.closeModal"\)\}/);
  assert.match(proofPacketSource, /\baria-label=\{t\("proofPacket\.copyRequest"\)\}/);
  assert.match(proofPacketSource, /\baria-expanded=\{expanded\}/);
  assert.match(narrativeSource, /\baria-label=\{t\("reportDraft\.copyScript"\)\}/);
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(ko("reportDraft.model"), "모델 초안");
  assert.equal(en("reportDraft.model"), "Model draft");
  assert.notEqual(ko("vulnerability.restoreConfirmed"), en("vulnerability.restoreConfirmed"));
  assert.equal(ko("proofPacket.expand", { count: 14 }), "모두 펼치기 (14줄)");
  assert.equal(en("proofPacket.expand", { count: 14 }), "Show all (14 lines)");
});

test("screenshot and report actions store deferred feedback and preserve exact request wiring", () => {
  for (const key of ["vulnerability.screenshotSaved", "reportDraft.regenerating", "reportDraft.modelNoResponse", "reportDraft.templateReady"]) {
    assert.ok(vulnerabilityDrawerSource.includes(`messageKey: "${key}"`), `missing deferred key: ${key}`);
  }
  assert.match(vulnerabilityDrawerSource, /\bvulnerabilityReportErrorDescriptor\(error, "vulnerability\.screenshotUploadFailed"\)/);
  assert.match(vulnerabilityDrawerSource, /\bvulnerabilityReportErrorDescriptor\(error, "reportDraft\.loadFailed"\)/);
  assert.match(narrativeSource, /\bresolveLocalizedMessage\(hint, t\)/);
  assert.doesNotMatch(vulnerabilityDrawerSource, /\bsetReport(?:Hint|Error)\(\s*(?:t\(|`)/);
  assert.match(vulnerabilityDrawerSource, /apiRequest\(`\/api\/vulnerabilities\/\$\{encodeURIComponent\(vuln\.id\)\}\/evidence\/screenshot`,\s*\{\s*method: "POST",\s*body: \{ filename: file\.name, mime_type: file\.type, content_base64: content \}/);
  assert.match(vulnerabilityDrawerSource, /`\/api\/vulnerabilities\/\$\{encodeURIComponent\(vuln\.id\)\}\/report\?use_model=1`/);
  assert.match(vulnerabilityDrawerSource, /apiRequest\(`\/api\/vulnerabilities\/\$\{encodeURIComponent\(vuln\.id\)\}\/report`\)/);
});

test("vulnerability evidence and report content render raw and clipboard payload expressions remain intact", () => {
  assert.doesNotMatch(evidenceSource, /\bt\(\s*(?:vuln|packet|report|step)\.|\bclampText\(/);
  for (const raw of ["vuln.title", "vuln.fact_id", "vuln.project_name", "vuln.project_id", "packet.note",
    "report.executive_summary", "report.vulnerability_proof", "point.content", "report.impact", "report.root_cause"]) {
    assert.ok(evidenceSource.includes(`{${raw}}`), `missing raw value: ${raw}`);
  }
  for (const field of ["evidence", "remediation", "evidence_highlights", "operator_notes", "attack_surface"]) {
    assert.match(evidenceSource, new RegExp(`\\b(?:vuln|report)\\.${field}\\b`), field);
  }
  for (const field of ["request", "response"]) {
    assert.match(proofPacketSource, new RegExp(`\\bconst ${field} = packet\\.${field} \\|\\| "";`));
    assert.match(proofPacketSource, new RegExp(`\\bcopy\\("${field}", ${field}\\)`));
  }
  assert.match(proofPacketSource, /\bnavigator\.clipboard\.writeText\(text\)/);
  assert.match(proofPacketSource, /\bta\.value = text;/);
  const script = 'report.exploit_script.replace(/^```[A-Za-z0-9_+-]*[ \\t]*\\r?\\n([\\s\\S]*?)\\r?\\n?```\\s*$/, "$1")';
  assert.ok(narrativeSource.includes(`const text = ${script};`));
  assert.ok(narrativeSource.includes(`{${script}}`));
  assert.match(narrativeSource, /\bnavigator\.clipboard\.writeText\(text\)/);
  assert.match(narrativeSource, /composerSource !== "template"\s*\? composerSource\s*:/,
    "an unknown composer source must be displayed raw instead of being labeled as a template");
});

test("L5 vulnerability names, packet data and draft prose use wrapping rather than automatic clipping", () => {
  for (const selector of [".vuln-title-text", ".vuln-project-cell strong", ".vulnerability-drawer .packet-block pre",
    ".vulnerability-drawer .report-draft-summary p", ".vulnerability-drawer .report-draft-list li", ".exploit-script-pre"]) {
    const rules = [...styleSource.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
      .filter(([, selectors]) => selectors.split(",").some((part) => part.trim() === selector))
      .map(([, , declarations]) => declarations).join("\n");
    assert.match(rules, /white-space:\s*pre-wrap\b/, selector);
    assert.match(rules, /overflow-wrap:\s*anywhere\b/, selector);
    assert.doesNotMatch(rules, /overflow:\s*hidden|text-overflow:\s*ellipsis|-webkit-line-clamp/, selector);
  }
});

test("Worker page, observability and editor use bilingual chrome and accessible layout controls", () => {
  const keys = new Set([...workerSource.matchAll(/"((?:worker|workerStatus|common|outcome|dashboard|projects|nav)\.[\w.]+)"/g)]
    .map(([, key]) => key));
  for (const key of ["nav.workers", "worker.search", "worker.capacity", "worker.recentTaskCount", "worker.backoffCount",
    "common.retryAfterSeconds", "worker.gridView", "worker.listView", "worker.editorTitle", "worker.sdkHelp"]) {
    assert.ok(keys.has(key), `missing L6 chrome key: ${key}`);
  }
  for (const key of keys) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
  }
  assert.ok(!/\p{Script=Han}|\p{Script=Hangul}/u.test(workerSource), "Han or Hangul UI literal in L6 source");
  for (const layout of ["grid", "list"]) {
    assert.match(workerSource, new RegExp(`aria-label=\\{t\\("worker\\.${layout}View"\\)\\}[^>]*onClick=\\{\\(\\) => setViewMode\\("${layout}"\\)`, "s"));
  }
  assert.match(workerSource, /\baria-label=\{t\(autoRefresh \? "worker\.disableAutoRefresh" : "worker\.enableAutoRefresh"\)\}/);
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.notEqual(ko("worker.editorTitle"), en("worker.editorTitle"));
  assert.equal(ko("worker.backoffCount", { count: 4 }), "재시도 대기 4건");
  assert.equal(en("worker.backoffCount", { count: 4 }), "Backoff records: 4");
});

test("Decide queue panel polls scheduler state and renders localized running and waiting rows", () => {
  assert.match(decideQueueSource, /apiRequest\("\/api\/scheduler\/state"\)/);
  assert.match(decideQueueSource, /window\.setInterval\(load, 5000\)/);
  assert.match(decideQueueSource, /schedulerState\?\.stale/);
  assert.match(decideQueueSource, /running\.map\(\(item, index\) =>/);
  assert.match(decideQueueSource, /queue\.map\(\(item\) =>/);
  assert.match(decideQueueSource, /decideReasonLabel\(t, item\.reason\)/);
  assert.match(decideQueueSource, /decideWaitTone\(item\.wait_seconds\)/);
  assert.match(workerSource, /<DecideQueuePanel \/>/);
  for (const key of [
    "worker.decideQueue", "worker.decideQueueSummary", "worker.dispatcherReportStale",
    "worker.decideRunning", "worker.decideWaitingSeconds", "worker.decideQueueEmpty",
    "worker.decideReasonInFlight", "worker.decideReasonNoWorker", "worker.decideReasonBackoff",
  ]) {
    for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
      assert.ok(Object.hasOwn(dictionary, key), `${locale}: ${key}`);
    }
  }
  const queueRules = [...styleSource.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
    .filter(([, selectors]) => selectors.includes("decide-queue"))
    .map(([, , declarations]) => declarations)
    .join("\n");
  assert.doesNotMatch(queueRules, /#[0-9a-f]{3,8}|rgba?\(/i, "Decide queue CSS must use design tokens");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(ko("worker.decideReasonBackoff"), "실패 후 백오프");
  assert.equal(en("worker.decideReasonBackoff"), "Backoff after failure");
});

test("Worker actions use deferred notices and confirmations and keep request expressions intact", () => {
  assert.match(workerSource, /confirmAction\(\{\s*title: \{ messageKey: "worker\.deleteTitle" \},\s*message: \{ messageKey: "worker\.deleteMessage", messageParams: \{ worker: worker\.name \} \}/);
  assert.match(workerSource, /\bworkerLoadErrorDescriptor\(error, "worker\.statusUnavailable"\)/);
  assert.match(workerSource, /\bworkerTestFailureDescriptor\(result\)/);
  assert.match(workerSource, /messageKey: "worker\.batchTestFailed",\s*messageParams: \{ ok, failed: failed\.length \}/);
  assert.doesNotMatch(workerSource, /\brunAction\(\s*(?:["'`]|t\()|\b(?:message|confirmLabel):\s*t\(/);
  assert.match(workerSource, /apiRequest\("\/api\/workers\/config", \{ method: "PUT", body: \{ workers: nextWorkers \} \}\)/);
  assert.equal([...workerSource.matchAll(/apiRequest\("\/api\/workers\/config\/test",\s*\{\s*method: "POST",\s*body: \{ worker: normalizeWorkerForSave\(source\) \}/g)].length, 2);
  assert.match(workerSource, /apiRequest\(`\/api\/workers\/\$\{encodeURIComponent\(workerName\)\}\/history`\)/);
  const confirmation = { messageKey: "worker.deleteMessage", messageParams: { worker: "원문 {worker}\n原始Worker" } };
  const ko = resolveLocalizedMessage(confirmation, createTranslator("ko-KR"));
  const en = resolveLocalizedMessage(confirmation, createTranslator("en"));
  assert.notEqual(ko, en);
  for (const message of [ko, en]) assert.ok(message.includes(confirmation.messageParams.worker));
});

test("actual Worker normalization yields the same save body after locale switches", () => {
  const normalizerSource = sourceRange("function normalizeWorkerForSave(", "const WORKER_PRESETS =");
  const normalizeWorkerForSave = new Function("TASK_TYPES", `${normalizerSource}\nreturn normalizeWorkerForSave;`)(TASK_TYPES);
  const draft = Object.freeze({ name: " Worker-원문 ", type: "pi", enabled: true, task_types: ["execute"],
    max_running: "2", priority: "5", pi_execute_backend: "sdk", secret_env_keys: ["PI_API_KEY"],
    env: Object.freeze({ PI_MODEL: "provider/raw-model\n原文", PI_PROVIDER: "RAW.Provider", PI_BASE_URL: "https://example.test/a?x={y}", PI_API_KEY: "" }),
  });
  const body = () => ({ workers: [normalizeWorkerForSave(draft)] });
  const before = body();
  assert.notEqual(createTranslator("ko-KR")("worker.editorTitle"), createTranslator("en")("worker.editorTitle"));
  assert.deepEqual(body(), before);
  assert.deepEqual(before, { workers: [{ ...draft, name: "Worker-원문", max_running: 2, priority: 5 }] });
});

test("Worker task evidence stays raw and the editor preserves host-owned controls and preset wiring", () => {
  assert.match(workerSource, /workerModelSearchText\(t, worker\)/);
  assert.match(workerSource, /\{item\.current_task\}/);
  assert.match(workerSource, /\{status\.current_task\}/);
  assert.match(workerSource, /\{row\.description\}/);
  assert.doesNotMatch(workerSource, /\bclampText\(|\bt\(\s*(?:worker\.|row\.|card\.|status\.|item\.|draft\.)/);
  assert.match(workerEditorSource, /availableWorkerPresets\(draft, WORKER_PRESETS\)/);
  assert.match(workerEditorSource, /<option key=\{preset\.id\} value=\{preset\.id\}>\s*\{preset\.label\}/);
  assert.match(workerEditorSource, /\benv:\s*\{\s*\.\.\.preset\.env\s*\}/);
  assert.match(workerEditorSource, /<select defaultValue="" disabled onChange=\{\(event\) => applyPreset\(event\.target\.value\)\}/);
  assert.match(workerEditorSource, /TASK_TYPES\.filter\(\(type\) => !piSdk \|\| type === "execute"\)/);
  assert.match(workerEditorSource, /value=\{draft\.name\}\s+disabled/);
  assert.match(workerEditorSource, /value=\{draft\.type\}\s+disabled/);
  assert.match(workerEditorSource, /value=\{draft\.pi_execute_backend \|\| "cli"\}\s+disabled/);
  assert.match(workerEditorSource, /value=\{draft\.env\?\.\[key\] \?\? ""\}\s+disabled/);
  assert.match(workerEditorSource, /onKeyDown=\{preventComposedEnterSubmit\}/);
});

test("critical Step creation modal renders localized controls and honors its title", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");

  assert.equal(ko("intent.title"), "실행 Step 추가");
  assert.equal(ko("intent.inputFacts"), "입력 Fact");
  assert.equal(ko("intent.description"), "Step 설명");
  assert.equal(ko("intent.worker"), "Worker에 즉시 할당(선택)");
  assert.equal(ko("common.cancel"), "취소");
  assert.equal(ko("intent.save"), "저장");
  assert.equal(en("intent.title"), "Add execution Step");
  assert.match(intentModalSource, /<Modal title=\{title \|\| t\("intent\.title"\)\}/);
  for (const key of ["intent.inputFacts", "intent.description", "intent.worker", "common.cancel", "intent.save"]) {
    assert.ok(intentModalSource.includes(`t("${key}")`), `missing localized modal key: ${key}`);
  }
  assert.doesNotMatch(intentModalSource, /\p{Script=Han}/u);
});


test("Audit and Dashboard dictionaries switch locale with named interpolation", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");

  assert.equal(ko("audit.title"), "감사 로그");
  assert.equal(en("audit.title"), "Audit log");
  assert.equal(ko("audit.entryCount", { count: 3 }), "3개");
  assert.equal(en("audit.entryCount", { count: 3 }), "Entries: 3");
  assert.equal(ko("dashboard.projectUpdatedAt", { id: "project-raw", time: "TIME" }), "project-raw · 업데이트 TIME");
  assert.equal(en("dashboard.projectUpdatedAt", { id: "project-raw", time: "TIME" }), "project-raw · Updated TIME");
});

test("Dashboard runtime enum labels switch locale and unknown wire values remain raw", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");

  assert.equal(projectStatusLabel(ko, "active"), "활성");
  assert.equal(workerStatusLabel(en, "busy"), "Busy");
  assert.equal(severityLabel(ko, "future_wire_value", { development: false }), "future_wire_value");
});

test("Audit evidence model preserves multiline and long raw fields with a wrapping row contract", () => {
  const targetId = `target-line-one\n${"x".repeat(180)}`;
  const entry = {
    summary: "summary line one\nsummary line two",
    detail: `detail line one\n${"detail-token".repeat(30)}`,
    actor: "raw-actor\nsecond-line",
    target_type: "vulnerability",
    target_id: targetId,
  };

  const expected = {
    summary: entry.summary,
    detail: entry.detail,
    actor: entry.actor,
    target: `vulnerability:${targetId}`,
  };
  for (const locale of ["ko-KR", "en"]) {
    assert.deepEqual(auditRowModel(entry, createTranslator(locale)("audit.notAvailable")), expected);
  }
  assert.equal(auditRowModel({ target_id: targetId }).target, targetId);
  assert.equal(auditRowModel({ actor: "" }, "not available").actor, "");
  assert.match(auditSource, /\bauditRowModel\(entry,/);
  assert.doesNotMatch(auditSource, /\bclampText\s*\(/);
  assert.equal(auditSource.match(/className="[^"]*audit-evidence-text[^"]*"/g)?.length, 4);
  assert.match(auditSource, /className="vuln-table-card audit-card" tabIndex=\{0\} aria-label=\{t\("audit\.recordsTitle"\)\}/);
  assert.match(auditSource, /const hasEntries = !loading && entries\.length > 0;/);
  assert.match(auditSource, /\{hasEntries && \(\s*<div className="audit-head">/);
  assert.match(auditSource, /className=\{cn\("audit-body", hasEntries && "audit-body-populated"\)\}/);
  assert.match(
    styleSource,
    /\.audit-evidence-text\s*\{[^}]*white-space:\s*pre-wrap;[^}]*overflow-wrap:\s*anywhere;[^}]*\}/s,
  );
  assert.match(styleSource, /\.audit-card\s*\{[^}]*overflow-x:\s*auto;[^}]*\}/s);
  const gridMinWidth = Number(
    styleSource.match(/\.audit-head,\s*\.audit-body-populated\s*\{[^}]*min-width:\s*(\d+)px;/s)?.[1],
  );
  assert.ok(gridMinWidth > 390, `populated audit grid must scroll at narrow content widths: ${gridMinWidth}`);
  assert.doesNotMatch(styleSource, /\.audit-head,\s*\.audit-body\s*\{[^}]*min-width:/s);
  assert.doesNotMatch(
    styleSource,
    /\.audit-head span:nth-child\(5\)[^{]*\{[^}]*display:\s*none|\.audit-row \.audit-actor[^{]*\{[^}]*display:\s*none/s,
  );
  for (const selector of [".audit-summary-cell strong", ".audit-summary-cell span", ".audit-row code"]) {
    const start = styleSource.indexOf(`${selector} {`);
    assert.notEqual(start, -1, `missing audit evidence selector: ${selector}`);
    const block = styleSource.slice(start, styleSource.indexOf("}", start));
    assert.doesNotMatch(block, /overflow:\s*hidden|text-overflow:\s*ellipsis|white-space:\s*nowrap/);
  }
});

test("page load descriptors resolve after a locale switch and preserve raw server uncertainty", () => {
  assert.match(
    auditSource,
    /setToast\(\s*pageLoadErrorDescriptor\(\s*error,\s*"audit\.loadFailed"\s*\)\s*\)/,
  );
  assert.match(
    dashboardSource,
    /setToast\(\s*pageLoadErrorDescriptor\(\s*error,\s*"dashboard\.loadFailed"\s*\)\s*\)/,
  );
  assert.doesNotMatch(`${auditSource}\n${dashboardSource}`, /pageLoadErrorDescriptor\(\s*error,\s*t\(/);
  const auditFailure = pageLoadErrorDescriptor({}, "audit.loadFailed");
  let currentTranslator = createTranslator("ko-KR");
  assert.equal(resolveLocalizedMessage(auditFailure, currentTranslator), "감사 로그를 불러오지 못했습니다");
  currentTranslator = createTranslator("en");
  assert.equal(resolveLocalizedMessage(auditFailure, currentTranslator), "Failed to load the audit log");

  const dashboardFailure = pageLoadErrorDescriptor({}, "dashboard.loadFailed");
  assert.equal(resolveLocalizedMessage(dashboardFailure, currentTranslator), "Failed to load dashboard data");

  const rawFailure = pageLoadErrorDescriptor(
    { message: "raw server message", uncertain: true },
    "dashboard.loadFailed",
  );
  assert.equal(resolveLocalizedMessage(rawFailure, createTranslator("ko-KR")), "raw server message");
  assert.equal(rawFailure.uncertain, true);
});

test("Audit and Dashboard source ranges have complete literal keys and no Han UI literals", () => {
  const source = localizedRanges.join("\n");
  const keys = [...source.matchAll(/["']((?:audit|dashboard|common|projectStatus|workerStatus|review)\.[A-Za-z0-9_.]+)["']/g)]
    .map((match) => match[1]);

  assert.ok(keys.length > 0);
  for (const descriptorKey of ["audit.loadFailed", "dashboard.loadFailed"]) {
    assert.ok(keys.includes(descriptorKey), `missing page descriptor key: ${descriptorKey}`);
  }
  for (const key of keys) {
    assert.ok(Object.hasOwn(DICTIONARIES.en, key), `missing English key: ${key}`);
    assert.ok(Object.hasOwn(DICTIONARIES["ko-KR"], key), `missing Korean key: ${key}`);
  }
  assert.doesNotMatch(source, /\p{Script=Han}/u);
});

test("Projects dictionaries switch at runtime with named, count-neutral interpolation", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const rawTitle = "원문 프로젝트 https://example.test/a/b?x=1";

  assert.equal(ko("projects.title"), "프로젝트");
  assert.equal(en("projects.title"), "Projects");
  assert.equal(ko("projects.activeCount", { count: 3 }), "활성 3개");
  assert.equal(en("projects.activeCount", { count: 1 }), "Active: 1");
  assert.equal(en("projects.activeCount", { count: 9 }), "Active: 9");
  assert.equal(
    en("projects.deleteMessage", { title: rawTitle }),
    `Delete project “${rawTitle}”? This action cannot be undone.`,
  );
});

test("project list runtime statuses localize while unknown wire values remain raw", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");

  assert.equal(projectStatusLabel(ko, "active"), "활성");
  assert.equal(goalStatusLabel(en, "blocked"), "Blocked");
  assert.equal(projectStatusLabel(ko, "future_project_state", { development: false }), "future_project_state");
  assert.equal(goalStatusLabel(en, "future_goal_state", { development: false }), "future_goal_state");
});

test("project and campaign evidence models preserve raw identity without pretranslation or clamping", () => {
  const longToken = `https://example.test/${"경로".repeat(100)}?evidence=${"x".repeat(240)}`;
  const project = {
    id: `project-id\n${longToken}`,
    title: `원문 제목\n${longToken}`,
    origin: "원문 시작점",
    goal: "원문 목표",
    decide: { worker: `provider/모델/${longToken}`, trigger: "원문 트리거\n두 번째 줄" },
  };
  const campaign = { lead: `원문 캠페인 서사\n${longToken}`, evidence: "원문 증거" };

  const projectBefore = structuredClone(project);
  const campaignBefore = structuredClone(campaign);
  const projectModel = projectCardEvidenceModel(project);
  const campaignModel = projectCampaignEvidenceModel(campaign);
  assert.strictEqual(projectModel.title, project.title);
  assert.strictEqual(projectModel.id, project.id);
  assert.strictEqual(projectModel.worker, project.decide.worker);
  assert.strictEqual(projectModel.trigger, project.decide.trigger);
  assert.strictEqual(campaignModel.lead, campaign.lead);
  assert.deepEqual(project, projectBefore);
  assert.deepEqual(campaign, campaignBefore);
  assert.match(projectsSource, /if \(isCurrentRequest\(\)\) \{\s*projectsRef\.current = nextProjects;\s*listConfirmationSequence\.current = confirmationAtIssue;\s*setProjects\(nextProjects\);/);
  assert.match(projectsSource, /const evidence = projectCardEvidenceModel\(project\);/);
  assert.match(projectsSource, /<strong>\{evidence\.title\}<\/strong>/);
  assert.match(projectsSource, /id: evidence\.id,/);
  assert.match(projectsSource, /<span>\{evidence\.worker\}<\/span>/);
  assert.match(projectsSource, /<span>\{evidence\.trigger\}<\/span>/);
  assert.match(projectsSource, /const evidence = projectCampaignEvidenceModel\(campaign\);/);
  assert.match(projectsSource, /title=\{evidence\.lead\}>\s*\{evidence\.lead\}/);
  assert.doesNotMatch(projectsSource, /\bclampText\s*\(/);
});

test("project async and confirmation descriptors resolve with the current locale", () => {
  assert.match(
    projectsSource,
    /setToast\(pageLoadErrorDescriptor\(error, "projects\.loadFailed"\)\)/,
  );
  assert.match(projectsSource, /title: \{ messageKey: "projects\.deleteTitle" \}/);
  assert.match(projectsSource, /messageKey: "projects\.deleteMessage", messageParams: \{ title: project\.title \}/);
  assert.match(projectsSource, /runAction\(\{ messageKey: "projects\.reopened" \},/);
  assert.match(projectsSource, /defaultValue=\{PROJECT_REOPEN_DESCRIPTION_SEED\}/);
  assert.match(projectsSource, /cancelLabel=\{t\("common\.cancel"\)\}/);
  assert.match(projectsSource, /buildProjectReopenRequest\(currentProject\.id, description\)/);
  assert.equal(appSource.match(/cancelLabel=\{t\("common\.cancel"\)\}/g)?.length, 1);
  assert.match(textActionModalSource, /resolvedCancelLabel = cancelLabel \|\| t\("common\.cancel"\)/);
  assert.match(textActionModalSource, /resolvedSubmitLabel = submitLabel \|\| t\("intent\.save"\)/);
  assert.match(textActionModalSource, /\{resolvedCancelLabel\}/);
  assert.match(textActionModalSource, /\{resolvedSubmitLabel\}/);
  assert.doesNotMatch(textActionModalSource, /保存|取消/);
  assert.match(textActionModalSource, /createTextActionDraftController\(defaultValue\)/);
  assert.match(textActionModalSource, /onSubmit\(prepared\.text, prepared\.submission\.key\)/);
  assert.doesNotMatch(projectsSource, /defaultValue=\{t\(/);
  assert.doesNotMatch(projectsSource, /pageLoadErrorDescriptor\(\s*error,\s*t\(/);
  for (const field of ["title", "message", "confirmLabel"]) {
    assert.match(
      appSource,
      new RegExp(`${field}=\\{resolveLocalizedMessage\\(confirmState\\.options\\.${field}, t\\)\\}`),
    );
  }
  assert.match(appSource, /typeof label === "string" \? \{ message: label \} : label/);

  const loadFailure = pageLoadErrorDescriptor({}, "projects.loadFailed");
  const deleteConfirmation = {
    messageKey: "projects.deleteMessage",
    messageParams: { title: "원문 제목" },
  };
  const reopenSuccess = { messageKey: "projects.reopened" };
  let currentTranslator = createTranslator("ko-KR");
  assert.equal(resolveLocalizedMessage(loadFailure, currentTranslator), "프로젝트를 불러오지 못했습니다");
  assert.match(resolveLocalizedMessage(deleteConfirmation, currentTranslator), /원문 제목/);
  assert.equal(resolveLocalizedMessage(reopenSuccess, currentTranslator), "프로젝트를 다시 열었습니다");
  currentTranslator = createTranslator("en");
  assert.equal(resolveLocalizedMessage(loadFailure, currentTranslator), "Failed to load projects");
  assert.equal(resolveLocalizedMessage(reopenSuccess, currentTranslator), "Project reopened");
  assert.equal(
    resolveLocalizedMessage(deleteConfirmation, currentTranslator),
    "Delete project “원문 제목”? This action cannot be undone.",
  );

  const rawFailure = pageLoadErrorDescriptor(
    { message: "서버 원문 메시지", uncertain: true },
    "projects.loadFailed",
  );
  assert.equal(resolveLocalizedMessage(rawFailure, currentTranslator), "서버 원문 메시지");
  assert.equal(rawFailure.uncertain, true);
});

test("ProjectsPage, ProjectCard, and ProjectCampaignPreview use literal dictionary keys and no Han UI literals", () => {
  const literalCallKeys = [...projectsSource.matchAll(/\bt\(\s*["']([^"']+)["']/g)]
    .map((match) => match[1]);
  const descriptorKeys = [...projectsSource.matchAll(/messageKey:\s*["']([^"']+)["']/g)]
    .map((match) => match[1]);
  const literalReferencedKeys = [...projectsSource.matchAll(/["']([A-Za-z][A-Za-z0-9_.]*\.[A-Za-z0-9_.]+)["']/g)]
    .map((match) => match[1])
    .filter((key) => Object.hasOwn(DICTIONARIES.en, key) || Object.hasOwn(DICTIONARIES["ko-KR"], key));
  const actionKeys = [
    projectListActionBlockReason({}, "reopen", true),
    projectListActionBlockReason({ working_step_count: 1 }, "delete", false),
  ].map((reason) => reason.messageKey);
  const keys = [...new Set([...literalCallKeys, ...descriptorKeys, ...literalReferencedKeys, ...actionKeys])];
  const requiredDescriptorKeys = [
    "projects.loadFailed",
    "projects.deleteTitle",
    "projects.deleteMessage",
    "projects.deleteConfirm",
    "projects.deleted",
    "projects.reopened",
    "projects.listRefreshPending",
    "projects.deleteWorkingStep",
  ];

  assert.ok(keys.length > 0);
  assert.equal(literalCallKeys.length, projectsSource.match(/\bt\(/g)?.length, "every t() key must be a literal");
  for (const key of requiredDescriptorKeys) {
    assert.ok(keys.includes(key), `missing project descriptor key: ${key}`);
  }
  for (const key of keys) {
    assert.ok(Object.hasOwn(DICTIONARIES.en, key), `missing English key: ${key}`);
    assert.ok(Object.hasOwn(DICTIONARIES["ko-KR"], key), `missing Korean key: ${key}`);
  }
  assert.doesNotMatch(projectsSource, /\p{Script=Han}/u);
});

test("project list raw evidence wraps without a visual clamp at narrow widths", () => {
  for (const selector of [
    ".project-dashboard-page .project-title-row strong",
    ".project-dashboard-page .project-sub",
    ".project-briefing-lead",
    ".project-decide-strip span",
  ]) {
    const start = styleSource.indexOf(`${selector} {`);
    assert.notEqual(start, -1, `missing project evidence selector: ${selector}`);
    const block = styleSource.slice(start, styleSource.indexOf("}", start));
    assert.match(block, /white-space:\s*pre-wrap;/);
    assert.match(block, /overflow-wrap:\s*anywhere;/);
    assert.doesNotMatch(block, /overflow:\s*hidden|text-overflow:\s*ellipsis|-webkit-line-clamp/);
  }
  assert.doesNotMatch(styleSource, /\.project-briefing-lead\s*\{[^}]*-webkit-line-clamp/s);
  assert.match(
    styleSource,
    /@media \(max-width: 760px\) \{\s*\.project-summary-grid,\s*\.project-grid \{\s*grid-template-columns: 1fr;/,
  );
});
