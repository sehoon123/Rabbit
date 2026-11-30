import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { createTranslator, DICTIONARIES, resolveLocalizedMessage } from "./core.js";
import {
  auditRowModel,
  goalStatusLabel,
  pageLoadErrorDescriptor,
  projectCampaignEvidenceModel,
  projectCardEvidenceModel,
  projectStatusLabel,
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
const intentModalSource = sourceRange("function IntentModal(", "function TextActionModal(");
const textActionModalSource = sourceRange("function TextActionModal(", "function VulnerabilitiesPage(");
const localizedRanges = [
  auditSource,
  dashboardSource,
  sourceRange("function VulnerabilityTrend(", "function VulnerabilityItem("),
];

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

  assert.equal(projectStatusLabel(ko, "active"), "진행 중");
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
  assert.equal(ko("projects.activeCount", { count: 3 }), "진행 중 3개");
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

  assert.equal(projectStatusLabel(ko, "active"), "진행 중");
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
  assert.match(projectsSource, /if \(isCurrentRequest\(\)\) setProjects\(nextProjects\);/);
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
  assert.match(projectsSource, /buildProjectReopenRequest\(project\.id, description\)/);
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
  const keys = [...new Set([...literalCallKeys, ...descriptorKeys, ...literalReferencedKeys])];
  const requiredDescriptorKeys = [
    "projects.loadFailed",
    "projects.deleteTitle",
    "projects.deleteMessage",
    "projects.deleteConfirm",
    "projects.deleted",
    "projects.reopened",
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
