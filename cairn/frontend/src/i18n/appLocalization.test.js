import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { createTranslator, DICTIONARIES, resolveLocalizedMessage } from "./core.js";
import {
  auditRowModel,
  pageLoadErrorDescriptor,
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
const localizedRanges = [
  auditSource,
  dashboardSource,
  sourceRange("function VulnerabilityTrend(", "function VulnerabilityItem("),
];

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
