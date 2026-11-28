import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { createTranslator, DICTIONARIES } from "./core.js";
import { projectStatusLabel, severityLabel, workerStatusLabel } from "../utils.js";

const appSource = readFileSync(new URL("../App.jsx", import.meta.url), "utf8");

function sourceRange(start, end) {
  const startIndex = appSource.indexOf(start);
  const endIndex = appSource.indexOf(end, startIndex + start.length);
  assert.notEqual(startIndex, -1, `missing source range start: ${start}`);
  assert.notEqual(endIndex, -1, `missing source range end: ${end}`);
  return appSource.slice(startIndex, endIndex);
}

const localizedRanges = [
  sourceRange("function AuditPage(", "function AuthPage("),
  sourceRange("function DashboardPage(", "function ProjectsPage("),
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

test("Audit and Dashboard source ranges have complete keys and no Han UI literals", () => {
  const source = localizedRanges.join("\n");
  const keys = [...source.matchAll(/\bt\("((?:audit|dashboard|common|projectStatus|workerStatus|review)\.[^"]+)"/g)]
    .map((match) => match[1]);

  assert.ok(keys.length > 0);
  for (const key of keys) {
    assert.ok(Object.hasOwn(DICTIONARIES.en, key), `missing English key: ${key}`);
    assert.ok(Object.hasOwn(DICTIONARIES["ko-KR"], key), `missing Korean key: ${key}`);
  }
  assert.doesNotMatch(source, /\p{Script=Han}/u);
});
