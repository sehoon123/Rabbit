import assert from "node:assert/strict";
import test from "node:test";

import { createTranslator } from "./i18n/core.js";
import {
  TASK_TYPES,
  commonAriaLabels,
  confidenceLabel,
  goalStatusMeta,
  groupNotificationsByDate,
  healthLabel,
  projectStatusLabel,
  severityLabel,
  shouldOpenVulnerabilityFromKey,
  workerStatusLabel,
} from "./utils.js";

test("runtime labels switch locale while stable enum values stay unchanged", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const originalTaskTypes = [...TASK_TYPES];
  assert.equal(severityLabel(ko, "critical"), "치명적");
  assert.equal(severityLabel(en, "critical"), "Critical");
  assert.equal(projectStatusLabel(ko, "active"), "진행 중");
  assert.equal(workerStatusLabel(en, "offline"), "Offline");
  assert.deepEqual(TASK_TYPES, originalTaskTypes);
  assert.deepEqual(TASK_TYPES, ["decide", "execute"]);
});

test("wire confidence and health values receive bilingual labels without mutation", () => {
  const campaign = { findings: [{ confidence: "tentative" }] };
  const settingsHealth = { summary: { status: "ok" } };
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(confidenceLabel(ko, campaign.findings[0].confidence), "잠정적");
  assert.equal(confidenceLabel(en, campaign.findings[0].confidence), "Tentative");
  assert.equal(healthLabel(ko, settingsHealth.summary.status), "정상");
  assert.equal(healthLabel(en, settingsHealth.summary.status), "Normal");
  assert.equal(campaign.findings[0].confidence, "tentative");
  assert.equal(settingsHealth.summary.status, "ok");
});

test("unknown enum labels remain raw and warn once in development", () => {
  const warnings = [];
  const t = createTranslator("ko-KR");
  const options = { development: true, warn: (...args) => warnings.push(args) };
  assert.equal(severityLabel(t, "future_level", options), "future_level");
  assert.equal(severityLabel(t, "future_level", options), "future_level");
  assert.deepEqual(warnings, [["[i18n] unknown enum:", "severity", "future_level"]]);
});

test("enum and metadata lookup reject inherited property names", () => {
  const t = createTranslator("en");
  for (const value of ["constructor", "toString", "__proto__"]) {
    assert.equal(severityLabel(t, value, { development: false }), value);
    assert.deepEqual(goalStatusMeta(t, value), { label: value, tone: "muted" });
  }
});

test("notifications group by Seoul calendar date instead of source UTC date", () => {
  const items = [
    { id: 1, created_at: "2024-01-01T14:59:59Z" },
    { id: 2, created_at: "2024-01-01T15:00:00Z" },
    { id: 3, created_at: "2024-01-01T16:00:00Z" },
  ];
  assert.deepEqual(groupNotificationsByDate(items), [
    ["2024-01-01", [items[0]]],
    ["2024-01-02", [items[1], items[2]]],
  ]);
});

test("accessible close names are translated", () => {
  assert.deepEqual(commonAriaLabels(createTranslator("ko-KR")), {
    closeModal: "대화 상자 닫기",
    closeToast: "알림 닫기",
    clearSearch: "검색어 지우기",
  });
});

test("composed Enter is ignored while ordinary Enter and Space open a row", () => {
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter", isComposing: true }), false);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter", nativeEvent: { isComposing: true } }), false);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter" }), true);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: " " }), true);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Escape" }), false);
});
