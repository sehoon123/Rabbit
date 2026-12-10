import assert from "node:assert/strict";
import test from "node:test";

import { DICTIONARIES, createTranslator, resolveLocalizedMessage } from "./i18n/core.js";
import {
  TASK_TYPES,
  commonAriaLabels,
  confidenceLabel,
  factKindMeta,
  goalStatusMeta,
  groupNotificationsByDate,
  healthLabel,
  preventComposedEnterSubmit,
  projectStatusLabel,
  severityLabel,
  shouldOpenVulnerabilityFromKey,
  testResultMeta,

  testResultLabel,
  workerStatusLabel,
} from "./utils.js";

test("runtime labels switch locale while stable enum values stay unchanged", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const originalTaskTypes = [...TASK_TYPES];
  assert.equal(severityLabel(ko, "critical"), "치명적");
  assert.equal(severityLabel(en, "critical"), "Critical");
  assert.equal(projectStatusLabel(ko, "active"), "활성");
  assert.equal(workerStatusLabel(en, "offline"), "Offline");
  assert.deepEqual(TASK_TYPES, originalTaskTypes);
  assert.deepEqual(TASK_TYPES, ["decide", "execute"]);
});

test("fact kinds and test results remain epistemically distinct in Korean", () => {
  const ko = createTranslator("ko-KR");
  assert.deepEqual(factKindMeta(ko, "observation"), { label: "관측", tone: "info" });
  assert.deepEqual(factKindMeta(ko, "inference"), { label: "해석", tone: "warning" });
  assert.deepEqual(factKindMeta(ko, "negative_result"), { label: "음성결과", tone: "muted" });
  assert.deepEqual(factKindMeta(ko, "execution_error"), { label: "실행오류", tone: "danger" });
  assert.deepEqual(testResultMeta(ko, "supported"), { label: "지지됨", tone: "success" });
  assert.deepEqual(testResultMeta(ko, "not_observed"), { label: "관측되지 않음", tone: "muted" });
  assert.deepEqual(testResultMeta(ko, "inconclusive"), { label: "미확정", tone: "warning" });
  assert.deepEqual(testResultMeta(ko, "execution_error"), { label: "실행 오류", tone: "danger" });
  assert.notEqual(testResultMeta(ko, "not_observed").label, "실패");
  assert.notEqual(testResultMeta(ko, "inconclusive").label, "실패");

test("partial verification is labeled as inconclusive without changing its wire value", () => {
  const fact = { test_result: "inconclusive" };
  assert.equal(testResultLabel(createTranslator("ko-KR"), fact.test_result), "미확정");
  assert.equal(testResultLabel(createTranslator("en"), fact.test_result), "Inconclusive");
  assert.equal(fact.test_result, "inconclusive");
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

test("only schema-known trace enums are labeled and future values stay raw", async () => {
  const { traceKindLabel, tracePhaseLabel, traceStatusLabel, traceToolStatusLabel } = await import("./utils.js");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const sets = [
    [traceKindLabel, ["decide", "execute"]],
    [tracePhaseLabel, ["decide", "execute"]],
    [traceStatusLabel, ["claimed", "running", "succeeded", "failed", "rejected", "cancelled", "expired", "uncertain"]],
    [traceToolStatusLabel, ["completed", "interrupted"]],
  ];
  for (const [label, values] of sets) {
    for (const value of values) {
      const key = label((key) => key, value);
      for (const dictionary of Object.values(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, key), key);
    }
    for (const value of ["future-value", "__proto__"]) {
      assert.equal(label(ko, value), value);
      assert.equal(label(en, value), value);
    }
  }
  assert.equal(traceKindLabel(ko, "decide"), "Decide");
  assert.equal(traceKindLabel(en, "execute"), "Execute");
  assert.equal(tracePhaseLabel(ko, "execute"), "Execute");
  assert.equal(tracePhaseLabel(en, "execute"), "Execute");
  assert.equal(traceStatusLabel(ko, "succeeded"), "성공");
  assert.equal(traceStatusLabel(en, "succeeded"), "Succeeded");
  assert.equal(traceToolStatusLabel(ko, "interrupted"), "중단됨");
  assert.equal(traceToolStatusLabel(en, "interrupted"), "Interrupted");
  assert.equal(traceToolStatusLabel(ko, "completed", true), "오류");
  assert.equal(traceToolStatusLabel(en, "completed", true), "Error");
  assert.equal(traceToolStatusLabel(en, "future-tool-status", true), "future-tool-status");
});

test("trace fallback descriptors follow the render locale and keep the raw server error first", async () => {
  const { traceLoadErrorDescriptor } = await import("./utils.js");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  for (const key of ["trace.listLoadFailed", "trace.documentLoadFailed"]) {
    const descriptor = traceLoadErrorDescriptor({}, key);
    assert.equal(descriptor.messageKey, key);
    assert.notEqual(resolveLocalizedMessage(descriptor, ko), resolveLocalizedMessage(descriptor, en));
  }
  const message = "원문\nhttps://example.test/a?raw={count}\n原始错误";
  const raw = traceLoadErrorDescriptor({ message, messageKey: "api.incompleteUncertain" }, "trace.documentLoadFailed");
  assert.equal(resolveLocalizedMessage(raw, ko), message);
  assert.equal(resolveLocalizedMessage(raw, en), message);
  const client = traceLoadErrorDescriptor({ messageKey: "api.incompleteUncertain", uncertain: true }, "trace.documentLoadFailed");
  assert.equal(client.messageKey, "api.incompleteUncertain");
  assert.equal(client.uncertain, true);
});

test("known vulnerability review labels switch locale and unknown statuses stay raw", async () => {
  const { reviewStatusLabel } = await import("./utils.js");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(reviewStatusLabel(ko, "confirmed"), "확인됨");
  assert.equal(reviewStatusLabel(en, "confirmed"), "Confirmed");
  assert.equal(reviewStatusLabel(ko, "ignored"), "무시됨");
  assert.equal(reviewStatusLabel(en, "ignored"), "Ignored");
  assert.equal(severityLabel(ko, "critical"), "치명적");
  assert.equal(severityLabel(en, "critical"), "Critical");
  for (const t of [ko, en]) {
    assert.equal(reviewStatusLabel(t, "future-review"), "future-review");
    assert.equal(reviewStatusLabel(t, "__proto__"), "__proto__");
    assert.equal(severityLabel(t, "future-severity"), "future-severity");
  }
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

test("form keydown prevents only composed Enter, including React native events", () => {
  for (const [description, event, expected] of [
    ["direct composition", { key: "Enter", isComposing: true }, 1],
    ["native composition", { key: "Enter", nativeEvent: { isComposing: true } }, 1],
    ["both composition flags", { key: "Enter", isComposing: true, nativeEvent: { isComposing: true } }, 1],
    ["ordinary Enter", { key: "Enter", isComposing: false, nativeEvent: { isComposing: false } }, 0],
    ["ordinary textarea newline", { key: "Enter", target: { tagName: "TEXTAREA" } }, 0],
    ["composed Space", { key: " ", isComposing: true }, 0],
    ["another composition key", { key: "a", nativeEvent: { isComposing: true } }, 0],
  ]) {
    let prevented = 0;
    preventComposedEnterSubmit({ ...event, preventDefault: () => { prevented += 1; } });
    assert.equal(prevented, expected, description);
  }
});

test("composed Enter is ignored while ordinary Enter and Space open a row", () => {
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter", isComposing: true }), false);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter", nativeEvent: { isComposing: true } }), false);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Enter" }), true);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: " " }), true);
  assert.equal(shouldOpenVulnerabilityFromKey({ key: "Escape" }), false);
});
