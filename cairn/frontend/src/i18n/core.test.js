import assert from "node:assert/strict";
import test from "node:test";

import {
  DEFAULT_LOCALE,
  DISPLAY_TIME_ZONE,
  KOREAN_FALLBACK_ALLOWLIST,
  LOCALE_STORAGE_KEY,
  applyLocale,
  createTranslator,
  dictionaryParity,
  formatDateKey,
  formatDateTime,
  formatRelative,
  readStoredLocale,
  setRuntimeLocale,
} from "./core.js";

test("Korean is the default with English lookup, fallback, and named interpolation", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(DEFAULT_LOCALE, "ko-KR");
  assert.equal(DISPLAY_TIME_ZONE, "Asia/Seoul");
  assert.equal(ko("severity.critical"), "치명적");
  assert.equal(en("severity.critical"), "Critical");
  assert.equal(ko("locale.englishName"), "English");
  assert.equal(ko("common.retryAfterSeconds", { count: 3 }), "3초 후 다시 시도");
  assert.equal(ko("common.retryAfterSeconds"), "{count}초 후 다시 시도");
});

test("missing-key warnings are development-only, deduplicated, and explicit fallbacks are allowed", () => {
  const warnings = [];
  const t = createTranslator("ko-KR", { development: true, warn: (...args) => warnings.push(args) });
  assert.equal(t("missing.example"), "missing.example");
  assert.equal(t("missing.example"), "missing.example");
  assert.equal(t("locale.englishName"), "English");
  assert.deepEqual(warnings, [["[i18n] missing key:", "ko-KR", "missing.example"]]);
});

test("dictionary parity permits only the reviewed Korean fallback allowlist", () => {
  const parity = dictionaryParity();
  assert.deepEqual(parity.missingKorean.sort(), [...KOREAN_FALLBACK_ALLOWLIST].sort());
  assert.deepEqual(parity.extraKorean, []);
});

test("locale validation, persistence, and document lang application are DOM-free", () => {
  const values = new Map([[LOCALE_STORAGE_KEY, "en"]]);
  const storage = {
    getItem: (key) => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
  };
  const attributes = new Map();
  const documentElement = { setAttribute: (key, value) => attributes.set(key, value) };

  assert.equal(readStoredLocale(storage), "en");
  assert.equal(applyLocale("en", { storage, documentElement }), "en");
  assert.equal(values.get(LOCALE_STORAGE_KEY), "en");
  assert.equal(attributes.get("lang"), "en");
  assert.equal(applyLocale("unsupported", { storage, documentElement }), "ko-KR");
  assert.equal(values.get(LOCALE_STORAGE_KEY), "ko-KR");
  assert.equal(attributes.get("lang"), "ko-KR");
  assert.equal(readStoredLocale({ getItem: () => { throw new Error("blocked"); } }), "ko-KR");
});

test("date presentation uses Seoul across UTC midnight without changing the input", () => {
  const instant = "2024-01-01T15:30:00.000Z";
  assert.equal(formatDateKey(instant), "2024-01-02");
  assert.match(formatDateTime(instant, "ko-KR"), /2024.*01.*02/);
  assert.match(formatDateTime(instant, "en"), /01.*02.*2024/);
  assert.equal(instant, "2024-01-01T15:30:00.000Z");
});

test("relative presentation covers seconds, minutes, hours, and days in both locales", () => {
  for (const [seconds, koUnit, enUnit] of [
    [12, "초", "seconds"],
    [120, "분", "minutes"],
    [7200, "시간", "hours"],
    [172800, "일", "days"],
  ]) {
    assert.match(formatRelative(seconds, "ko-KR"), new RegExp(koUnit));
    assert.match(formatRelative(seconds, "en"), new RegExp(enUnit));
  }
  setRuntimeLocale("ko-KR");
});
