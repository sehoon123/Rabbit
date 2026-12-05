import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import test from "node:test";

import { LIFECYCLE_BLOCKER_MESSAGE_KEYS, lifecycleProgressMeta } from "../projectLifecycle.js";
import {
  confidenceLabel,
  goalStatusLabel,
  healthLabel,
  notificationLevelLabel,
  outcomeLabel,
  projectStatusLabel,
  severityLabel,
  sourceLabel,
  stepStatusLabel,
  workerStatusLabel,
} from "../utils.js";
import { batchWorkerTestSuccessMessage, workerTestSuccessMessage } from "../workerPresets.js";
import {
  DEFAULT_LOCALE,
  DICTIONARIES,
  DISPLAY_TIME_ZONE,
  KOREAN_FALLBACK_ALLOWLIST,
  LOCALE_STORAGE_KEY,
  applyLocale,
  createLocaleSideEffectController,
  createTranslator,
  dictionaryParity,
  errorMessageDescriptor,
  formatDateKey,
  formatDateTime,
  formatRelative,
  formatTimeOfDay,
  getBrowserStorage,
  offsetDateKey,
  readStoredLocale,
  resolveLocalizedMessage,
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
  assert.equal(en("common.retryAfterSeconds", { count: 1 }), "Retry in 1 sec");
  assert.equal(
    en("auth.failureCount", { count: 1 }),
    "Failed attempts recorded by this browser: 1. The server rate-limits each account over a 15-minute window.",
  );
});

test("dictionary lookup rejects inherited property names", () => {
  const t = createTranslator("en");
  for (const key of ["constructor", "toString", "__proto__"]) {
    assert.equal(t(key), key);
  }
});

test("missing warning history can remain provider-scoped across locale switches", () => {
  const warnings = [];
  const warningHistory = new Set();
  const options = { development: true, warn: (...args) => warnings.push(args), warningHistory };
  const koBefore = createTranslator("ko-KR", options);
  const en = createTranslator("en", options);
  const koAfter = createTranslator("ko-KR", options);
  assert.equal(koBefore("missing.example"), "missing.example");
  assert.equal(en("missing.example"), "missing.example");
  assert.equal(koAfter("missing.example"), "missing.example");
  assert.equal(koAfter("locale.englishName"), "English");
  assert.deepEqual(warnings, [
    ["[i18n] missing key:", "ko-KR", "missing.example"],
    ["[i18n] missing key:", "en", "missing.example"],
  ]);
});

test("dictionary parity permits only the reviewed Korean fallback allowlist", () => {
  const parity = dictionaryParity();
  assert.deepEqual(parity.missingKorean, ["locale.englishName"]);
  assert.deepEqual(KOREAN_FALLBACK_ALLOWLIST, parity.missingKorean);
  assert.deepEqual(parity.extraKorean, []);
});

test("all dictionary values are non-empty strings", () => {
  for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
    for (const [key, value] of Object.entries(dictionary)) {
      assert.ok(typeof value === "string" && value.trim().length > 0, `${locale}: ${key}`);
    }
  }
});

test("shared dictionary keys use the same set of named placeholders", () => {
  const namedPlaceholders = (text) => new Set(
    Array.from(text.matchAll(/\{([A-Za-z][A-Za-z0-9_]*)\}/g), ([, name]) => name),
  );
  const { en, "ko-KR": ko } = DICTIONARIES;
  for (const [key, english] of Object.entries(en)) {
    if (Object.hasOwn(ko, key)) {
      assert.deepEqual(namedPlaceholders(ko[key]), namedPlaceholders(english), key);
    }
  }
});

test("closed runtime labels and descriptor selections have keys in both dictionaries", () => {
  const runtimeLabels = [
    [severityLabel, ["critical", "high", "medium", "low"]],
    [projectStatusLabel, ["active", "stopped", "completed"]],
    [goalStatusLabel, ["achieved", "in_progress", "blocked", "completed", "active"]],
    [stepStatusLabel, ["pending", "in_progress", "completed", "failed", "abandoned", "concluded", "unclaimed"]],
    [workerStatusLabel, ["idle", "busy", "offline", "disabled"]],
    [confidenceLabel, ["confirmed", "supported", "tentative", "unverified"]],
    [sourceLabel, ["vulnerability", "fact", "hint"]],
    [healthLabel, ["error", "warning", "normal", "ok"]],
    [outcomeLabel, ["success", "failed", "rejected", "released"]],
    [notificationLevelLabel, ["info", "success", "warning", "danger"]],
  ];
  const lifecycleStates = ["ready", "running", "attention_required", "stopped", "completed"];
  const sdk = { type: "pi", pi_execute_backend: "sdk" };
  const cli = { type: "pi", pi_execute_backend: "cli" };
  const keyOnly = (key) => key;
  const keys = [
    ...runtimeLabels.flatMap(([label, values]) => values.map((value) => label(keyOnly, value))),
    ...lifecycleStates.map((progress_state) => lifecycleProgressMeta(keyOnly, { progress_state }).label),
    ...Object.values(LIFECYCLE_BLOCKER_MESSAGE_KEYS),
    ...[sdk, cli].map((worker) => workerTestSuccessMessage(worker, "worker").messageKey),
    ...[[cli], [sdk], [sdk, cli]].map((workers) => batchWorkerTestSuccessMessage(workers, workers.length).messageKey),
  ];
  for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
    for (const key of keys) {
      assert.ok(Object.hasOwn(dictionary, key), `missing ${locale} key: ${key}`);
    }
  }
});

test("dictionaries do not contain the unused time.invalid key", () => {
  for (const [locale, dictionary] of Object.entries(DICTIONARIES)) {
    assert.ok(!Object.hasOwn(dictionary, "time.invalid"), `${locale} contains the unused time.invalid key`);
  }
});

test("locale persistence and document lang application tolerate denied storage", () => {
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

  const deniedBrowser = {};
  Object.defineProperty(deniedBrowser, "localStorage", { get: () => { throw new Error("blocked"); } });
  assert.equal(getBrowserStorage(deniedBrowser), null);
  assert.equal(applyLocale("ko-KR", { storage: getBrowserStorage(deniedBrowser), documentElement }), "ko-KR");
  assert.equal(attributes.get("lang"), "ko-KR");
  assert.equal(readStoredLocale({ getItem: () => { throw new Error("blocked"); } }), "ko-KR");
});

test("only the explicit document entry owner reads and writes locale side effects", () => {
  const values = new Map([[LOCALE_STORAGE_KEY, "en"]]);
  let storageReads = 0;
  let storageWrites = 0;
  const storage = {
    getItem: (key) => {
      storageReads += 1;
      return values.get(key) ?? null;
    },
    setItem: (key, value) => {
      storageWrites += 1;
      values.set(key, value);
    },
  };
  const attributes = new Map();
  const documentElement = { setAttribute: (key, value) => attributes.set(key, value) };
  const browser = { localStorage: storage };
  const owner = createLocaleSideEffectController({ ownsLocaleSideEffects: true, browser, documentElement });
  const nonOwner = createLocaleSideEffectController({ browser, documentElement });

  assert.equal(owner.readInitialLocale(), "en");
  assert.equal(nonOwner.readInitialLocale(), "ko-KR");
  assert.equal(storageReads, 1);

  nonOwner.apply("en");
  assert.equal(storageWrites, 0);
  assert.equal(attributes.has("lang"), false);

  owner.apply("ko-KR");
  assert.equal(storageWrites, 1);
  assert.equal(values.get(LOCALE_STORAGE_KEY), "ko-KR");
  assert.equal(attributes.get("lang"), "ko-KR");

  nonOwner.apply("en");
  assert.equal(storageWrites, 1);
  assert.equal(attributes.get("lang"), "ko-KR");
});

test("independent consumers retain their own translators and explicit format locales", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const instant = "2024-01-01T15:30:00.000Z";
  assert.equal(ko("severity.critical"), "치명적");
  assert.equal(en("severity.critical"), "Critical");
  assert.match(formatDateTime(instant, "ko-KR"), /2024.*01.*02/);
  assert.match(formatDateTime(instant, "en"), /01.*02.*2024/);
  assert.throws(() => formatDateTime(instant), /Unsupported locale/);
});

test("date presentation covers Seoul time, trend offsets, epoch, invalid, and future policy", () => {
  const instant = "2024-01-01T15:30:00.000Z";
  assert.equal(formatDateKey(instant), "2024-01-02");
  assert.match(formatTimeOfDay(instant, "ko-KR"), /12:30:00/);
  assert.equal(offsetDateKey(instant, -1), "2024-01-01");
  assert.equal(formatDateKey(0), "1970-01-01");
  assert.equal(formatDateTime("not-a-date", "en"), "not-a-date");
  assert.equal(formatDateTime(Number.POSITIVE_INFINITY, "en"), "-");
  assert.equal(formatDateTime(new Date(Number.NaN), "en"), "-");
  assert.equal(formatRelative(Number.NEGATIVE_INFINITY, "en"), "-");
  assert.equal(formatRelative(-3600, "en"), "0 seconds ago");
});

test("zone-less timestamps retain host-local parsing before Seoul display", () => {
  const moduleUrl = new URL("./core.js", import.meta.url).href;
  const output = execFileSync(
    process.execPath,
    ["--input-type=module", "--eval", `import { formatDateKey } from ${JSON.stringify(moduleUrl)}; process.stdout.write(formatDateKey("2024-01-01T08:00:00"));`],
    { encoding: "utf8", env: { ...process.env, TZ: "America/Los_Angeles" } },
  );
  assert.equal(output, "2024-01-02");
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
});

test("async fallback descriptors resolve at render while raw server errors stay unchanged", () => {
  const fallback = errorMessageDescriptor({}, { messageKey: "dashboard.loadFailed" });
  const raw = errorMessageDescriptor({ message: "raw server detail", uncertain: true }, { messageKey: "dashboard.loadFailed" });

  assert.equal(resolveLocalizedMessage(fallback, createTranslator("ko-KR")), "대시보드 데이터를 불러오지 못했습니다");
  assert.equal(resolveLocalizedMessage(fallback, createTranslator("en")), "Failed to load dashboard data");
  assert.deepEqual(raw, { message: "raw server detail", uncertain: true });
  assert.equal(resolveLocalizedMessage(raw, createTranslator("ko-KR")), "raw server detail");
});

test("delayed project status descriptors resolve with the translator current at render", () => {
  const success = { messageKey: "shell.projectStatusUpdated" };
  const expired = { messageKey: "shell.sessionExpired" };
  const fallback = { messageKey: "common.operationFailed" };

  assert.equal(resolveLocalizedMessage(success, createTranslator("ko-KR")), "프로젝트 상태를 업데이트했습니다");
  assert.equal(resolveLocalizedMessage(success, createTranslator("en")), "Project status updated");
  assert.equal(resolveLocalizedMessage(expired, createTranslator("en")), "Your session has expired. Sign in again.");
  assert.equal(resolveLocalizedMessage(fallback, createTranslator("en")), "Operation failed");
  assert.equal(resolveLocalizedMessage({ message: "raw server detail" }, createTranslator("ko-KR")), "raw server detail");
});
