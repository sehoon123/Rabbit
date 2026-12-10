import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import {
  DICTIONARIES,
  KOREAN_FALLBACK_ALLOWLIST,
  createTranslator,
  errorMessageDescriptor,
  formatDateTime,
  resolveLocalizedMessage,
} from "../src/i18n/core.js";
import {
  SETTINGS_FALLBACK,
  buildPasswordUpdateRequest,
  buildSettingsCleanupRequest,
  buildSettingsUpdateRequest,
} from "../src/settingsOperations.js";
import { healthLabel } from "../src/utils.js";

const appSource = readFileSync(new URL("../src/App.jsx", import.meta.url), "utf8");
const styleSource = readFileSync(new URL("../src/styles.css", import.meta.url), "utf8");

function sourceRange(start, end = null) {
  const startIndex = appSource.indexOf(start);
  const endIndex = end ? appSource.indexOf(end, startIndex + start.length) : appSource.length;
  assert.notEqual(startIndex, -1, `missing source range start: ${start}`);
  assert.notEqual(endIndex, -1, `missing source range end: ${end}`);
  return appSource.slice(startIndex, endIndex);
}

const passwordSource = sourceRange("function PasswordModal(", "function SettingsModal(");
const settingsSource = sourceRange("function SettingsModal(");
const EXPECTED_SETTINGS_FALLBACK = {
  step_timeout: 15,
  decide_timeout: 15,
  worker_unhealthy_retry_after_seconds: 5,
  worker_rejected_retry_after_seconds: 5,
  max_failed_login_attempts: 5,
  rate_limit_window_minutes: 15,
  session_duration_hours: 24,
  log_retention_days: 30,
  export_retention_days: 30,
  notification_retention_days: 14,
  project_idle_alert_hours: 12,
};

function referencedLocalizationKeys(source) {
  const callKeys = [...source.matchAll(/\bt\(\s*["']([^"']+)["']/g)].map((match) => match[1]);
  const descriptorKeys = [...source.matchAll(/messageKey:\s*["']([^"']+)["']/g)].map((match) => match[1]);
  assert.equal(callKeys.length, source.match(/\bt\(/g)?.length, "every t() key must be a literal");
  return new Set([...callKeys, ...descriptorKeys]);
}

test("PasswordModal and SettingsModal use complete literal dictionaries and no Han UI literals", () => {
  const passwordKeys = referencedLocalizationKeys(passwordSource);
  const settingsKeys = referencedLocalizationKeys(settingsSource);

  for (const key of ["password.changed", "settings.saved", "settings.cleanupCompleted"]) {
    assert.ok(passwordKeys.has(key) || settingsKeys.has(key), `missing async descriptor key: ${key}`);
  }
  for (const key of new Set([...passwordKeys, ...settingsKeys])) {
    assert.ok(Object.hasOwn(DICTIONARIES.en, key), `missing English key: ${key}`);
    assert.ok(
      Object.hasOwn(DICTIONARIES["ko-KR"], key) || KOREAN_FALLBACK_ALLOWLIST.includes(key),
      `missing Korean key: ${key}`,
    );
  }
  assert.doesNotMatch(`${passwordSource}\n${settingsSource}`, /\p{Script=Han}/u);
});

test("settings and password chrome switches locale while product names and raw health values stay intact", () => {
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");

  assert.equal(ko("password.title"), "비밀번호 변경");
  assert.equal(en("password.title"), "Change password");
  assert.match(ko("settings.runtimeHelp"), /Worker/);
  assert.match(en("settings.runtimeHelp"), /Worker/);
  assert.match(ko("settings.stepTimeout"), /Step/);
  assert.match(ko("settings.decideTimeout"), /Decide/);
  assert.equal(healthLabel(ko, "warning"), "경고");
  assert.equal(healthLabel(en, "warning"), "Warning");
  assert.equal(healthLabel(ko, "future_health_code", { development: false }), "future_health_code");
  assert.equal(healthLabel(en, "future_health_code", { development: false }), "future_health_code");
  assert.equal(
    ko("settings.cleanupHelp"),
    "로그, 읽은 알림, 내보내기 기록은 각각 보관 기간이 지난 경우에만 삭제합니다. 만료된 Session도 삭제합니다.",
  );
});

test("async operation descriptors resolve at render locale and preserve raw uncertain errors", () => {
  for (const [key, korean, english] of [
    ["password.changed", "비밀번호를 변경했습니다", "Password changed"],
    ["settings.saved", "설정을 저장했습니다", "Settings saved"],
    ["settings.cleanupCompleted", "시스템 정리를 완료했습니다", "System cleanup completed"],
  ]) {
    const descriptor = { messageKey: key };
    assert.equal(resolveLocalizedMessage(descriptor, createTranslator("ko-KR")), korean);
    assert.equal(resolveLocalizedMessage(descriptor, createTranslator("en")), english);
  }

  const rawFailure = errorMessageDescriptor({ message: "raw server detail", uncertain: true });
  assert.equal(resolveLocalizedMessage(rawFailure, createTranslator("ko-KR")), "raw server detail");
  assert.equal(resolveLocalizedMessage(rawFailure, createTranslator("en")), "raw server detail");
  assert.equal(rawFailure.uncertain, true);
  assert.match(appSource, /messageParams: error\.messageParams,\s*uncertain: error\.uncertain,/);
});

test("Korean and English presentation produce identical persisted settings and password bodies", () => {
  assert.deepEqual(SETTINGS_FALLBACK, EXPECTED_SETTINGS_FALLBACK);
  const settings = {
    ...EXPECTED_SETTINGS_FALLBACK,
    step_timeout: 37,
    provider_model: "Pi SDK/provider/raw-model",
    masked_secret: "********",
  };
  const passwordForm = {
    current_password: "현재-RAW-secret-1!",
    new_password: "Next-RAW-secret-2!",
    confirm_password: "Next-RAW-secret-2!",
  };
  const settingsBefore = structuredClone(settings);
  const passwordBefore = structuredClone(passwordForm);
  const requests = {};

  for (const locale of ["ko-KR", "en"]) {
    const t = createTranslator(locale);
    requests[locale] = {
      settings: buildSettingsUpdateRequest(settings),
      password: buildPasswordUpdateRequest(passwordForm),
      cleanup: buildSettingsCleanupRequest(),
      chrome: [t("settings.save"), t("password.save")],
    };
    assert.strictEqual(requests[locale].settings.options.body, settings);
  }

  assert.deepEqual(requests["ko-KR"].settings, requests.en.settings);
  assert.deepEqual(requests["ko-KR"].password, requests.en.password);
  assert.deepEqual(requests["ko-KR"].cleanup, requests.en.cleanup);
  assert.notDeepEqual(requests["ko-KR"].chrome, requests.en.chrome);
  assert.deepEqual(settings, settingsBefore);
  assert.deepEqual(passwordForm, passwordBefore);
  assert.deepEqual(requests.en.settings, {
    path: "/settings",
    options: { method: "PUT", body: settings },
  });
  assert.deepEqual(requests.en.password, {
    path: "/api/auth/password",
    options: {
      method: "POST",
      body: {
        current_password: passwordForm.current_password,
        new_password: passwordForm.new_password,
      },
    },
  });
  assert.deepEqual(requests.en.cleanup, {
    path: "/settings/cleanup",
    options: { method: "POST" },
  });
});

test("settings renders server health evidence raw and applies Seoul only at display time", () => {
  for (const expression of [
    "health.summary.active_projects",
    "health.stats.projects",
    "health.summary.online_workers",
    "health.summary.offline_workers",
    "health.stats.notifications_unread",
    "health.stats.audit_entries",
    "{check.label}",
    "{check.summary}",
    "{check.detail}",
    "{alert.title}",
    "{alert.detail}",
  ]) {
    assert.ok(settingsSource.includes(expression), `missing raw health rendering: ${expression}`);
  }
  assert.match(settingsSource, /localizedHealthLabel\(t, status\)/);
  assert.match(settingsSource, /formatDateTime\(health\.generated_at\)/);

  const generatedAt = "2025-01-01T00:00:00Z";
  const before = generatedAt;
  assert.match(formatDateTime(generatedAt, "en"), /09:00/);
  assert.equal(generatedAt, before);
});

test("bounded modals keep native labels and wrap long localized or raw text at narrow widths", () => {
  assert.equal(passwordSource.match(/<input/g)?.length, 3);
  assert.equal(passwordSource.match(/<label>/g)?.length, 3);
  assert.equal(settingsSource.match(/<input/g)?.length, 8);
  assert.equal(settingsSource.match(/<label>/g)?.length, 9);
  assert.match(settingsSource, /t\("settings\.authReadOnly"\)/);
  assert.equal(passwordSource.match(/aria-label=/g)?.length, 2);
  assert.match(passwordSource, /backdropClassName="password-modal-backdrop"/);
  assert.match(settingsSource, /backdropClassName="settings-modal-backdrop"/);
  assert.match(passwordSource, /className="field-hint danger" role="alert"/);
  assert.match(settingsSource, /className="soft-box" role="status"/);
  assert.match(styleSource, /\.settings-check-item strong,[\s\S]*?white-space:\s*pre-wrap;[\s\S]*?overflow-wrap:\s*anywhere;/);
  assert.match(styleSource, /\.settings-check-head \.badge \{[^}]*max-width:\s*50%;[^}]*white-space:\s*normal;[^}]*overflow-wrap:\s*anywhere;/s);
  assert.match(styleSource, /@media \(max-width: 480px\)[\s\S]*?\.password-modal-backdrop,[\s\S]*?\.settings-modal-backdrop \{[\s\S]*?padding:\s*12px;/);
  assert.match(styleSource, /\.password-modal,[\s\S]*?\.modal-card\.wide\.settings-modal \{[\s\S]*?width:\s*100%;/);
  assert.doesNotMatch(styleSource, /@media \(max-width: 480px\) \{\s*\.modal-backdrop \{/);
  assert.match(styleSource, /@media \(max-width: 340px\)[\s\S]*?\.password-rules \{[\s\S]*?grid-template-columns:\s*1fr;/);
});
