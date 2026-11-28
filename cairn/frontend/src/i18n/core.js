import { en } from "./locales/en.js";
import { koKR } from "./locales/ko-KR.js";

export const DEFAULT_LOCALE = "ko-KR";
export const FALLBACK_LOCALE = "en";
export const DISPLAY_TIME_ZONE = "Asia/Seoul";
export const LOCALE_STORAGE_KEY = "rabbit-locale";
export const SUPPORTED_LOCALES = Object.freeze([DEFAULT_LOCALE, FALLBACK_LOCALE]);
export const KOREAN_FALLBACK_ALLOWLIST = Object.freeze(["locale.englishName"]);
export const DICTIONARIES = Object.freeze({ "ko-KR": koKR, en });

let runtimeLocale = DEFAULT_LOCALE;

export function validateLocale(value) {
  return SUPPORTED_LOCALES.includes(value) ? value : DEFAULT_LOCALE;
}

export function readStoredLocale(storage) {
  try {
    return validateLocale(storage?.getItem(LOCALE_STORAGE_KEY));
  } catch {
    return DEFAULT_LOCALE;
  }
}

export function applyLocale(locale, { storage, documentElement } = {}) {
  const next = validateLocale(locale);
  runtimeLocale = next;
  try {
    storage?.setItem(LOCALE_STORAGE_KEY, next);
  } catch {
    // Storage can be unavailable in privacy-restricted browsers.
  }
  documentElement?.setAttribute("lang", next);
  return next;
}

export function setRuntimeLocale(locale) {
  runtimeLocale = validateLocale(locale);
  return runtimeLocale;
}

export function getRuntimeLocale() {
  return runtimeLocale;
}

export function createTranslator(locale, {
  dictionaries = DICTIONARIES,
  development = false,
  warn = console.warn,
  fallbackAllowlist = KOREAN_FALLBACK_ALLOWLIST,
} = {}) {
  const selectedLocale = validateLocale(locale);
  const warned = new Set();
  return (key, params = {}) => {
    const selected = dictionaries[selectedLocale] || {};
    let template = selected[key];
    if (template === undefined) {
      const allowedFallback = selectedLocale === DEFAULT_LOCALE && fallbackAllowlist.includes(key);
      const warningKey = `${selectedLocale}:${key}`;
      if (development && !allowedFallback && !warned.has(warningKey)) {
        warned.add(warningKey);
        warn("[i18n] missing key:", selectedLocale, key);
      }
      template = dictionaries[FALLBACK_LOCALE]?.[key];
    }
    if (template === undefined) template = key;
    return String(template).replace(/\{([A-Za-z][A-Za-z0-9_]*)\}/g, (match, name) =>
      Object.prototype.hasOwnProperty.call(params, name) ? String(params[name]) : match
    );
  };
}

export function dictionaryParity() {
  const englishKeys = Object.keys(en);
  const koreanKeys = new Set(Object.keys(koKR));
  return {
    missingKorean: englishKeys.filter((key) => !koreanKeys.has(key)),
    extraKorean: Object.keys(koKR).filter((key) => !Object.prototype.hasOwnProperty.call(en, key)),
  };
}

function validDate(value) {
  if (!value) return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

export function formatDateTime(value, locale = runtimeLocale) {
  const date = validDate(value);
  if (!date) return value || "-";
  return new Intl.DateTimeFormat(validateLocale(locale), {
    timeZone: DISPLAY_TIME_ZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(date);
}

export function formatDate(value, locale = runtimeLocale) {
  const date = validDate(value);
  if (!date) return value || "-";
  return new Intl.DateTimeFormat(validateLocale(locale), {
    timeZone: DISPLAY_TIME_ZONE,
    year: "numeric",
    month: "long",
    day: "numeric",
  }).format(date);
}

export function formatTimeOfDay(value, locale = runtimeLocale) {
  const date = validDate(value);
  if (!date) return value || "-";
  return new Intl.DateTimeFormat(validateLocale(locale), {
    timeZone: DISPLAY_TIME_ZONE,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  }).format(date);
}

export function formatDateKey(value) {
  const date = validDate(value);
  if (!date) return "";
  const parts = new Intl.DateTimeFormat("en-CA", {
    timeZone: DISPLAY_TIME_ZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(date);
  const values = Object.fromEntries(parts.map((part) => [part.type, part.value]));
  return `${values.year}-${values.month}-${values.day}`;
}

export function offsetDateKey(value, dayOffset) {
  const key = formatDateKey(value);
  if (!key) return "";
  const seoulNoon = new Date(`${key}T12:00:00+09:00`);
  seoulNoon.setUTCDate(seoulNoon.getUTCDate() + dayOffset);
  return formatDateKey(seoulNoon);
}

export function formatRelative(secondsAgo, locale = runtimeLocale) {
  if (secondsAgo === null || secondsAgo === undefined) return "-";
  const seconds = Math.max(0, Number(secondsAgo));
  if (!Number.isFinite(seconds)) return "-";
  let value;
  let unit;
  if (seconds < 60) {
    value = Math.round(seconds);
    unit = "second";
  } else if (seconds < 3600) {
    value = Math.round(seconds / 60);
    unit = "minute";
  } else if (seconds < 86400) {
    value = Math.round(seconds / 3600);
    unit = "hour";
  } else {
    value = Math.round(seconds / 86400);
    unit = "day";
  }
  return new Intl.RelativeTimeFormat(validateLocale(locale), { numeric: "always" }).format(-value, unit);
}
