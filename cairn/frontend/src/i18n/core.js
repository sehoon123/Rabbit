import { en } from "./locales/en.js";
import { koKR } from "./locales/ko-KR.js";

export const DEFAULT_LOCALE = "ko-KR";
export const FALLBACK_LOCALE = "en";
export const DISPLAY_TIME_ZONE = "Asia/Seoul";
export const LOCALE_STORAGE_KEY = "rabbit-locale";
export const SUPPORTED_LOCALES = Object.freeze([DEFAULT_LOCALE, FALLBACK_LOCALE]);
export const KOREAN_FALLBACK_ALLOWLIST = Object.freeze(["locale.englishName"]);
export const DICTIONARIES = Object.freeze({ "ko-KR": koKR, en });

const hasOwn = (object, key) => Object.prototype.hasOwnProperty.call(object, key);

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

export function getBrowserStorage(browser) {
  try {
    return browser?.localStorage ?? null;
  } catch {
    return null;
  }
}

export function applyLocale(locale, { storage, documentElement } = {}) {
  const next = validateLocale(locale);
  try {
    storage?.setItem(LOCALE_STORAGE_KEY, next);
  } catch {
    // Storage can be unavailable in privacy-restricted browsers.
  }
  documentElement?.setAttribute("lang", next);
  return next;
}

export function createLocaleSideEffectController({
  ownsLocaleSideEffects = false,
  browser = null,
  documentElement = null,
} = {}) {
  return Object.freeze({
    readInitialLocale: () => ownsLocaleSideEffects
      ? readStoredLocale(getBrowserStorage(browser))
      : DEFAULT_LOCALE,
    apply: (locale) => ownsLocaleSideEffects
      ? applyLocale(locale, { storage: getBrowserStorage(browser), documentElement })
      : validateLocale(locale),
  });
}

export function createTranslator(locale, {
  dictionaries = DICTIONARIES,
  development = false,
  warn = console.warn,
  fallbackAllowlist = KOREAN_FALLBACK_ALLOWLIST,
  warningHistory = new Set(),
} = {}) {
  const selectedLocale = validateLocale(locale);
  const translate = (key, params = {}) => {
    const selected = hasOwn(dictionaries, selectedLocale) ? dictionaries[selectedLocale] : {};
    let template = hasOwn(selected, key) ? selected[key] : undefined;
    if (template === undefined) {
      const allowedFallback = selectedLocale === DEFAULT_LOCALE && fallbackAllowlist.includes(key);
      const warningKey = `${selectedLocale}:${key}`;
      if (development && !allowedFallback && !warningHistory.has(warningKey)) {
        warningHistory.add(warningKey);
        warn("[i18n] missing key:", selectedLocale, key);
      }
      const fallback = hasOwn(dictionaries, FALLBACK_LOCALE) ? dictionaries[FALLBACK_LOCALE] : {};
      template = hasOwn(fallback, key) ? fallback[key] : undefined;
    }
    if (template === undefined) template = key;
    return String(template).replace(/\{([A-Za-z][A-Za-z0-9_]*)\}/g, (match, name) =>
      Object.prototype.hasOwnProperty.call(params, name) ? String(params[name]) : match
    );
  };
  Object.defineProperty(translate, "warningHistory", { value: warningHistory });
  return translate;
}

export function errorMessageDescriptor(error, fallbackMessage = "") {
  if (error?.messageKey) {
    return {
      messageKey: error.messageKey,
      messageParams: error.messageParams,
      message: error.message,
      uncertain: error.uncertain,
    };
  }
  if (error?.message) return { message: error.message, uncertain: error.uncertain };
  if (typeof fallbackMessage === "string") return { message: fallbackMessage, uncertain: error?.uncertain };
  return { ...fallbackMessage, uncertain: error?.uncertain };
}

export function resolveLocalizedMessage(message, t) {
  if (typeof message === "string") return message;
  return message?.messageKey
    ? t(message.messageKey, message.messageParams)
    : message?.message ?? "";
}

export function dictionaryParity() {
  const englishKeys = Object.keys(en);
  const koreanKeys = new Set(Object.keys(koKR));
  return {
    missingKorean: englishKeys.filter((key) => !koreanKeys.has(key)),
    extraKorean: Object.keys(koKR).filter((key) => !Object.prototype.hasOwnProperty.call(en, key)),
  };
}

function requireLocale(locale) {
  if (!SUPPORTED_LOCALES.includes(locale)) throw new RangeError(`Unsupported locale: ${locale}`);
  return locale;
}

function validDate(value) {
  if (value === null || value === undefined || value === "") return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isFinite(date.getTime()) ? date : null;
}

function invalidDateFallback(value) {
  return typeof value === "string" && value ? value : "-";
}

export function formatDateTime(value, locale) {
  const date = validDate(value);
  if (!date) return invalidDateFallback(value);
  return new Intl.DateTimeFormat(requireLocale(locale), {
    timeZone: DISPLAY_TIME_ZONE,
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(date);
}

export function formatDate(value, locale) {
  const date = validDate(value);
  if (!date) return invalidDateFallback(value);
  return new Intl.DateTimeFormat(requireLocale(locale), {
    timeZone: DISPLAY_TIME_ZONE,
    year: "numeric",
    month: "long",
    day: "numeric",
  }).format(date);
}

export function formatTimeOfDay(value, locale) {
  const date = validDate(value);
  if (!date) return invalidDateFallback(value);
  return new Intl.DateTimeFormat(requireLocale(locale), {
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

export function formatRelative(secondsAgo, locale) {
  if (secondsAgo === null || secondsAgo === undefined || secondsAgo === "") return "-";
  const numericSeconds = Number(secondsAgo);
  if (!Number.isFinite(numericSeconds)) return "-";
  const seconds = Math.max(0, numericSeconds);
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
  return new Intl.RelativeTimeFormat(requireLocale(locale), { numeric: "always" }).format(-value, unit);
}
