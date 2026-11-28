import { createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";

import {
  DEFAULT_LOCALE,
  DISPLAY_TIME_ZONE,
  SUPPORTED_LOCALES,
  applyLocale,
  createTranslator,
  formatDate,
  formatDateKey,
  formatDateTime,
  formatRelative,
  formatTimeOfDay,
  readStoredLocale,
  setRuntimeLocale,
  validateLocale,
} from "./core.js";

const I18nContext = createContext(null);

export { DEFAULT_LOCALE, DISPLAY_TIME_ZONE, SUPPORTED_LOCALES };

export function I18nProvider({ children }) {
  const [locale, setLocaleState] = useState(() =>
    readStoredLocale(typeof window === "undefined" ? null : window.localStorage)
  );
  setRuntimeLocale(locale);
  const t = useMemo(
    () => createTranslator(locale, { development: import.meta.env.DEV }),
    [locale],
  );
  const setLocale = useCallback((nextLocale) => setLocaleState(validateLocale(nextLocale)), []);

  useEffect(() => {
    applyLocale(locale, {
      storage: window.localStorage,
      documentElement: document.documentElement,
    });
  }, [locale]);

  const value = useMemo(() => ({
    locale,
    setLocale,
    t,
    formatDate: (value) => formatDate(value, locale),
    formatDateKey,
    formatDateTime: (value) => formatDateTime(value, locale),
    formatRelative: (seconds) => formatRelative(seconds, locale),
    formatTimeOfDay: (value) => formatTimeOfDay(value, locale),
  }), [locale, setLocale, t]);

  return <I18nContext.Provider value={value}>{children}</I18nContext.Provider>;
}

export function useI18n() {
  const context = useContext(I18nContext);
  if (!context) throw new Error("useI18n must be used inside I18nProvider");
  return context;
}
