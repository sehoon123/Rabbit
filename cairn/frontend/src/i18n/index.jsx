import { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";

import {
  DEFAULT_LOCALE,
  DISPLAY_TIME_ZONE,
  SUPPORTED_LOCALES,
  createLocaleSideEffectController,
  createTranslator,
  formatDate,
  formatDateKey,
  formatDateTime,
  formatRelative,
  formatTimeOfDay,
  validateLocale,
} from "./core.js";

const I18nContext = createContext(null);

export { DEFAULT_LOCALE, DISPLAY_TIME_ZONE, SUPPORTED_LOCALES };

export function I18nProvider({ children, ownsLocaleSideEffects = false }) {
  const warningHistory = useRef(new Set());
  const sideEffects = useMemo(() => createLocaleSideEffectController({
    ownsLocaleSideEffects,
    browser: typeof window === "undefined" ? null : window,
    documentElement: typeof document === "undefined" ? null : document.documentElement,
  }), [ownsLocaleSideEffects]);
  const [locale, setLocaleState] = useState(() => sideEffects.readInitialLocale());
  const t = useMemo(
    () => createTranslator(locale, {
      development: import.meta.env.DEV,
      warningHistory: warningHistory.current,
    }),
    [locale],
  );
  const setLocale = useCallback((nextLocale) => setLocaleState(validateLocale(nextLocale)), []);

  useEffect(() => {
    sideEffects.apply(locale);
  }, [locale, sideEffects]);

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
