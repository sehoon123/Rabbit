export function startBoundedTraceRefresh(
  refresh,
  {
    delayMs = 2000,
    maxAttempts = 8,
    schedule = (callback, delay) => window.setTimeout(callback, delay),
    cancel = (handle) => window.clearTimeout(handle),
  } = {},
) {
  let stopped = false;
  let attempts = 0;
  let handle = null;

  const tick = async () => {
    if (stopped) return;
    try {
      await refresh();
    } catch {
      // The caller owns error presentation; a failed attempt must not break the bound.
    } finally {
      attempts += 1;
      if (!stopped && attempts < maxAttempts) {
        handle = schedule(tick, delayMs);
      }
    }
  };

  handle = schedule(tick, delayMs);
  return () => {
    stopped = true;
    if (handle !== null) cancel(handle);
  };
}
