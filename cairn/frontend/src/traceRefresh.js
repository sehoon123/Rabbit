export function startSerialRefresh(
  refresh,
  {
    delayMs = 2000,
    schedule = (callback, delay) => window.setTimeout(callback, delay),
    cancel = (handle) => window.clearTimeout(handle),
  } = {},
) {
  let stopped = false;
  let handle = null;

  const tick = async () => {
    handle = null;
    if (stopped) return;
    let hasMoreWork = true;
    try {
      hasMoreWork = (await refresh()) !== false;
    } catch {
      // A transient read failure is not evidence that work has stopped.
    }
    if (!stopped && hasMoreWork) handle = schedule(tick, delayMs);
  };

  handle = schedule(tick, delayMs);
  return () => {
    stopped = true;
    if (handle !== null) cancel(handle);
  };
}

export function startBoundedTraceRefresh(refresh, { maxAttempts = 8, ...timer } = {}) {
  let attempts = 0;
  return startSerialRefresh(async () => {
    try {
      await refresh();
    } catch {
      // Trace publication is best effort and does not extend the attempt limit.
    }
    return ++attempts < maxAttempts;
  }, timer);
}
