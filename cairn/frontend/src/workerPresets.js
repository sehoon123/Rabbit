export function availableWorkerPresets(draft, presets) {
  if (draft.type !== "pi" || draft.pi_execute_backend !== "sdk") return presets;
  return presets.filter((preset) => preset.type !== "pi");
}

export function workerDraftForPiBackend(draft, backend) {
  return {
    ...draft,
    pi_execute_backend: backend,
    task_types: backend === "sdk" ? ["execute"] : draft.task_types,
    env: backend === "sdk"
      ? { ...(draft.env || {}), PI_BASE_URL: "", PI_PROVIDER_API: "", PI_PROVIDER: draft.env?.PI_PROVIDER || "" }
      : { ...(draft.env || {}) },
  };
}

export function workerTestSuccessMessage(t, worker, workerName) {
  return worker.type === "pi" && worker.pi_execute_backend === "sdk"
    ? t("worker.sdkPreflightPassed", { worker: workerName })
    : t("worker.connectivityPassed", { worker: workerName });
}

export function batchWorkerTestSuccessMessage(t, workers, count) {
  const sdkCount = workers.filter((worker) => worker.type === "pi" && worker.pi_execute_backend === "sdk").length;
  if (sdkCount === 0) return t("worker.batchConnectivityPassed", { count });
  if (sdkCount === workers.length) return t("worker.batchSdkPassed", { count });
  return t("worker.batchMixedPassed", { count });
}
