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

export function workerTestSuccessMessage(worker, workerName) {
  return {
    messageKey: worker.type === "pi" && worker.pi_execute_backend === "sdk"
      ? "worker.sdkPreflightPassed"
      : "worker.connectivityPassed",
    messageParams: { worker: workerName },
  };
}

export function batchWorkerTestSuccessMessage(workers, count) {
  const sdkCount = workers.filter((worker) => worker.type === "pi" && worker.pi_execute_backend === "sdk").length;
  const messageKey = sdkCount === 0
    ? "worker.batchConnectivityPassed"
    : sdkCount === workers.length
      ? "worker.batchSdkPassed"
      : "worker.batchMixedPassed";
  return { messageKey, messageParams: { count } };
}
