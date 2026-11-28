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
  return worker.type === "pi" && worker.pi_execute_backend === "sdk"
    ? `${workerName} 本地 SDK 预检通过`
    : `${workerName} 连通性正常`;
}

export function batchWorkerTestSuccessMessage(workers, count) {
  const sdkCount = workers.filter((worker) => worker.type === "pi" && worker.pi_execute_backend === "sdk").length;
  if (sdkCount === 0) return `批量测试完成：${count} 个 Worker 连通性正常`;
  if (sdkCount === workers.length) return `批量测试完成：${count} 个 Worker 本地 SDK 预检通过`;
  return `批量测试完成：${count} 个 Worker 检查通过`;
}
