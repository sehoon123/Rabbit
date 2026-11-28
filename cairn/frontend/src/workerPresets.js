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
