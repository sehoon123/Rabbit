export function availableWorkerPresets(draft, presets) {
  if (draft.type !== "pi" || draft.pi_execute_backend !== "sdk") return presets;
  return presets.filter((preset) => preset.type !== "pi");
}
