import { errorMessageDescriptor } from "./i18n/core.js";

function configuredWorkerModel(worker) {
  const env = worker.env || {};
  if (worker.type === "pi" && worker.display_model) return env.PI_MODEL || worker.display_model;
  return env.ANTHROPIC_MODEL || env.CODEX_MODEL || env.PI_MODEL;
}

export function workerModelLabel(t, worker) {
  return configuredWorkerModel(worker) || t("worker.modelNotConfigured");
}

export function workerModelSearchText(t, worker) {
  // Also keep the legacy search token for unconfigured models.
  return configuredWorkerModel(worker) || `${t("worker.modelNotConfigured")} 未配置模型`;
}

export function workerLoadErrorDescriptor(error, fallbackKey) {
  return error?.message
    ? { message: error.message, uncertain: error.uncertain }
    : errorMessageDescriptor(error, { messageKey: fallbackKey });
}

export function workerTestFailureDescriptor(result) {
  const worker = result.worker_name;
  const detail = result.preview || result.stderr_preview;
  return detail
    ? { messageKey: "worker.testFailedDetail", messageParams: { worker, detail } }
    : { messageKey: "worker.testFailed", messageParams: { worker } };
}
