import { errorMessageDescriptor, formatDateKey, offsetDateKey } from "./i18n/core.js";

export { formatDateKey, offsetDateKey };

const hasOwn = (object, key) => Object.prototype.hasOwnProperty.call(object, key);

export const SEVERITY_META = Object.freeze({
  critical: { tone: "critical" },
  high: { tone: "high" },
  medium: { tone: "medium" },
  low: { tone: "low" },
  info: { tone: "info" },
});

export const STATUS_META = Object.freeze({
  active: { tone: "success" },
  stopped: { tone: "warning" },
  completed: { tone: "muted" },
  idle: { tone: "info" },
  busy: { tone: "success" },
  offline: { tone: "danger" },
  disabled: { tone: "muted" },
  unknown: { tone: "warning" },
});

const GOAL_STATUS_TONES = Object.freeze({
  achieved: "success",
  in_progress: "warning",
  blocked: "danger",
});

export const TASK_TYPES = Object.freeze(["decide", "execute"]);

const LABEL_KEYS = Object.freeze({
  severity: { critical: "severity.critical", high: "severity.high", medium: "severity.medium", low: "severity.low", info: "severity.info" },
  review: { confirmed: "review.confirmed", ignored: "review.ignored" },
  project: { active: "projectStatus.active", stopped: "projectStatus.stopped", completed: "projectStatus.completed" },
  goal: { achieved: "goalStatus.achieved", in_progress: "goalStatus.in_progress", blocked: "goalStatus.blocked", completed: "goalStatus.completed", active: "goalStatus.active" },
  step: { pending: "stepStatus.pending", in_progress: "stepStatus.in_progress", completed: "stepStatus.completed", failed: "stepStatus.failed", abandoned: "stepStatus.abandoned", concluded: "stepStatus.concluded", unclaimed: "stepStatus.unclaimed" },
  worker: { idle: "workerStatus.idle", busy: "workerStatus.busy", offline: "workerStatus.offline", disabled: "workerStatus.disabled", unknown: "workerStatus.unknown" },
  decideReason: {
    in_flight: "worker.decideReasonInFlight",
    no_worker: "worker.decideReasonNoWorker",
    backoff: "worker.decideReasonBackoff",
  },
  confidence: { confirmed: "confidence.confirmed", supported: "confidence.supported", tentative: "confidence.tentative", unverified: "confidence.unverified" },
  testResult: { supported: "testResult.supported", not_observed: "testResult.not_observed", inconclusive: "testResult.inconclusive", execution_error: "testResult.execution_error" },
  source: { vulnerability: "source.vulnerability", fact: "source.fact", hint: "source.hint" },
  health: { error: "health.error", warning: "health.warning", normal: "health.normal", ok: "health.ok" },
  outcome: { success: "outcome.success", failed: "outcome.failed", rejected: "outcome.rejected", released: "outcome.released" },
  notification: { info: "notification.info", success: "notification.success", warning: "notification.warning", danger: "notification.danger" },
  factKind: {
    observation: "factKind.observation",
    inference: "factKind.inference",
    negative_result: "factKind.negative_result",
    execution_error: "factKind.execution_error",
  },
  testResult: {
    supported: "testResult.supported",
    not_observed: "testResult.not_observed",
    inconclusive: "testResult.inconclusive",
    execution_error: "testResult.execution_error",
  },
  // Trace enums come from the executions table and the server's trace artifact validation.
  traceKind: { decide: "trace.kindDecide", execute: "trace.kindExecute" },
  tracePhase: {
    decide: "trace.kindDecide",
    execute: "trace.kindExecute",
  },
  traceStatus: {
    claimed: "trace.statusClaimed",
    running: "trace.statusRunning",
    succeeded: "trace.statusSucceeded",
    failed: "outcome.failed",
    rejected: "outcome.rejected",
    cancelled: "trace.cancelled",
    expired: "trace.statusExpired",
    uncertain: "trace.statusUncertain",
  },
  traceToolStatus: { completed: "stepStatus.completed", interrupted: "trace.toolInterrupted" },
});

function runtimeLabel(t, family, value, {
  development = Boolean(import.meta.env?.DEV),
  warn = console.warn,
  warningHistory = t.warningHistory,
} = {}) {
  if (!value) return "-";
  const familyKeys = hasOwn(LABEL_KEYS, family) ? LABEL_KEYS[family] : null;
  const key = familyKeys && hasOwn(familyKeys, value) ? familyKeys[value] : null;
  if (key) return t(key);
  const warningKey = `${family}:${value}`;
  if (development && !warningHistory?.has(warningKey)) {
    warningHistory?.add(warningKey);
    warn("[i18n] unknown enum:", family, value);
  }
  return String(value);
}

export const severityLabel = (t, value, options) => runtimeLabel(t, "severity", value, options);
export const reviewStatusLabel = (t, value, options) => runtimeLabel(t, "review", value, options);
export const projectStatusLabel = (t, value, options) => runtimeLabel(t, "project", value, options);
export const goalStatusLabel = (t, value, options) => runtimeLabel(t, "goal", value, options);
export const stepStatusLabel = (t, value, options) => runtimeLabel(t, "step", value, options);
export const workerStatusLabel = (t, value, options) => runtimeLabel(t, "worker", value, options);
export const decideReasonLabel = (t, value, options) => runtimeLabel(t, "decideReason", value, options);
export const confidenceLabel = (t, value, options) => runtimeLabel(t, "confidence", value, options);
export const testResultLabel = (t, value, options) => runtimeLabel(t, "testResult", value, options);
export const sourceLabel = (t, value, options) => runtimeLabel(t, "source", value, options);
export const healthLabel = (t, value, options) => runtimeLabel(t, "health", value, options);
export const outcomeLabel = (t, value, options) => runtimeLabel(t, "outcome", value, options);
export const notificationLevelLabel = (t, value, options) => runtimeLabel(t, "notification", value, options);
export const factKindLabel = (t, value, options) => runtimeLabel(t, "factKind", value, options);
export const traceKindLabel = (t, value, options) => runtimeLabel(t, "traceKind", value, options);
export const tracePhaseLabel = (t, value, options) => runtimeLabel(t, "tracePhase", value, options);
export const traceStatusLabel = (t, value, options) => runtimeLabel(t, "traceStatus", value, options);

export function traceToolStatusLabel(t, status, isError, options) {
  if (isError && hasOwn(LABEL_KEYS.traceToolStatus, status)) return t("trace.toolError");
  return runtimeLabel(t, "traceToolStatus", status, options);
}

export function severityMeta(t, value) {
  return { ...(hasOwn(SEVERITY_META, value) ? SEVERITY_META[value] : { tone: "muted" }), label: severityLabel(t, value) };
}

export function projectStatusMeta(t, value) {
  return { ...(hasOwn(STATUS_META, value) ? STATUS_META[value] : { tone: "muted" }), label: projectStatusLabel(t, value) };
}

export function goalStatusMeta(t, value) {
  return {
    label: goalStatusLabel(t, value),
    tone: hasOwn(GOAL_STATUS_TONES, value) ? GOAL_STATUS_TONES[value] : "muted",
  };
}

const FACT_KIND_TONES = Object.freeze({
  observation: "info",
  inference: "warning",
  negative_result: "muted",
  execution_error: "danger",
});

const TEST_RESULT_TONES = Object.freeze({
  supported: "success",
  not_observed: "muted",
  inconclusive: "warning",
  execution_error: "danger",
});

export function factKindMeta(t, value) {
  return {
    label: factKindLabel(t, value),
    tone: hasOwn(FACT_KIND_TONES, value) ? FACT_KIND_TONES[value] : "muted",
  };
}

export function testResultMeta(t, value) {
  return {
    label: testResultLabel(t, value),
    tone: hasOwn(TEST_RESULT_TONES, value) ? TEST_RESULT_TONES[value] : "muted",
  };
}

const messageKey = (key) => ({ messageKey: key });

const PASSWORD_MAX_BYTES = 72;

export function isValidPasswordLength(password) {
  // Match Python's character minimum (code points), and bcrypt's UTF-8 byte ceiling.
  return password.length <= PASSWORD_MAX_BYTES && [...password].length >= 8
    && new TextEncoder().encode(password).byteLength <= PASSWORD_MAX_BYTES;
}

export function authErrorDescriptor(error, isRegister) {
  if (error?.messageKey) {
    return {
      type: "danger",
      title: messageKey("auth.requestFailed"),
      body: errorMessageDescriptor(error),
    };
  }
  // Compatibility recognizer: current server errors can still contain this legacy Chinese token.
  if (error?.status === 400 && String(error.message || "").includes("验证码")) {
    return { type: "warning", title: messageKey("auth.captchaInvalid"), body: error.message };
  }
  if (error?.status === 401) {
    return { type: "danger", title: messageKey("auth.credentialsInvalid"), body: messageKey("auth.credentialsInvalidBody") };
  }
  if (error?.status === 409 && isRegister) {
    return { type: "warning", title: messageKey("auth.usernameUnavailable"), body: messageKey("auth.usernameUnavailableBody") };
  }
  if (error?.status === 422) {
    return {
      type: "warning",
      title: messageKey("auth.inputInvalid"),
      body: messageKey(isRegister ? "auth.registerRequirements" : "auth.loginRequirements"),
    };
  }
  if (error?.status === 429) {
    return { type: "danger", title: messageKey("auth.tooManyAttempts"), body: messageKey("auth.tooManyAttemptsBody") };
  }
  return { type: "danger", title: messageKey("auth.requestFailed"), body: messageKey("auth.requestFailedBody") };
}

export function workerStatusMeta(t, value) {
  return { ...(hasOwn(STATUS_META, value) ? STATUS_META[value] : { tone: "muted" }), label: workerStatusLabel(t, value) };
}

export function cn(...parts) {
  return parts.filter(Boolean).join(" ");
}

export function clampText(value, length = 120) {
  const text = String(value || "");
  return text.length > length ? `${text.slice(0, length)}...` : text;
}

export function auditRowModel(entry, notAvailable = "-") {
  const target = [entry?.target_type, entry?.target_id]
    .filter((value) => value !== null && value !== undefined && value !== "")
    .join(":");
  return {
    summary: entry?.summary,
    detail: entry?.detail,
    actor: entry?.actor ?? notAvailable,
    target: target || notAvailable,
  };
}

export function projectCardEvidenceModel(project) {
  return {
    title: project?.title,
    id: project?.id,
    worker: project?.decide?.worker,
    trigger: project?.decide?.trigger,
  };
}

export function projectCampaignEvidenceModel(campaign) {
  return { lead: campaign?.lead };
}

export function pageLoadErrorDescriptor(error, fallbackKey) {
  return { type: "danger", ...errorMessageDescriptor(error, { messageKey: fallbackKey }) };
}

export function traceLoadErrorDescriptor(error, fallbackKey) {
  return error?.message && error.messageKey !== "api.readTimedOut"
    ? { message: error.message, uncertain: error.uncertain }
    : errorMessageDescriptor(error, { messageKey: fallbackKey });
}

export function groupNotificationsByDate(items) {
  const groups = new Map();
  for (const item of items) {
    const key = formatDateKey(item.created_at);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(item);
  }
  return [...groups.entries()];
}

export function preventComposedEnterSubmit(event) {
  if (event.key === "Enter" && (event.isComposing || event.nativeEvent?.isComposing)) {
    event.preventDefault();
  }
}

export function shouldOpenVulnerabilityFromKey(event) {
  if (event.key === " ") return true;
  return event.key === "Enter" && !event.isComposing && !event.nativeEvent?.isComposing;
}

export function commonAriaLabels(t) {
  return Object.freeze({
    closeModal: t("common.closeModal"),
    closeToast: t("common.closeToast"),
    clearSearch: t("common.clearSearch"),
  });
}

export function parseHash() {
  const raw = window.location.hash.replace(/^#\/?/, "");
  if (!raw) return { page: "dashboard" };
  const [pathPart, queryPart = ""] = raw.split("?");
  const params = new URLSearchParams(queryPart);
  const search = params.get("q") || "";
  const parts = pathPart.split("/").filter(Boolean);
  if (parts[0] === "dashboard") return { page: "dashboard" };
  if (parts[0] === "projects" && parts[1]) {
    return { page: "project", projectId: decodeURIComponent(parts[1]) };
  }
  if (parts[0] === "projects") return { page: "projects" };
  if (parts[0] === "vulnerabilities")
    return { page: "vulnerabilities", view: parts[1] ? decodeURIComponent(parts[1]) : "overview", search };
  if (parts[0] === "workers") return { page: "workers" };
  if (parts[0] === "templates") return { page: "templates" };
  if (parts[0] === "audit") return { page: "audit" };
  return { page: "dashboard" };
}

export function go(hash) {
  window.location.hash = hash;
}

export function groupBy(items, keyFn) {
  const groups = new Map();
  for (const item of items) {
    const key = keyFn(item);
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(item);
  }
  return groups;
}

export function parseHintLines(text, creator = "Human") {
  return String(text || "")
    .split(/\n+/)
    .map((line) => line.trim())
    .filter(Boolean)
    .map((content) => ({ content, creator }));
}
