const PROGRESS_META = Object.freeze({
  ready: { tone: "info", messageKey: "projects.waiting" },
  running: { tone: "success", messageKey: "projects.running" },
  stopped: { tone: "neutral", messageKey: "projects.stopped" },
  completed: { tone: "success", messageKey: "projects.completed" },
});

export const INITIAL_PROJECT_DETAIL_REQUEST_STATE = Object.freeze({
  status: "idle",
  value: null,
  requestGeneration: 0,
});

export function beginProjectDetailRequest(
  previous = INITIAL_PROJECT_DETAIL_REQUEST_STATE,
  requestGeneration = previous?.requestGeneration ?? 0,
) {
  return {
    status: "loading",
    value: previous?.value ?? null,
    requestGeneration,
  };
}

export function completeProjectDetailRequest(value, requestGeneration = 0) {
  return { status: "available", value, requestGeneration };
}

export function isTerminalProjectReadStatus(status) {
  return status === 401 || status === 403 || status === 404;
}

export function failProjectDetailRequest(
  previous = INITIAL_PROJECT_DETAIL_REQUEST_STATE,
  requestGeneration = previous?.requestGeneration ?? 0,
  httpStatus = null,
) {
  return {
    status: "unavailable",
    httpStatus,
    value: isTerminalProjectReadStatus(httpStatus) ? null : previous?.value ?? null,
    requestGeneration,
  };
}

export function projectBecameInactive(previous, current) {
  return previous?.status === "active"
    && (current?.status === "stopped" || current?.status === "completed")
    && typeof previous.id === "string"
    && current.id === previous.id;
}

export function createSerialReadGate() {
  let current = null;

  return {
    get current() {
      return current;
    },
    run(read) {
      const issueRead = () => read();
      const next = (current ?? Promise.resolve()).then(issueRead, issueRead).finally(() => {
        if (current === next) current = null;
      });
      current = next;
      return next;
    },
  };
}

function projectHasWorkingStep(project) {
  const count = project?.working_step_count ?? project?.working_intent_count;
  return Number.isSafeInteger(count) && count > 0;
}

export function projectListActionBlockReason(project, action, listStale) {
  if (listStale) return { messageKey: "projects.listRefreshPending" };
  if (action === "delete" && projectHasWorkingStep(project)) {
    return { messageKey: "projects.deleteWorkingStep" };
  }
  return null;
}

export function projectSummaryProgressState(project) {
  if (project?.status === "completed") return "completed";
  if (project?.status === "stopped") return "stopped";
  if (project?.status !== "active") return null;
  const unclaimedCount = project.unclaimed_step_count ?? project.unclaimed_intent_count ?? 0;
  if (
    (project.decide !== null && project.decide !== undefined)
    || projectHasWorkingStep(project)
  ) return "running";
  if (
    project.decide_generation === 0
    || project.decision_event_pending === true
    || (Number.isSafeInteger(unclaimedCount) && unclaimedCount > 0)
  ) return "ready";
  return "running";
}

export function projectSummaryCounts(projects) {
  const byStatus = { active: 0, completed: 0, stopped: 0 };
  const byProgress = Object.fromEntries(Object.keys(PROGRESS_META).map((state) => [state, 0]));
  for (const project of projects) {
    if (Object.hasOwn(byStatus, project.status)) byStatus[project.status] += 1;
    const progress = projectSummaryProgressState(project);
    if (progress) byProgress[progress] += 1;
  }
  return { total: projects.length, byStatus, byProgress };
}

export function projectSummaryProgressMeta(t, project) {
  const state = projectSummaryProgressState(project);
  const meta = PROGRESS_META[state];
  if (!meta) return { tone: "neutral", label: project?.status || "-" };
  return { tone: meta.tone, label: t(meta.messageKey) };
}
