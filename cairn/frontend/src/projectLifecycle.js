const PROGRESS_META = Object.freeze({
  ready: { tone: "info", messageKey: "lifecycle.ready" },
  running: { tone: "success", messageKey: "lifecycle.running" },
  attention_required: { tone: "danger", messageKey: "lifecycle.attentionRequired" },
  stopped: { tone: "neutral", messageKey: "lifecycle.stopped" },
  completed: { tone: "success", messageKey: "lifecycle.completed" },
});

export const LIFECYCLE_BLOCKER_MESSAGE_KEYS = Object.freeze({
  legacy_protocol: "lifecycle.blocker.legacyProtocol",
  active_execution: "lifecycle.blocker.activeExecution",
  uncertain_execution: "lifecycle.blocker.uncertainExecution",
  cleanup_unconfirmed: "lifecycle.blocker.cleanupUnconfirmed",
  reconciliation_required: "lifecycle.blocker.reconciliationRequired",
});

export const INITIAL_LIFECYCLE_REQUEST_STATE = Object.freeze({
  status: "idle",
  value: null,
  error: null,
  requestGeneration: 0,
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

export function beginLifecycleRequest(
  previous = INITIAL_LIFECYCLE_REQUEST_STATE,
  requestGeneration = previous?.requestGeneration ?? 0,
) {
  const value = previous?.status === "available" || previous?.status === "loading"
    ? previous.value
    : null;
  return { status: "loading", value, error: null, requestGeneration };
}

export function completeLifecycleRequest(value, requestGeneration = 0) {
  return { status: "available", value, error: null, requestGeneration };
}

export function failLifecycleRequest(error, requestGeneration = 0) {
  return {
    status: "unavailable",
    value: null,
    error: typeof error?.message === "string" && error.message ? error.message : null,
    requestGeneration,
  };
}

const PROJECT_STATUSES = new Set(["active", "stopped", "completed"]);
const PROGRESS_STATES = new Set([
  "ready", "running", "attention_required", "stopped", "completed",
]);
const EXECUTION_KINDS = new Set(["decide", "execute"]);
const EXECUTION_STATUSES = new Set([
  "claimed", "running", "succeeded", "failed", "rejected", "cancelled",
  "expired", "uncertain",
]);
const CLEANUP_RESOLUTIONS = new Set([
  "trusted_supervisor", "host_reboot_attestation", "process_absence_attestation", "unresolved",
]);
const INTERRUPTION_POLICIES = new Set(["manual", "operator_retry_on_resume"]);
const LIFECYCLE_BLOCKERS = new Set(Object.keys(LIFECYCLE_BLOCKER_MESSAGE_KEYS));
const AVAILABILITY_BLOCKERS = new Set([
  "project_review_required", "reconciliation_required", "retired_by_goal",
  "invalid_step_goal_reference", "no_admissible_frontier",
]);
const EXECUTION_BLOCKERS = new Set([
  "active_execution", "uncertain_execution", "cleanup_unconfirmed", "reconciliation_required",
]);
const FAILURE_EXECUTION_STATUSES = new Set([
  "failed", "rejected", "cancelled", "expired", "uncertain",
]);
const EXECUTION_BACKED_BLOCKERS = [
  "active_execution", "uncertain_execution", "cleanup_unconfirmed",
];

function isNonEmptyString(value) {
  return typeof value === "string" && value.length > 0;
}

function hasValidBlockers(value) {
  return Array.isArray(value)
    && new Set(value).size === value.length
    && value.every((item) => LIFECYCLE_BLOCKERS.has(item));
}

function hasValidExecutionBlockers(value) {
  return Array.isArray(value)
    && new Set(value).size === value.length
    && value.every((item) => EXECUTION_BLOCKERS.has(item));
}

function executionBlockersAreConsistent(execution) {
  const blockers = new Set(execution.blockers);
  const isActive = execution.status === "claimed" || execution.status === "running";
  const retryRequired = execution.retry_approval_required;
  const interruptedExecute = execution.kind === "execute"
    && (execution.status === "cancelled" || execution.status === "expired")
    && isNonEmptyString(execution.step_id);
  const autoRetry = execution.auto_retry_on_resume ?? false;
  const cleanupResolution = execution.cleanup_resolution
    ?? (execution.cleanup_confirmed ? "trusted_supervisor" : "unresolved");
  return (
    execution.cleanup_confirmed === (cleanupResolution === "trusted_supervisor")
    && blockers.has("active_execution") === isActive
    && blockers.has("uncertain_execution") === (execution.status === "uncertain")
    && blockers.has("cleanup_unconfirmed") === (!isActive && cleanupResolution === "unresolved")
    && blockers.has("reconciliation_required") === retryRequired
    && !(retryRequired && autoRetry)
    && !(
      execution.step_abandoned === true
      && (
        retryRequired
        || autoRetry
        || execution.retry_decline_allowed === true
      )
    )
    && (
      execution.step_abandoned !== true
      || isNonEmptyString(execution.step_id)
    )
    && (
      execution.step_reconciliation_required !== true
      || isNonEmptyString(execution.step_id)
    )
    && (
      execution.retry_decline_allowed !== true
      || (
        retryRequired
        && execution.step_reconciliation_required === true
        && execution.step_abandoned === false
        && !autoRetry
      )
    )
    && (
      execution.retire_allowed !== true
      || (
        interruptedExecute
        && execution.step_reconciliation_required === true
        && execution.step_abandoned === false
        && execution.generation >= 1 && execution.generation < Number.MAX_SAFE_INTEGER
        && !retryRequired && !autoRetry
        && cleanupResolution !== "unresolved"
      )
    )
    && (
      !retryRequired
      || execution.step_reconciliation_required !== false
    )
    && (
      !(retryRequired || autoRetry)
      || (
        interruptedExecute
        && execution.generation <= Number.MAX_SAFE_INTEGER - 2
        && (
          !autoRetry
          || (
            execution.status === "cancelled"
            && execution.reason === "project_stopped"
            && execution.cleanup_confirmed
          )
        )
      )
    )
  );
}

export function projectReviewRequired(lifecycle) {
  return lifecycle?.availability_blockers?.includes("project_review_required") === true;
}

export function validateProjectLifecyclePayload(value, projectId) {
  const validExecution = (execution) => (
    execution !== null
    && typeof execution === "object"
    && isNonEmptyString(execution.execution_id)
    && EXECUTION_KINDS.has(execution.kind)
    && (execution.step_id === null || isNonEmptyString(execution.step_id))
    && (execution.step_description === null || typeof execution.step_description === "string")
    && (
      execution.step_abandoned === undefined
      || typeof execution.step_abandoned === "boolean"
    )
    && (
      execution.step_reconciliation_required === undefined
      || typeof execution.step_reconciliation_required === "boolean"
    )
    && (
      execution.retry_decline_allowed === undefined
      || typeof execution.retry_decline_allowed === "boolean"
    )
    && (execution.retire_allowed === undefined || typeof execution.retire_allowed === "boolean")
    && isNonEmptyString(execution.worker)
    && Number.isSafeInteger(execution.generation)
    && execution.generation >= 0
    && EXECUTION_STATUSES.has(execution.status)
    && (execution.reason === null || typeof execution.reason === "string")
    && typeof execution.cleanup_confirmed === "boolean"
    && (
      execution.cleanup_resolution === undefined
      || CLEANUP_RESOLUTIONS.has(execution.cleanup_resolution)
    )
    && typeof execution.trace_available === "boolean"
    && hasValidExecutionBlockers(execution.blockers)
    && typeof execution.retry_approval_required === "boolean"
    && (
      execution.auto_retry_on_resume === undefined
      || typeof execution.auto_retry_on_resume === "boolean"
    )
    && executionBlockersAreConsistent(execution)
  );
  const structurallyValid = (
    value !== null
    && typeof value === "object"
    && value.project_id === projectId
    && PROJECT_STATUSES.has(value.project_status)
    && Number.isSafeInteger(value.project_epoch)
    && value.project_epoch >= 0
    && PROGRESS_STATES.has(value.progress_state)
    && typeof value.can_resume === "boolean"
    && (
      value.autonomous_work_available === undefined
      || typeof value.autonomous_work_available === "boolean"
    )
    && (
      value.interruption_policy === undefined
      || value.interruption_policy === null
      || INTERRUPTION_POLICIES.has(value.interruption_policy)
    )
    && (
      value.auto_retry_candidate_count === undefined
      || (
        Number.isSafeInteger(value.auto_retry_candidate_count)
        && value.auto_retry_candidate_count >= 0
      )
    )
    && hasValidBlockers(value.resume_blockers)
    && (
      value.availability_blockers === undefined
      || (
        Array.isArray(value.availability_blockers)
        && new Set(value.availability_blockers).size === value.availability_blockers.length
        && value.availability_blockers.every((blocker) => AVAILABILITY_BLOCKERS.has(blocker))
      )
    )
    && Array.isArray(value.executions)
    && value.executions.every(validExecution)
  );
  if (!structurallyValid) {
    throw new Error("invalid project lifecycle response");
  }

  if (
    value.project_status !== "active"
    && value.executions.some((execution) => execution.retry_decline_allowed === true)
  ) {
    throw new Error("invalid project lifecycle response");
  }

  const projectBlockers = new Set(value.resume_blockers);
  const executionIds = new Set();
  const stepProjection = new Map();
  for (const execution of value.executions) {
    if (execution.retire_allowed === true && (
      value.project_status !== "stopped"
      || value.project_epoch === 0
      || !projectBlockers.has("reconciliation_required")
    )) {
      throw new Error("invalid project lifecycle response");
    }
    if (executionIds.has(execution.execution_id)) {
      throw new Error("invalid project lifecycle response");
    }
    executionIds.add(execution.execution_id);
    if (execution.blockers.some((blocker) => !projectBlockers.has(blocker))) {
      throw new Error("invalid project lifecycle response");
    }
    if (isNonEmptyString(execution.step_id)) {
      const previous = stepProjection.get(execution.step_id) ?? {};
      for (const field of ["step_abandoned", "step_reconciliation_required"]) {
        if (
          typeof execution[field] === "boolean"
          && typeof previous[field] === "boolean"
          && previous[field] !== execution[field]
        ) {
          throw new Error("invalid project lifecycle response");
        }
        if (typeof execution[field] === "boolean") {
          previous[field] = execution[field];
        }
      }
      stepProjection.set(execution.step_id, previous);
    }
  }
  const autoRetryCandidateCount = value.auto_retry_candidate_count ?? 0;
  const projectedAutoRetryCount = value.executions.filter(
    (execution) => execution.auto_retry_on_resume === true,
  ).length;
  if (
    autoRetryCandidateCount !== projectedAutoRetryCount
    || (
      autoRetryCandidateCount > 0
      && (
        value.interruption_policy !== "operator_retry_on_resume"
        || !value.can_resume
      )
    )
    || (value.interruption_policy === "manual" && autoRetryCandidateCount !== 0)
  ) {
    throw new Error("invalid project lifecycle response");
  }
  for (const blocker of EXECUTION_BACKED_BLOCKERS) {
    const projectedFromExecution = value.executions.some(
      (execution) => execution.blockers.includes(blocker),
    );
    if (projectBlockers.has(blocker) !== projectedFromExecution) {
      throw new Error("invalid project lifecycle response");
    }
  }

  const reviewRequired = projectReviewRequired(value);
  const canResume = value.project_status === "stopped" && projectBlockers.size === 0 && !reviewRequired;
  const projectionSemanticsKnown = (
    typeof value.autonomous_work_available === "boolean"
    && value.executions.every((execution) => (
      typeof execution.step_abandoned === "boolean"
      && typeof execution.step_reconciliation_required === "boolean"
    ))
  );
  const passiveBlockers = new Set(["active_execution"]);
  if (value.project_status === "active") {
    passiveBlockers.add("cleanup_unconfirmed");
    if (value.autonomous_work_available === true) {
      passiveBlockers.add("reconciliation_required");
    }
  }
  const executionFailureNeedsAttention = value.executions.some((execution) => (
    FAILURE_EXECUTION_STATUSES.has(execution.status)
    && execution.step_abandoned !== true
    && (
      value.project_status !== "active"
      || execution.status === "uncertain"
      || (
        isNonEmptyString(execution.step_id)
        && !(
          projectionSemanticsKnown
            ? execution.step_reconciliation_required
            : execution.blockers.includes("reconciliation_required")
        )
      )
    )
  ));
  const stalledActiveProject = (
    projectionSemanticsKnown
    && value.project_status === "active"
    && value.autonomous_work_available === false
  );
  const attentionRequired = (
    value.resume_blockers.some((blocker) => !passiveBlockers.has(blocker))
    || (projectBlockers.has("active_execution") && value.project_status !== "active")
    || executionFailureNeedsAttention
    || stalledActiveProject
  );
  const legacyCleanupNeedsAttention = value.executions.some((execution) => (
    execution.blockers.includes("cleanup_unconfirmed")
    && (
      value.project_status !== "active"
      || execution.status !== "succeeded"
    )
  ));
  const legacyAttentionRequired = (
    value.resume_blockers.some((blocker) => !(
      value.project_status === "active"
      && ["active_execution", "cleanup_unconfirmed"].includes(blocker)
    ))
    || (projectBlockers.has("active_execution") && value.project_status !== "active")
    || executionFailureNeedsAttention
    || legacyCleanupNeedsAttention
  );
  const effectiveAttentionRequired = reviewRequired || (
    projectionSemanticsKnown ? attentionRequired : legacyAttentionRequired
  );
  const expectedProgress = effectiveAttentionRequired
    ? "attention_required"
    : value.project_status === "completed"
      ? "completed"
      : value.project_status === "stopped"
        ? "stopped"
        : null;
  const progressMatches = expectedProgress === null
    ? value.progress_state === "ready" || value.progress_state === "running"
    : value.progress_state === expectedProgress;
  if (
    value.can_resume !== canResume || !progressMatches
    || (reviewRequired && value.autonomous_work_available !== false)
  ) {
    throw new Error("invalid project lifecycle response");
  }
  return value;
}

export function lifecycleMatchesProjectView(project, lifecycle) {
  return Boolean(
    project
    && lifecycle
    && project.id === lifecycle.project_id
    && PROJECT_STATUSES.has(project.status)
    && project.status === lifecycle.project_status
    && Number.isSafeInteger(project.project_epoch)
    && project.project_epoch >= 0
    && project.project_epoch === lifecycle.project_epoch
  );
}

export function lifecycleMatchesProjectSnapshot(project, lifecycle) {
  return lifecycleMatchesProjectView(project, lifecycle)
    && project.status === "stopped";
}

export function hasCurrentProjectDetail(detailRequestState, routeProjectId, latestRequestGeneration) {
  return detailRequestState?.status === "available"
    && detailRequestState.requestGeneration === latestRequestGeneration
    && detailRequestState.value?.project?.id === routeProjectId;
}

export function projectDetailMatchesLifecycle(
  detailRequestState,
  lifecycle,
  routeProjectId,
  latestRequestGeneration,
) {
  return hasCurrentProjectDetail(detailRequestState, routeProjectId, latestRequestGeneration)
    && lifecycleMatchesProjectView(detailRequestState.value?.project, lifecycle);
}

export function projectBecameInactive(previous, current) {
  return previous?.status === "active"
    && (current?.status === "stopped" || current?.status === "completed")
    && isNonEmptyString(previous.id)
    && current.id === previous.id
    && Number.isSafeInteger(previous.project_epoch)
    && previous.project_epoch >= 0
    && Number.isSafeInteger(current.project_epoch)
    && current.project_epoch > previous.project_epoch;
}

export function projectLifecycleViewAuthority(
  detailRequestState,
  lifecycleRequestState,
  routeProjectId,
  latestRequestGeneration = lifecycleRequestState?.requestGeneration,
) {
  const lifecycle = lifecycleRequestState?.value;
  if (
    lifecycleRequestState?.status !== "available"
    || lifecycleRequestState.requestGeneration !== latestRequestGeneration
    || !projectDetailMatchesLifecycle(
      detailRequestState, lifecycle, routeProjectId, latestRequestGeneration,
    )
  ) return null;
  return {
    projectId: routeProjectId,
    projectEpoch: lifecycle.project_epoch,
    lifecycle,
  };
}

export function projectLifecycleAuthority(
  detailRequestState,
  lifecycleRequestState,
  routeProjectId,
  latestRequestGeneration = lifecycleRequestState?.requestGeneration,
) {
  const view = projectLifecycleViewAuthority(
    detailRequestState,
    lifecycleRequestState,
    routeProjectId,
    latestRequestGeneration,
  );
  if (!view || view.lifecycle.project_status !== "stopped") return null;
  return {
    ...view,
    canResume: view.lifecycle.can_resume,
  };
}

function quarantinedStepAuthority(view, detail, execution, isAllowed) {
  if (
    !isNonEmptyString(execution?.execution_id)
    || !isNonEmptyString(execution?.step_id)
    || !Number.isSafeInteger(execution?.generation)
  ) return null;

  const lifecycleMatches = view.lifecycle.executions.filter((candidate) => (
    candidate.execution_id === execution.execution_id
    && candidate.step_id === execution.step_id
    && candidate.generation === execution.generation
    && isAllowed(candidate)
  ));
  const detailMatches = Array.isArray(detail?.steps)
    ? detail.steps.filter((step) => step?.id === execution.step_id)
    : [];
  const quarantinedStepIds = Array.isArray(detail?.reconciliation_required_step_ids)
    ? detail.reconciliation_required_step_ids
    : [];
  const step = detailMatches[0];
  if (
    lifecycleMatches.length !== 1
    || detailMatches.length !== 1
    || step.to !== null
    || step.concluded_at !== null
    || step.worker !== null
    || step.abandoned !== false
    || !quarantinedStepIds.includes(execution.step_id)
  ) return null;

  return {
    projectId: view.projectId,
    projectEpoch: view.projectEpoch,
    executionId: execution.execution_id,
    stepId: execution.step_id,
    generation: execution.generation,
  };
}

export function retryDeclineAuthority(
  detailRequestState,
  lifecycleRequestState,
  routeProjectId,
  execution,
  latestRequestGeneration = lifecycleRequestState?.requestGeneration,
) {
  const view = projectLifecycleViewAuthority(
    detailRequestState, lifecycleRequestState, routeProjectId, latestRequestGeneration,
  );
  if (view?.lifecycle.project_status !== "active") return null;
  return quarantinedStepAuthority(view, detailRequestState.value, execution, (candidate) => (
    candidate.retry_approval_required === true && candidate.retry_decline_allowed === true
  ));
}

export function retireAuthority(
  detailRequestState,
  lifecycleRequestState,
  routeProjectId,
  execution,
  latestRequestGeneration = lifecycleRequestState?.requestGeneration,
) {
  const view = projectLifecycleAuthority(
    detailRequestState, lifecycleRequestState, routeProjectId, latestRequestGeneration,
  );
  if (!view || execution?.retire_allowed !== true) return null;
  const detail = detailRequestState.value;
  if (!Array.isArray(detail.facts) || !detail.facts.some((fact) => (
    fact?.producer_execution_id === execution.execution_id && fact?.producer_step_id === execution.step_id
  ))) return null;
  return quarantinedStepAuthority(view, detail, execution, (candidate) => candidate.retire_allowed === true);
}

export function retryDeclineAuthorityRemainsCurrent(reviewed, current) {
  return Boolean(
    reviewed
    && current
    && reviewed.projectId === current.projectId
    && reviewed.projectEpoch === current.projectEpoch
    && reviewed.executionId === current.executionId
    && reviewed.stepId === current.stepId
    && reviewed.generation === current.generation
  );
}

export function resumeAuthorityRemainsCurrent(reviewed, current) {
  return Boolean(
    reviewed?.canResume
    && current?.canResume
    && reviewed.projectId === current.projectId
    && reviewed.projectEpoch === current.projectEpoch
    && (reviewed.lifecycle.auto_retry_candidate_count ?? 0)
      === (current.lifecycle.auto_retry_candidate_count ?? 0)
    && reviewed.lifecycle.interruption_policy === current.lifecycle.interruption_policy
  );
}

export function requestProjectLifecycle(request, projectId) {
  return request(`/projects/${projectId}/lifecycle`)
    .then((value) => validateProjectLifecyclePayload(value, projectId));
}

export function projectWorkspaceRequests(request, projectId) {
  return {
    detail: request(`/projects/${projectId}`),
    lifecycle: requestProjectLifecycle(request, projectId),
  };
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

function hasUnsettledExecution(lifecycle) {
  return lifecycle.resume_blockers.some((code) => (
    code === "active_execution" || code === "cleanup_unconfirmed"
  ));
}

export function workspaceExecutionActionBlocked(authority, projectId) {
  return !authority || authority.projectId !== projectId || hasUnsettledExecution(authority.lifecycle);
}

export function projectCleanupPending(project) {
  return (project?.status === "completed" || project?.status === "stopped")
    && project.execution_cleanup_pending === true;
}

function projectHasWorkingStep(project) {
  const count = project?.working_step_count ?? project?.working_intent_count;
  return Number.isSafeInteger(count) && count > 0;
}

export function projectListActionBlockReason(project, action, listStale) {
  if (listStale) return { messageKey: "projects.listRefreshPending" };
  if (projectCleanupPending(project)) return { messageKey: "lifecycle.unsettledActionBlocked" };
  if (action === "delete" && projectHasWorkingStep(project)) return { messageKey: "projects.deleteWorkingStep" };
  return null;
}

export function needsInactiveReconciliationFollowUp(lifecycle) {
  return Boolean(lifecycle
    && !hasUnsettledExecution(lifecycle)
    && !lifecycle.can_resume
    && lifecycle.resume_blockers.includes("reconciliation_required"));
}

export function shouldContinueWorkspacePolling(
  detailRequestState,
  lifecycle,
  routeProjectId,
  latestRequestGeneration,
  reconciliationAttempts = 0,
) {
  if (!projectDetailMatchesLifecycle(
    detailRequestState, lifecycle, routeProjectId, latestRequestGeneration,
  )) return true;
  return lifecycle.project_status === "active"
    || hasUnsettledExecution(lifecycle)
    || (needsInactiveReconciliationFollowUp(lifecycle) && reconciliationAttempts < 8);
}

export function lifecycleProgressMeta(t, lifecycle) {
  const value = lifecycle?.progress_state;
  const meta = PROGRESS_META[value];
  if (!meta) return { tone: "neutral", label: value || t("lifecycle.unknown") };
  return { tone: meta.tone, label: t(meta.messageKey) };
}

export function projectSummaryProgressState(project) {
  if (project?.project_review_held === true) return "attention_required";
  if (project?.execution_cleanup_pending === true) return "attention_required";
  if (project?.status === "completed") return "completed";
  if (project?.status === "stopped") return "stopped";
  if (project?.status !== "active") return null;
  const unclaimedCount = project.unclaimed_step_count ?? project.unclaimed_intent_count ?? 0;
  if (
    (project.decide !== null && project.decide !== undefined)
    || projectHasWorkingStep(project)
  ) return "running";
  const reconciliationCount = project.reconciliation_required_count ?? 0;
  const reconciliationSampleComplete = reconciliationCount === 0 || (
    Array.isArray(project.reconciliation_required_step_ids)
    && project.reconciliation_required_step_ids.length === reconciliationCount
  );
  const knowledgeRevision = project.knowledge_revision;
  const acknowledgedKnowledgeRevision = project.acknowledged_knowledge_revision;
  if (
    project.decide_generation === 0
    || project.decision_event_pending === true
    || (
      Number.isSafeInteger(knowledgeRevision)
      && Number.isSafeInteger(acknowledgedKnowledgeRevision)
      && knowledgeRevision > acknowledgedKnowledgeRevision
    )
    || (reconciliationSampleComplete && Number.isSafeInteger(unclaimedCount) && unclaimedCount > 0)
  ) return "ready";
  return "attention_required";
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
  const progressState = projectSummaryProgressState(project);
  return lifecycleProgressMeta(t, { progress_state: progressState });
}

export function prepareRetryApprovalSubmission(
  previous,
  actorId,
  projectId,
  stepId,
  executionId,
  reviewedGeneration,
  note,
  expectedEpoch,
  makeKey = () => crypto.randomUUID(),
) {
  const expectedResultGeneration = reviewedGeneration + 2;
  const signature = JSON.stringify({
    actorId,
    projectId,
    stepId,
    executionId,
    reviewedGeneration,
    note,
    expectedEpoch,
  });
  if (previous?.signature === signature) return previous;
  return {
    actorId,
    projectId,
    stepId,
    executionId,
    reviewedGeneration,
    expectedResultGeneration,
    note,
    expectedEpoch,
    signature,
    key: makeKey(),
  };
}

export function retryApprovalCommandMatchesExecution(command, execution) {
  return Boolean(
    command
    && execution
    && execution.retry_approval_required
    && command.stepId === execution.step_id
    && command.executionId === execution.execution_id
    && command.reviewedGeneration === execution.generation
  );
}

export function pendingRetryApprovalCanReplay(command, authority) {
  return Boolean(
    command
    && authority
    && command.projectId === authority.projectId
  );
}

export function pendingRetryApprovalCommands(lifecycle, approvalCommands) {
  // On hold there is no inline approval form; even matching commands need a receipt card.
  const retryExecutions = !projectReviewRequired(lifecycle) && Array.isArray(lifecycle?.executions)
    ? lifecycle.executions
    : [];
  return Object.values(approvalCommands || {}).filter(
    (command) => command && !retryExecutions.some(
      (execution) => retryApprovalCommandMatchesExecution(command, execution),
    ),
  );
}

function retryApprovalRegistryKey(actorId, projectId, stepId) {
  return JSON.stringify([actorId, projectId, stepId]);
}

export function createRetryApprovalController(onChange = () => {}) {
  const pending = new Map();
  const inFlight = new Map();

  const getPending = (actorId, projectId, stepId) =>
    pending.get(retryApprovalRegistryKey(actorId, projectId, stepId));

  const projectEntries = (source, actorId, projectId) => {
    const entries = [];
    for (const command of source.values()) {
      if (command.actorId === actorId && command.projectId === projectId) {
        entries.push([command.stepId, command]);
      }
    }
    return Object.fromEntries(entries);
  };

  const put = (command) => {
    const key = retryApprovalRegistryKey(command.actorId, command.projectId, command.stepId);
    const current = pending.get(key);
    if (current) return current.signature === command.signature ? current : null;
    pending.set(key, command);
    onChange();
    return command;
  };

  const clear = (command) => {
    const key = retryApprovalRegistryKey(command.actorId, command.projectId, command.stepId);
    if (pending.get(key) !== command) return false;
    pending.delete(key);
    onChange();
    return true;
  };

  const begin = (command) => {
    const key = retryApprovalRegistryKey(command.actorId, command.projectId, command.stepId);
    if (pending.get(key) !== command || inFlight.has(key)) return false;
    inFlight.set(key, command);
    onChange();
    return true;
  };

  const finish = (command) => {
    const key = retryApprovalRegistryKey(command.actorId, command.projectId, command.stepId);
    if (inFlight.get(key) !== command) return false;
    inFlight.delete(key);
    onChange();
    return true;
  };

  return {
    begin,
    clear,
    finish,
    getPending,
    getProject: (actorId, projectId) => projectEntries(pending, actorId, projectId),
    getProjectInFlight: (actorId, projectId) => {
      const commands = projectEntries(inFlight, actorId, projectId);
      return Object.fromEntries(Object.keys(commands).map((stepId) => [stepId, true]));
    },
    put,
  };
}

export function buildRetryApprovalRequest(command) {
  return {
    path: `/projects/${command.projectId}/steps/${command.stepId}/retry-approval`,
    options: {
      method: "POST",
      body: { note: command.note },
      headers: {
        "Idempotency-Key": command.key,
        "X-Rabbit-Expected-Project-Epoch": String(command.expectedEpoch),
        "X-Rabbit-Execution-Id": command.executionId,
        "X-Rabbit-Generation": String(command.reviewedGeneration),
      },
      receiptBacked: true,
    },
  };
}

export function isRetryApprovalReceiptUnverifiable(error) {
  return error?.status === 409
    && error?.payload?.detail?.code === "reconciliation_receipt_unverifiable";
}

export function isDefinitiveRetryApprovalError(error) {
  return error?.status >= 400
    && error.status < 500
    && error.status !== 401
    && error.status !== 403
    && !isRetryApprovalReceiptUnverifiable(error);
}

export function validateRetryApprovalResponse(response, command) {
  if (
    response?.project_id !== command.projectId
    || response?.step_id !== command.stepId
    || response?.disposition !== "retry_safe"
    || !isNonEmptyString(command.executionId)
    || response?.execution_id !== command.executionId
    || !Number.isSafeInteger(command.expectedResultGeneration)
    || command.expectedResultGeneration < 1
    || response?.generation !== command.expectedResultGeneration
    || !Number.isSafeInteger(response?.event_seq)
    || response.event_seq < 1
  ) {
    const error = new Error();
    error.messageKey = "api.incompleteReceipt";
    error.messageParams = {};
    error.uncertain = true;
    throw error;
  }
  return response;
}
