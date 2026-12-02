import { errorMessageDescriptor } from "./i18n/core.js";
import { parseHintLines } from "./utils.js";

export function projectStatusUpdatedToast() {
  return { type: "success", messageKey: "shell.projectStatusUpdated" };
}

export function projectStatusSessionExpiredToast() {
  return { type: "danger", messageKey: "shell.sessionExpired" };
}

export function projectStatusErrorToast(error) {
  return {
    type: "danger",
    ...errorMessageDescriptor(error),
    ...(!error?.messageKey && !error?.message ? { messageKey: "common.operationFailed" } : {}),
  };
}

export function prepareSubmission(previous, body, makeKey = () => crypto.randomUUID()) {
  const signature = JSON.stringify(body);
  if (previous?.signature === signature) return previous;
  return { signature, key: makeKey() };
}

export const prepareProjectSubmission = prepareSubmission;

export function buildProjectCreateBody(form) {
  return {
    title: form.title,
    origin: form.origin,
    goal: form.goal,
    hints: parseHintLines(form.hints),
  };
}

export function buildProjectHintRequest(projectId, content, submissionKey) {
  return {
    path: `/projects/${projectId}/hints`,
    options: {
      method: "POST",
      body: { content, creator: "Human" },
      headers: { "Idempotency-Key": submissionKey },
      receiptBacked: true,
    },
  };
}

// Persisted evidence seed from the original workflow; presentation locale must not change it.
export const PROJECT_REOPEN_DESCRIPTION_SEED = "补充验证或重新探索";

export function createTextActionDraftController(defaultValue = "", makeKey) {
  let text = defaultValue;
  let pendingSubmission = null;
  return {
    getText: () => text,
    setText: (nextText) => {
      text = nextText;
    },
    prepare: () => {
      pendingSubmission = prepareSubmission(pendingSubmission, { text }, makeKey);
      return { text, submission: pendingSubmission };
    },
  };
}

export function buildProjectReopenRequest(projectId, description) {
  return {
    path: `/projects/${projectId}/reopen`,
    options: {
      method: "POST",
      body: { description, creator: "Human" },
    },
  };
}

export function prepareProjectStatusSubmission(
  previous,
  actorId,
  projectId,
  targetStatus,
  expectedEpoch,
  makeKey = () => crypto.randomUUID(),
  interruptionPolicy = null,
) {
  const signature = JSON.stringify({
    actorId, projectId, targetStatus, expectedEpoch, interruptionPolicy,
  });
  if (previous?.signature === signature) return previous;
  return {
    actorId,
    projectId,
    targetStatus,
    expectedEpoch,
    interruptionPolicy,
    signature,
    key: makeKey(),
  };
}

export function buildProjectStatusRequest(command) {
  const body = { status: command.targetStatus };
  if (command.interruptionPolicy !== null) {
    body.interruption_policy = command.interruptionPolicy;
  }
  return {
    path: `/projects/${command.projectId}/status`,
    options: {
      method: "PUT",
      body,
      headers: {
        "Idempotency-Key": command.key,
        "X-Rabbit-Expected-Project-Epoch": String(command.expectedEpoch),
      },
      receiptBacked: true,
    },
  };
}

export function validateProjectStatusResponse(project, command) {
  const epoch = project?.project_epoch;
  if (
    project?.id !== command.projectId
    || project?.status !== command.targetStatus
    || !Number.isSafeInteger(epoch)
    || epoch !== command.expectedEpoch + 1
  ) {
    const error = new Error();
    error.messageKey = "api.incompleteReceipt";
    error.messageParams = {};
    error.uncertain = true;
    throw error;
  }
  return project;
}

export function isDefinitiveProjectStatusError(error) {
  return error?.status >= 400
    && error.status < 500
    && error.status !== 401
    && error.status !== 403;
}

function projectStatusRegistryKey(actorId, projectId) {
  return JSON.stringify([actorId, projectId]);
}

export function createProjectStatusRefreshRegistry(onChange = () => {}) {
  let sequence = 0;
  const latestByActor = new Map();
  const latestConfirmationByActor = new Map();
  const latestByActorProject = new Map();

  const publish = (actorId, projectId, { confirmed = false } = {}) => {
    sequence += 1;
    latestByActor.set(actorId, sequence);
    if (confirmed) latestConfirmationByActor.set(actorId, sequence);
    latestByActorProject.set(projectStatusRegistryKey(actorId, projectId), sequence);
    onChange();
    return sequence;
  };

  return {
    getActorSequence: (actorId) => latestByActor.get(actorId) || 0,
    getActorConfirmationSequence: (actorId) => latestConfirmationByActor.get(actorId) || 0,
    getProjectSequence: (actorId, projectId) =>
      latestByActorProject.get(projectStatusRegistryKey(actorId, projectId)) || 0,
    publish,
  };
}

export function createProjectStatusController(onChange = () => {}) {
  const pendingByActorProject = new Map();
  const inFlightByActorProject = new Map();

  const getPending = (actorId, projectId) =>
    pendingByActorProject.get(projectStatusRegistryKey(actorId, projectId));

  const isInFlight = (actorId, projectId) =>
    inFlightByActorProject.has(projectStatusRegistryKey(actorId, projectId));

  const create = (
    actorId,
    projectId,
    targetStatus,
    expectedEpoch,
    makeKey,
    interruptionPolicy = null,
  ) => {
    const registryKey = projectStatusRegistryKey(actorId, projectId);
    if (pendingByActorProject.has(registryKey)) return null;
    const command = prepareProjectStatusSubmission(
      null,
      actorId,
      projectId,
      targetStatus,
      expectedEpoch,
      makeKey,
      interruptionPolicy,
    );
    pendingByActorProject.set(registryKey, command);
    onChange();
    return command;
  };

  const clear = (command) => {
    const registryKey = projectStatusRegistryKey(command.actorId, command.projectId);
    if (pendingByActorProject.get(registryKey) !== command) return false;
    pendingByActorProject.delete(registryKey);
    onChange();
    return true;
  };

  const discard = (actorId, projectId) => {
    const registryKey = projectStatusRegistryKey(actorId, projectId);
    if (!pendingByActorProject.has(registryKey)) return false;
    pendingByActorProject.delete(registryKey);
    onChange();
    return true;
  };

  const submit = async (actorId, command, send) => {
    const registryKey = projectStatusRegistryKey(command.actorId, command.projectId);
    if (
      command.actorId !== actorId
      || pendingByActorProject.get(registryKey) !== command
      || inFlightByActorProject.has(registryKey)
    ) {
      return { started: false };
    }

    inFlightByActorProject.set(registryKey, command);
    onChange();
    try {
      const result = validateProjectStatusResponse(
        await send(buildProjectStatusRequest(command)),
        command,
      );
      clear(command);
      return { started: true, result };
    } catch (error) {
      if (isDefinitiveProjectStatusError(error)) clear(command);
      throw error;
    } finally {
      if (inFlightByActorProject.get(registryKey) === command) {
        inFlightByActorProject.delete(registryKey);
        onChange();
      }
    }
  };

  return { clear, create, discard, getPending, isInFlight, submit };
}

export function projectIdFromCreation(detail) {
  const projectId = detail?.project?.id;
  if (typeof projectId !== "string" || !projectId) {
    const error = new Error();
    error.messageKey = "api.incompleteReceipt";
    throw error;
  }
  return projectId;
}
