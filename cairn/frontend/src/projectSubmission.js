export function prepareSubmission(previous, body, makeKey = () => crypto.randomUUID()) {
  const signature = JSON.stringify(body);
  if (previous?.signature === signature) return previous;
  return { signature, key: makeKey() };
}

export const prepareProjectSubmission = prepareSubmission;

export function prepareProjectStatusSubmission(
  previous,
  projectId,
  targetStatus,
  expectedEpoch,
  makeKey = () => crypto.randomUUID(),
) {
  const signature = JSON.stringify({ projectId, targetStatus, expectedEpoch });
  if (previous?.signature === signature) return previous;
  return { projectId, targetStatus, expectedEpoch, signature, key: makeKey() };
}

export function buildProjectStatusRequest(command) {
  return {
    path: `/projects/${command.projectId}/status`,
    options: {
      method: "PUT",
      body: { status: command.targetStatus },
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
    const error = new Error("服务器响应不完整，请使用原提交重试");
    error.uncertain = true;
    throw error;
  }
  return project;
}

export function projectIdFromCreation(detail) {
  const projectId = detail?.project?.id;
  if (typeof projectId !== "string" || !projectId) {
    throw new Error("项目已提交，但响应不完整；请使用原提交重试");
  }
  return projectId;
}
