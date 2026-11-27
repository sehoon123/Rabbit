export function prepareSubmission(previous, body, makeKey = () => crypto.randomUUID()) {
  const signature = JSON.stringify(body);
  if (previous?.signature === signature) return previous;
  return { signature, key: makeKey() };
}

export const prepareProjectSubmission = prepareSubmission;

export function prepareProjectStatusSubmission(
  previous,
  projectId,
  status,
  projectEpoch,
  makeKey,
) {
  return prepareSubmission(previous, { projectId, status, projectEpoch }, makeKey);
}

export function validateProjectStatusResponse(project, projectId, status, expectedEpoch) {
  const epoch = project?.project_epoch;
  if (
    project?.id !== projectId
    || project?.status !== status
    || !Number.isSafeInteger(epoch)
    || epoch < 0
    || (epoch !== expectedEpoch && epoch !== expectedEpoch + 1)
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
