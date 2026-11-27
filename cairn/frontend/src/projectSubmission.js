export function prepareSubmission(previous, body, makeKey = () => crypto.randomUUID()) {
  const signature = JSON.stringify(body);
  if (previous?.signature === signature) return previous;
  return { signature, key: makeKey() };
}

export const prepareProjectSubmission = prepareSubmission;

export function projectIdFromCreation(detail) {
  const projectId = detail?.project?.id;
  if (typeof projectId !== "string" || !projectId) {
    throw new Error("项目已提交，但响应不完整；请使用原提交重试");
  }
  return projectId;
}
