import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");


test("project workspace renders authoritative blocked lifecycle and separate retry approvals", () => {
  assert.match(appSource, /projectWorkspaceRequests\(apiRequest, requestedProjectId\)/);
  assert.match(appSource, /lifecycle\.executions\.filter\(\(execution\) => execution\.retry_approval_required\)/);
  assert.match(appSource, /buildRetryApprovalRequest\(command\)/);
  assert.match(appSource, /validateRetryApprovalResponse\(result, command\)/);
  assert.match(appSource, /execution\.trace_available/);
  assert.match(appSource, /disabled=\{!lifecycleAuthorityAvailable \|\| !lifecycle\?\.can_resume\}/);
  assert.match(appSource, /lifecycle\.resume_blockers/);
  assert.match(appSource, /attentionRequired = lifecycle\.progress_state === "attention_required"/);
  assert.match(appSource, /lifecycle\.project_status === "stopped" \|\| attentionRequired/);
  assert.match(appSource, /mustStopBeforeApproval = lifecycle\.project_status !== "stopped"/);
  assert.match(appSource, /lifecycle\.stopBeforeApproval/);
  assert.match(appSource, /void requests\.lifecycle[\s\S]*requests\.detail/);
  assert.match(
    appSource,
    /setLifecycleRequestState\(failLifecycleRequest\(error, generation\)\)/,
  );
  assert.match(
    appSource,
    /setDetailRequestState\(completeProjectDetailRequest\(project, generation\)\)/,
  );
  assert.match(
    appSource,
    /setDetailRequestState\(\(current\) => failProjectDetailRequest\(current, generation\)\)/,
  );
  assert.match(appSource, /preserveLifecycle \? current : INITIAL_LIFECYCLE_REQUEST_STATE/);
  assert.match(
    appSource,
    /projectLifecycleAuthority\([\s\S]*detailRequestState,[\s\S]*lifecycleRequestState,[\s\S]*detailRequestGeneration\.current/,
  );
  assert.match(appSource, /currentAuthority = lifecycleAuthorityRef\.current/);
  assert.match(appSource, /resumeAuthorityRemainsCurrent\(reviewedAuthority, currentAuthority\)/);
  assert.match(appSource, /updateStatus\("active", reviewedLifecycleEpoch\)/);
  assert.match(appSource, /"operator_retry_on_resume"/);
  assert.match(appSource, /candidateCount = reviewedAuthority\.lifecycle\.auto_retry_candidate_count/);
  assert.match(appSource, /lifecycle\.resumeAutoRetryConfirmMessage/);
  assert.match(appSource, /lifecycle\.stopConfirmMessage/);
  assert.doesNotMatch(appSource, /updateStatus\(project, "active"\)/);
  assert.match(appSource, /onReviewResume=\{\(\) => go\(`#\/projects\/\$\{project\.id\}`\)\}/);
  assert.match(appSource, /authorityAvailable=\{lifecycleAuthorityAvailable\}/);
  assert.match(appSource, /replayAuthorityAvailable=\{lifecycleViewAuthorityAvailable\}/);
  assert.match(appSource, /!authorityAvailable \|\| mustStopBeforeApproval/);
  assert.match(appSource, /!replayAuthorityAvailable[\s\S]*command\.projectId !== lifecycle\.project_id/);
  assert.match(appSource, /pendingReceiptRetries\.map\(\(command\)/);
  assert.match(appSource, /createRetryApprovalController/);
  assert.match(appSource, /retryApprovalController\.getProject\(actorId, projectId\)/);
  assert.match(appSource, /onRetryPendingApproval\(command\)/);
  assert.match(appSource, /activeReviewPending = lifecycle\.project_status === "active"/);
  assert.match(appSource, /lifecycle\.activeReviewHelp/);
  assert.match(appSource, /lifecycle\.activeReviewBlockedHelp/);
  assert.match(appSource, /activeReviewPending && canDeclineRetry\(execution\)/);
  assert.match(appSource, /onAbandonRetry\(execution\)/);
  assert.match(appSource, /const abandonInterruptedStep = async/);
  assert.match(appSource, /retryDeclineAuthorityRef\.current = null/);
  assert.match(appSource, /reviewedAuthority = retryDeclineAuthorityRef\.current\?\.\(renderedExecution\)/);
  assert.match(appSource, /currentAuthority = retryDeclineAuthorityRef\.current\?\.\(renderedExecution\)/);
  assert.match(appSource, /retryDeclineAuthorityRemainsCurrent\(reviewedAuthority, currentAuthority\)/);
  assert.match(appSource, /steps\/\$\{reviewedAuthority\.stepId\}\/retry-decline/);
  assert.match(appSource, /"X-Rabbit-Expected-Project-Epoch": String\(currentAuthority\.projectEpoch\)/);
  assert.match(appSource, /"X-Rabbit-Execution-Id": reviewedAuthority\.executionId/);
  assert.match(appSource, /"X-Rabbit-Generation": String\(reviewedAuthority\.generation\)/);
  assert.doesNotMatch(appSource, /body: \{ abandoned: true \}/);
  assert.match(appSource, /onAbandonRetry=\{abandonInterruptedStep\}/);
  assert.match(appSource, /pendingRetryApprovalCanReplay\(renderedCommand, authority\)/);
  assert.match(appSource, /const authority = lifecycleViewAuthorityRef\.current/);
  assert.match(
    appSource,
    /projectLifecycleViewAuthority\([\s\S]*detailRequestState,[\s\S]*lifecycleRequestState,[\s\S]*detailRequestGeneration\.current/,
  );
  assert.doesNotMatch(appSource, /authority\.projectEpoch !== renderedCommand\.expectedEpoch/);
  assert.match(appSource, /retryPendingApproval/);
  assert.match(appSource, /isRetryApprovalReceiptUnverifiable\(error\)/);
  assert.match(appSource, /isDefinitiveRetryApprovalError\(error\)/);
  assert.match(appSource, /lifecycleUnavailable && !lifecycle/);
});


test("Pi context window is the only optional rendered Pi CLI model field", () => {
  assert.match(
    appSource,
    /required=\{draft\.type !== "mock" && key !== "PI_MODEL_CONTEXT_WINDOW"\}/,
  );
});
