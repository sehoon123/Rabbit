import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { setImmediate } from "node:timers/promises";

import { errorMessageDescriptor } from "./i18n/core.js";
import * as projectLifecycle from "./projectLifecycle.js";
import { startSerialRefresh } from "./traceRefresh.js";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
const workspaceSource = appSource.slice(
  appSource.indexOf("function ProjectWorkspace("), appSource.indexOf("export function GraphCanvas("),
);
const projectsSource = appSource.slice(
  appSource.indexOf("function ProjectsPage("), appSource.indexOf("function ProjectCard("),
);
const cardSource = appSource.slice(
  appSource.indexOf("function ProjectCard("), appSource.indexOf("function NewProjectModal("),
);


test("project workspace renders authoritative blocked lifecycle and separate retry approvals", () => {
  const loadSource = workspaceSource.slice(
    workspaceSource.indexOf("const load = useCallback"),
    workspaceSource.indexOf("const loadExecutionTraces = useCallback"),
  );
  assert.match(loadSource, /return workspaceReadGate\.run\(async \(\) =>/);
  assert.match(loadSource, /const requests = projectWorkspaceRequests\(requestProjectRead, requestedProjectId\)/);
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
  assert.match(loadSource, /const lifecycleRead = requests\.lifecycle[\s\S]*await requests\.detail[\s\S]*await lifecycleRead/);
  assert.match(
    appSource,
    /setLifecycleRequestState\(failLifecycleRequest\(error, generation\)\)/,
  );
  assert.match(
    appSource,
    /setDetailRequestState\(completeProjectDetailRequest\(projectDetail, generation\)\)/,
  );
  assert.match(
    appSource,
    /setDetailRequestState\(\(current\) => failProjectDetailRequest\(current, generation, error\?\.status\)\)/,
  );
  assert.match(appSource, /preserveLifecycle \? current : INITIAL_LIFECYCLE_REQUEST_STATE/);
  assert.match(
    appSource,
    /projectLifecycleAuthority\([\s\S]*detailRequestState,[\s\S]*lifecycleForSubmission,[\s\S]*detailRequestGeneration\.current/,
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
    /projectLifecycleViewAuthority\([\s\S]*detailRequestState,[\s\S]*lifecycleForSubmission,[\s\S]*detailRequestGeneration\.current/,
  );
  assert.doesNotMatch(appSource, /authority\.projectEpoch !== renderedCommand\.expectedEpoch/);
  assert.match(appSource, /retryPendingApproval/);
  assert.match(appSource, /isRetryApprovalReceiptUnverifiable\(error\)/);
  assert.match(appSource, /isDefinitiveRetryApprovalError\(error\)/);
  assert.match(appSource, /lifecycleUnavailable && !lifecycle/);
});


test("workspace polling starts without initial detail and recovers through the full read gate", () => {
  const inactiveRead = workspaceSource.slice(
    workspaceSource.indexOf("const refreshInactiveLifecycle = useCallback"),
    workspaceSource.indexOf("const viewedStatus ="),
  );
  const statusPoll = workspaceSource.slice(
    workspaceSource.indexOf("const viewedStatus ="), workspaceSource.indexOf("const currentStatus = viewedStatus"),
  );
  const startup = statusPoll.slice(0, statusPoll.indexOf("const stop = startSerialRefresh"));
  assert.match(startup, /if \(loading \|\| \(pendingStatusSubmission && viewedProjectId === projectId && !detailUnavailable\)\) \{\s*return undefined;/);
  assert.doesNotMatch(startup, /viewedProjectId !== projectId/);
  assert.match(inactiveRead, /return workspaceReadGate\.run\(async \(\) =>/);
  assert.match(inactiveRead, /await requestProjectLifecycle\(requestProjectRead, projectId\)/);
  assert.match(statusPoll, /const inFlight = workspaceReadGate\.current;\s*if \(inFlight\) \{\s*await inFlight;/);
  assert.match(statusPoll, /if \(viewedStatus === "active" \|\| !hasCurrentProjectDetail\(\s*detailRequestStateRef\.current, projectId, detailRequestGeneration\.current,\s*\)\) \{\s*await load\(\{ refreshOverview: false, silent: true \}\);\s*return true;/);
  assert.match(statusPoll, /const value = await refreshInactiveLifecycle\(\);/);
  assert.match(statusPoll, /if \(value && !projectDetailMatchesLifecycle\([\s\S]*?await load\(\{ refreshOverview: false, silent: true \}\);/);
  assert.match(statusPoll, /const keepPolling = shouldContinueWorkspacePolling\([\s\S]*?return keepPolling;/);
});


test("a gated silent detail read catches up the overview once on an inactive transition", () => {
  const loadSource = workspaceSource.slice(
    workspaceSource.indexOf("const load = useCallback"),
    workspaceSource.indexOf("const loadExecutionTraces = useCallback"),
  );
  assert.match(workspaceSource, /const \[overviewReadGate\] = useState\(createSerialReadGate\);/);
  assert.match(loadSource, /workspaceReadGate\.run\(async \(\) => \{[\s\S]*?await requests\.detail;\s*if \(isCurrentRequest\(\)\) \{[\s\S]*?if \(currentProject\?\.id === requestedProjectId\)/);
  assert.match(loadSource, /const previousProject = lastWorkspaceProject\.current;\s*lastWorkspaceProject\.current = currentProject;\s*if \(!refreshOverview && projectBecameInactive\(previousProject, currentProject\)\) \{\s*void loadOverview\(\);\s*\}/);
  assert.doesNotMatch(loadSource, /await loadOverview|startSerialRefresh/);
});


for (const [name, rejectTimeline] of [
  ["overview catch-up waits for the active timer without blocking detail or lifecycle", false],
  ["overview catch-up runs after a rejected active-timer timeline read", true],
]) {
  test(name, async (t) => {
    const projectId = "project-1";
    const actorId = "actor-1";
    const project = { id: projectId, status: "completed", project_epoch: 2 };
    const lifecycle = {
      project_id: projectId, project_status: "completed", project_epoch: 2,
      progress_state: "completed", can_resume: false, resume_blockers: [], executions: [],
    };
    const timelinePath = `/api/projects/${projectId}/timeline`;
    const campaignPath = `/api/projects/${projectId}/campaign`;
    const overviewRequests = [];
    const scheduled = [];
    const overviewReadGate = projectLifecycle.createSerialReadGate();
    let finishTimeline;
    const firstTimeline = new Promise((resolve, reject) => {
      finishTimeline = rejectTimeline
        ? () => reject(new Error("temporary timeline failure"))
        : () => resolve(["active"]);
    });
    let timeline;
    const bindings = {
      ...projectLifecycle, errorMessageDescriptor,
      actorId,
      projectId,
      authController: { capture: () => ({ actorId }), isCurrent: () => true },
      currentProjectId: { current: projectId },
      lastWorkspaceProject: { current: { ...project, status: "active", project_epoch: 1 } },
      workspaceViewGeneration: { current: 0 },
      detailRequestGeneration: { current: 0 },
      overviewRequestGeneration: { current: 0 },
      workspaceReadGate: projectLifecycle.createSerialReadGate(),
      overviewReadGate,
      viewedStatus: "active",
      previousTraceRefreshStatus: { current: null },
      useCallback: (callback) => callback,
      useEffect: (effect) => t.after(effect()),
      clearLifecycleAuthorities() {},
      acceptLifecycleRead() {},
      loadExecutionTraces() {},
      setDetailRequestState() {},
      setLifecycleRequestState() {},
      setTimeline: (events) => { timeline = events; },
      setCampaign() {},
      setToast: assert.fail,
      startSerialRefresh: (refresh, options) => startSerialRefresh(refresh, {
        ...options,
        schedule(callback) { scheduled.push(callback); return callback; },
        cancel() {},
      }),
      async requestProjectRead(path) {
        if (path === `/projects/${projectId}`) return { project };
        if (path === `/projects/${projectId}/lifecycle`) return lifecycle;
        const firstRead = overviewRequests.length === 0;
        overviewRequests.push(path);
        if (path === timelinePath) return firstRead ? firstTimeline : ["completed"];
        assert.equal(path, campaignPath);
        return {};
      },
    };
    const workspaceReads = workspaceSource.slice(
      workspaceSource.indexOf("const loadOverview = useCallback"),
      workspaceSource.indexOf("const loadExecutionTraces = useCallback"),
    );
    const timerEffect = workspaceSource.slice(
      workspaceSource.indexOf("useEffect(() => {\n    const currentStatus = viewedStatus"),
      workspaceSource.indexOf("useEffect(() => clearLifecycleAuthorities"),
    );
    const load = new Function(...Object.keys(bindings), `${workspaceReads}\n${timerEffect}\nreturn load;`)(
      ...Object.values(bindings),
    );

    const timerRead = scheduled.shift()();
    await setImmediate();
    assert.deepEqual(overviewRequests, [timelinePath, campaignPath]);
    const detailRead = load({ refreshOverview: false, silent: true });
    assert.equal(await Promise.race([detailRead.then(() => "settled"), setImmediate("pending")]), "settled");
    assert.deepEqual(overviewRequests, [timelinePath, campaignPath], "no catch-up GETs before the timer read settles");

    finishTimeline();
    await Promise.all([timerRead, overviewReadGate.current]);
    assert.deepEqual(overviewRequests, [timelinePath, campaignPath, timelinePath, campaignPath]);
    assert.deepEqual(timeline, { events: ["completed"] });
  });
}


test("project list foreground and silent refresh share a timeout-backed read gate", () => {
  assert.match(projectsSource, /const load = useCallback\(\(\{ silent = false \}[\s\S]*?return projectReadGate\.run\(async \(\) =>/);
  assert.match(projectsSource, /await requestProjectRead\("\/projects"\)/);
  assert.match(projectsSource, /onClick=\{load\}/);
  assert.match(projectsSource, /startSerialRefresh\(\(\) => projectReadGate\.current \?\? load\(\{ silent: true \}\)\)/);
});


test("workspace Reopen and Delete check live lifecycle authority and explain disabled actions", () => {
  assert.match(workspaceSource, /const validateExecutionAction = \(targetProjectId\) => \{\s*const authority = lifecycleViewAuthorityRef\.current;\s*if \(workspaceExecutionActionBlocked\(authority, targetProjectId\)\)/);
  assert.match(workspaceSource, /const reopenProject = async \(description\) => \{\s*const authority = validateExecutionAction\(project\.id\);\s*if \(!authority\) return;[\s\S]*?buildProjectReopenRequest\(authority\.projectId, description\)/);
  assert.match(workspaceSource, /const deleteProject = async \(\) => \{[\s\S]*?await confirmAction\([\s\S]*?const authority = validateExecutionAction\(project\.id\);\s*if \(!authority\) return;[\s\S]*?await executeAuthFencedDelete\(/);
  assert.match(workspaceSource, /onSubmit=\{reopenProject\}/);
  assert.match(workspaceSource, /const executionActionBlocked = workspaceExecutionActionBlocked\(lifecycleViewAuthority, project\.id\);/);
  assert.match(workspaceSource, /t\("lifecycle\.unsettledActionBlocked"\)/);
  assert.equal(workspaceSource.match(/disabled=\{executionActionBlocked\}\s*title=\{executionActionBlockedTitle\}/g)?.length, 2);
});


test("stopped and completed card Delete and completed Reopen check the latest cleanup flag", () => {
  const listReopen = projectsSource.slice(projectsSource.indexOf("const submitReopen ="));
  const listDelete = projectsSource.slice(
    projectsSource.indexOf("const deleteProject ="), projectsSource.indexOf("const stopProject ="),
  );
  assert.match(listReopen, /projectsRef\.current\.find\(\(candidate\) => candidate\.id === reopenTarget\.id\)/);
  assert.match(projectsSource, /projectListActionBlockReason\(project, action, isListStale\(\)\)/);
  assert.match(listReopen, /listActionBlockReason\(currentProject, "reopen"\);\s*if \(blocked\)[\s\S]*?return;[\s\S]*?buildProjectReopenRequest/);
  assert.match(listDelete, /await confirmAction\([\s\S]*?projectsRef\.current\.find\([\s\S]*?listActionBlockReason\(currentProject, "delete"\)[\s\S]*?if \(blocked\)[\s\S]*?return;[\s\S]*?await executeAuthFencedDelete/);
  assert.match(projectsSource, /<ProjectCard\b[^>]*listStale=\{listStale\}/);
  for (const action of ["delete", "reopen"]) {
    assert.ok(cardSource.includes(`projectListActionBlockReason(project, "${action}", listStale)`));
  }
});


test("project list tab counts use progress classification while summary cards use raw status", () => {
  assert.match(projectsSource, /const counts = useMemo\(\(\) => projectSummaryCounts\(projects\), \[projects\]\)/);
  assert.match(projectsSource, /projectSummaryProgressState\(project\) !== statusFilter/);
  assert.match(projectsSource, /counts\.byProgress\[tab\.key\]/);
  for (const status of ["active", "completed", "stopped"]) {
    assert.ok(projectsSource.includes(`value={counts.byStatus.${status}}`));
  }
});


test("Pi context window is the only optional rendered Pi CLI model field", () => {
  assert.match(
    appSource,
    /required=\{draft\.type !== "mock" && key !== "PI_MODEL_CONTEXT_WINDOW"\}/,
  );
});
