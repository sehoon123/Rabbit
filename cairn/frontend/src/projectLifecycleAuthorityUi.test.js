import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { setImmediate } from "node:timers/promises";

import { createAuthGenerationController, executeAuthFencedDelete } from "./authGeneration.js";
import * as lifecycle from "./projectLifecycle.js";
import * as submission from "./projectSubmission.js";
import { startSerialRefresh } from "./traceRefresh.js";
import { pageLoadErrorDescriptor } from "./utils.js";

const app = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
function section(source, from, to) {
  const start = source.indexOf(from);
  const end = source.indexOf(to, start + from.length);
  assert.ok(start >= 0 && end > start, `${from} through ${to}`);
  return source.slice(start, end);
}
const projects = section(app, "function ProjectsPage(", "function ProjectCard(");
const workspace = section(app, "function ProjectWorkspace(", "export function GraphCanvas(");
function handlers(source, result, bindings) {
  return new Function(...Object.keys(bindings), `${source}\nreturn ${result};`)(...Object.values(bindings));
}
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
const noop = () => {};
const ref = (current) => ({ current });
const actorId = "actor-1";
const projectId = "project-1";
const useCallback = (callback) => callback;
const runAction = (_label, action) => action();

for (const [action, oldStatus, newStatus] of [
  ["Stop", "active", "stopped"], ["Resume", "stopped", "active"], ["Complete", "active", "completed"],
  ["list Reopen", "completed", "active"], ["workspace Reopen", "completed", "active"],
]) {
  test(`confirmed ${action} blocks list Delete and Reopen until a post-change GET succeeds`, async () => {
    const project = { id: projectId, title: "Original", status: oldStatus, project_epoch: 4,
      working_step_count: oldStatus === "active" ? 1 : 0, execution_cleanup_pending: false };
    const reopenTarget = { id: "already-completed", status: "completed", execution_cleanup_pending: false };
    const oldCards = [project, reopenTarget];
    const changedProject = { ...project, status: newStatus, project_epoch: 5,
      working_step_count: 0, execution_cleanup_pending: newStatus !== "active" };
    const authController = createAuthGenerationController();
    authController.admitActor(actorId);
    const statusController = submission.createProjectStatusController();
    const statusRefreshRegistry = submission.createProjectStatusRefreshRegistry(() => {
      page.onRefreshSequence(statusRefreshRegistry.getActorSequence(actorId));
    });
    const writes = [], toasts = [];
    let read = () => oldCards, scheduledRead;
    const projectsRef = ref([]);
    const bindings = {
      ...submission, ...lifecycle, actorId, authController, statusController, statusRefreshRegistry,
      project, reopenTarget, projectsRef, executeAuthFencedDelete, useCallback, useRef: ref,
      useState: (initialize) => [initialize()], useEffect: (effect) => effect(), runAction, confirmAction: async () => true,
      selectedFactIds: ["origin"], HUMAN_WORKER: "Human", setModal: noop, setReopenTarget: noop,
      setLoading: noop, setCampaignByProjectId: noop, setCampaignLoadingByProjectId: noop, setProjects: noop,
      setListReadTerminal: noop, startSerialRefresh: (read) => { scheduledRead = read; return noop; },
      validateExecutionAction: () => ({ projectId, lifecycle: snapshot(oldStatus, 4) }),
      clearLifecycleAuthorities: noop, detailRequestGeneration: ref(1),
      setToast: (toast) => toasts.push(toast), pageLoadErrorDescriptor,
      requestProjectRead: async (path) => { assert.equal(path, "/projects"); return read(); },
      apiRequest: async (path, options) => { writes.push([path, options]); return changedProject; },
    };
    const page = handlers([
      section(app, "const publishStatusRefresh =", "  if (!authChecked"),
      section(workspace, "const completeProject =", "  const validateExecutionAction ="),
      section(projects, "const projectViewGeneration =", "  useEffect("),
      section(projects, "const listActionBlock", "  const submitReopen ="),
    ].join("\n"), `{ load, deleteProject, stopProject, submitProjectStatus, completeProject, projectReadGate,
      reopenHandler(reopenTarget) {
        ${section(projects, "const submitReopen =", "  return (")}
        return submitReopen;
      },
      workspaceReopen(description) {
        ${section(workspace, "const reopenProject = async", "  const deleteProject =")}
        return reopenProject(description);
      },
      renderListPoll(projects, loading = false, listReadTerminal = false) {
        ${section(projects, "const watchingCleanup =", "  useEffect(() => {\n    const preset =")}
      },
      onRefreshSequence(statusRefreshSequence) {
        ${section(projects, "useEffect(() => {\n    if (statusRefreshSequence ===", "  const watchingCleanup")}
      }
    }`, bindings);
    await page.load();
    const submitReopen = page.reopenHandler(reopenTarget);
    const older = deferred();
    read = () => older.promise;
    const preChangeGet = page.load({ silent: true });
    await setImmediate();
    read = () => { throw new Error("list timed out"); };

    const confirmChange = {
      Stop: () => page.stopProject(project),
      Resume: () => page.submitProjectStatus(statusController.create(actorId, projectId, "active", 4)),
      Complete: () => page.completeProject("verified"),
      "list Reopen": () => page.reopenHandler(project)("verified"),
      "workspace Reopen": () => page.workspaceReopen("verified"),
    };
    const mutation = confirmChange[action]();
    await setImmediate();
    assert.equal(writes.length, 1);
    assert.ok(statusRefreshRegistry.getActorConfirmationSequence(actorId) > 0, "success fenced all pre-confirmation GETs");
    if (action === "Complete") assert.deepEqual(writes[0], [`/projects/${projectId}/complete`, {
      method: "POST", body: { from: ["origin"], worker: "Human", description: "verified" },
    }]);
    assert.ok(statusRefreshRegistry.getActorSequence(actorId) > 0, "confirmation published a reload");
    const blocked = { type: "danger", messageKey: "projects.listRefreshPending" };
    await submitReopen("still open");
    assert.equal(writes.length, 1, "even a handler from before the next render must block");

    const postChangeGet = page.projectReadGate.current;
    assert.notStrictEqual(postChangeGet, preChangeGet, "the refresh effect queued a post-change read");
    older.resolve(oldCards);
    await Promise.all([mutation, preChangeGet, postChangeGet]);
    assert.strictEqual(projectsRef.current, oldCards);
    toasts.length = 0;
    await page.deleteProject(project);
    await submitReopen("still open");
    assert.equal(writes.length, 1, "neither stale submission issued a request");

    page.renderListPoll(oldCards);
    assert.equal(typeof scheduledRead, "function", "a failed post-confirmation GET retries even without previous cleanup");
    assert.deepEqual(toasts, [blocked, blocked]);
    read = () => [changedProject, reopenTarget];
    await scheduledRead();
    if (changedProject.execution_cleanup_pending) {
      await page.deleteProject(project);
      assert.deepEqual(toasts.at(-1), { type: "danger", messageKey: "lifecycle.unsettledActionBlocked" },
        "the successful read still enforces cleanup, with a different reason");
      assert.equal(writes.length, 1);
      read = () => [{ ...changedProject, execution_cleanup_pending: false }, reopenTarget];
      await page.load();
    }
    scheduledRead = undefined;
    page.renderListPoll(projectsRef.current);
    assert.equal(scheduledRead, undefined, "a current list without cleanup stops automatic recovery");
    await page.deleteProject(project);
    await submitReopen("verified");
    assert.deepEqual(writes.slice(1).map(([path, options]) => [path, options.method]), [
      [`/projects/${projectId}`, "DELETE"], [`/projects/${reopenTarget.id}/reopen`, "POST"],
    ]);
  });
}

function snapshot(status, epoch) {
  return { project_id: projectId, project_status: status, project_epoch: epoch,
    progress_state: status === "active" ? "ready" : status, can_resume: status === "stopped",
    executions: [], resume_blockers: [] };
}
const detailFor = (value) => ({ project: { id: projectId, status: value.project_status, project_epoch: value.project_epoch } });

// Run the workspace read/submit closures and the poll effect, applying its actual dependency
// list on each render. GET completion and timer ticks are independently controlled by the test.
function workspaceView(initial, requestProjectRead, apiRequest = assert.fail, confirmAction = assert.fail) {
  const state = {
    detailRequestState: lifecycle.completeProjectDetailRequest(detailFor(initial), 1),
    lifecycleRequestState: lifecycle.completeLifecycleRequest(initial, 1),
    pollRecoveryGeneration: 0,
  };
  const setter = (key) => (next) => { state[key] = typeof next === "function" ? next(state[key]) : next; };
  const timers = new Set(), toasts = [];
  let dependencies, cleanup;
  const bindings = {
    ...lifecycle, ...submission, actorId, projectId, useCallback, runAction, requestProjectRead, apiRequest, confirmAction,
    currentProjectId: ref(projectId), workspaceViewGeneration: ref(0), detailRequestGeneration: ref(1),
    detailRequestStateRef: ref(null), lastWorkspaceProject: ref(detailFor(initial).project), stopStatusPoll: ref(null),
    settledLifecycleRef: ref(state.lifecycleRequestState), lifecycleViewAuthorityRef: ref(null),
    lifecycleAuthorityRef: ref(null), retryDeclineAuthorityRef: ref(null), retireAuthorityRef: ref(null),
    workspaceReadGate: lifecycle.createSerialReadGate(), authController: { capture: () => ({ actorId }), isCurrent: () => true },
    setDetailRequestState: setter("detailRequestState"), setLifecycleRequestState: setter("lifecycleRequestState"),
    setPollRecoveryGeneration: setter("pollRecoveryGeneration"), loadOverview: noop, loadExecutionTraces: noop,
    setToast: (toast) => toasts.push(toast), setModal: setter("modal"), loading: false, pendingStatusSubmission: null,
    pageLoadErrorDescriptor, lastStatusRefreshSequence: ref(0), statusRefreshRegistry: submission.createProjectStatusRefreshRegistry(),
    startSerialRefresh: (refresh, options) => startSerialRefresh(refresh, { ...options,
      schedule: (tick) => { timers.add(tick); return tick; }, cancel: (tick) => timers.delete(tick),
    }),
    useEffect(setup, next) {
      if (dependencies && next.every((item, index) => Object.is(item, dependencies[index]))) return;
      cleanup?.();
      dependencies = next;
      cleanup = setup();
    },
  };
  Object.assign(bindings, handlers([
    section(app, "const publishStatusRefresh =", "  const submitProjectStatus ="),
    section(workspace, "const clearLifecycleAuthorities =", "  const loadOverview ="),
    section(workspace, "const load =", "  const loadExecutionTraces ="),
    section(workspace, "const refreshInactiveLifecycle =", "  const viewedStatus ="),
  ].join("\n"), "{ load, refreshInactiveLifecycle, clearLifecycleAuthorities, publishStatusRefresh }", bindings));
  const render = (lifecycleRequestState = state.lifecycleRequestState) => {
    bindings.detailRequestStateRef.current = state.detailRequestState;
    handlers(section(workspace, "useEffect(() => {\n    if (\n      loading", "  const refreshInactiveLifecycle ="),
      "undefined", { ...bindings, useEffect: (effect) => effect(),
        statusRefreshSequence: bindings.statusRefreshRegistry.getProjectSequence(actorId, projectId) });
    return handlers([
      section(workspace, "const project = detail?.project;", "  const facts ="),
      section(workspace, "const viewedStatus =", "  useEffect(() => {\n    const currentStatus = viewedStatus"),
      section(workspace, "const submitRetryDisposition =", "  const retryPendingApproval ="),
      section(workspace, "const validateExecutionAction =", "  const deleteProject ="),
      state.detailRequestState.value ? section(workspace, "const executionActionBlocked =", "  const executionActionBlockedTitle =")
        : "const executionActionBlocked = true;",
    ].join("\n"), "{ reopenProject, executionActionBlocked, retireInterruptedStep }", {
      ...bindings, ...state, lifecycleRequestState, detail: state.detailRequestState.value, lifecycle: lifecycleRequestState.value,
    });
  };
  const tick = () => {
    assert.equal(timers.size, 1, "expected a scheduled status poll");
    const [next] = timers;
    timers.delete(next);
    return next();
  };
  return { state, load: bindings.load, gate: bindings.workspaceReadGate, render, tick, timers, toasts };
}

test("Conclude with evidence rechecks confirmation, posts the reviewed execution and refreshes without resuming", async () => {
  const fact = { id: "f001", producer_step_id: "s001", producer_execution_id: "execution-1" };
  const execution = { execution_id: "execution-1", kind: "execute", step_id: "s001", step_description: "review",
    step_abandoned: false, step_reconciliation_required: true, worker: "worker", generation: 3,
    status: "cancelled", reason: "project_stopped", cleanup_confirmed: true, trace_available: false,
    retire_allowed: true, retry_approval_required: false, blockers: [] };
  const ready = snapshot("stopped", 4);
  const pending = { ...ready, can_resume: false, progress_state: "attention_required",
    resume_blockers: ["reconciliation_required"], executions: [execution] };
  const posts = [], reads = [];
  let confirmation;
  const view = workspaceView(pending, async (path) => {
    reads.push(path);
    if (path.endsWith("/lifecycle")) return posts.length ? ready : pending;
    return { ...detailFor(pending), facts: [fact], reconciliation_required_step_ids: posts.length ? [] : ["s001"],
      steps: [{ id: "s001", worker: null, abandoned: false, to: posts.length ? fact.id : null,
        concluded_at: posts.length ? "2026-01-01T00:00:00Z" : null }] };
  }, async (path, options) => { posts.push([path, options]); }, (options) => {
    assert.equal(options.confirmLabel.messageKey, "lifecycle.retire");
    assert.equal(options.message.messageKey, "lifecycle.retireHelp");
    return confirmation.promise;
  });
  await view.load();
  const { retireInterruptedStep } = view.render();
  confirmation = deferred();
  const cancelled = retireInterruptedStep(execution);
  confirmation.resolve(false);
  await cancelled;
  confirmation = deferred();
  const stale = retireInterruptedStep(execution);
  const refresh = view.load(); // Fence the reviewed panel while confirmation is open.
  confirmation.resolve(true);
  await Promise.all([stale, refresh]);
  assert.deepEqual(posts, []);

  confirmation = deferred();
  reads.length = 0;
  const confirmed = view.render().retireInterruptedStep(execution);
  confirmation.resolve(true);
  await confirmed;
  assert.deepEqual(posts, [[`/projects/${projectId}/steps/s001/retry-decline`, { method: "POST", headers: {
    "X-Rabbit-Expected-Project-Epoch": "4", "X-Rabbit-Execution-Id": "execution-1", "X-Rabbit-Generation": "3",
  } }]]);
  assert.deepEqual(reads, [`/projects/${projectId}`, `/projects/${projectId}/lifecycle`]);
  assert.equal(view.state.detailRequestState.value.steps[0].to, fact.id);
  assert.equal(view.state.lifecycleRequestState.value.can_resume, true);
  assert.equal(view.state.lifecycleRequestState.value.project_status, "stopped");
});

test("a confirmed workspace Reopen queued behind an inactive GET cannot submit a second Reopen", async () => {
  const completed = snapshot("completed", 4), active = snapshot("active", 5);
  const post = deferred(), inactive = deferred(), postChange = deferred();
  const reads = [], posts = [];
  const view = workspaceView(completed, async (path) => {
    reads.push(path);
    if (reads.length === 1) return inactive.promise;
    return path.endsWith("/lifecycle") ? postChange.promise : detailFor(active);
  }, (path) => { posts.push(path); return post.promise; });
  const oldPanel = view.state.lifecycleRequestState;
  const { reopenProject, executionActionBlocked } = view.render();
  assert.equal(executionActionBlocked, false);
  const first = reopenProject("verified");
  const pendingTick = view.tick();
  await setImmediate();
  assert.deepEqual(reads, [`/projects/${projectId}/lifecycle`]);
  assert.strictEqual(view.state.lifecycleRequestState.value, completed, "the panel stays visible");
  assert.equal(view.render(oldPanel).executionActionBlocked, true, "even a render of the old payload is fenced");
  assert.equal(view.render().executionActionBlocked, true);
  await reopenProject("during the inactive read");
  assert.equal(view.toasts.at(-1).messageKey, "lifecycle.unavailable");

  const beforeQueuedGet = view.gate.current.then(() => {
    assert.equal(view.render().executionActionBlocked, true, "the pre-mutation GET cannot restore authority");
  });
  post.resolve();
  await setImmediate();
  assert.equal(view.state.modal, null);
  view.render();
  assert.equal(reads.length, 1, "the reload is queued, not issued");
  await reopenProject("after confirmed success");
  assert.deepEqual(posts, [`/projects/${projectId}/reopen`]);
  inactive.resolve(completed);
  await Promise.all([beforeQueuedGet, pendingTick]);
  assert.equal(view.render().executionActionBlocked, true);
  postChange.resolve(active);
  await Promise.all([first, view.gate.current]);
  assert.equal(view.render().executionActionBlocked, false, "the matching post-mutation pair restores authority");
  assert.strictEqual(view.state.lifecycleRequestState.value, active);
});

test("workspace Reopen fences the completed panel before the refresh effect runs", async () => {
  const completed = snapshot("completed", 4), active = snapshot("active", 5);
  const posts = [];
  const view = workspaceView(completed, async (path) => path.endsWith("/lifecycle") ? active : detailFor(active),
    async (path) => { posts.push(path); });
  const { reopenProject } = view.render();
  await reopenProject("verified");
  await reopenProject("stale panel");
  assert.deepEqual(posts, [`/projects/${projectId}/reopen`]);
  assert.equal(view.toasts.at(-1)?.messageKey, "lifecycle.unavailable");
  view.render();
  await view.gate.current;
  assert.equal(view.render().executionActionBlocked, false);
});

for (const outcome of ["times out", "straddles a Resume"]) {
  test(`a retired stopped poll rearms when foreground lifecycle ${outcome}`, async () => {
    const stopped = snapshot("stopped", 4), active = snapshot("active", 5);
    let detail = detailFor(stopped);
    let readLifecycle = () => stopped;
    const paths = [];
    const view = workspaceView(stopped, async (path) => {
      paths.push(path);
      return path.endsWith("/lifecycle") ? readLifecycle() : detail;
    });
    view.render();
    await view.tick();
    assert.equal(view.timers.size, 0, "the settled poll really retired");
    assert.deepEqual(paths, []);
    readLifecycle = () => { if (outcome === "times out") throw new Error("lifecycle timed out"); return active; };
    await view.load();
    assert.equal(view.render().executionActionBlocked, true);
    assert.strictEqual(view.state.detailRequestState.value, detail);
    const recovered = outcome === "times out" ? stopped : active;
    readLifecycle = () => recovered;
    detail = detailFor(recovered);
    await view.tick();
    assert.equal(view.render().executionActionBlocked, false);
    assert.strictEqual(view.state.lifecycleRequestState.value, recovered);
    const detailPath = `/projects/${projectId}`, lifecyclePath = `${detailPath}/lifecycle`;
    assert.deepEqual(paths, [detailPath, lifecyclePath, lifecyclePath,
      ...(outcome === "times out" ? [] : [detailPath, lifecyclePath])]);
  });
}

test("background lifecycle responses do not reset the eight reconciliation follow-ups", async () => {
  const pending = { ...snapshot("stopped", 4), can_resume: false, progress_state: "attention_required",
    resume_blockers: ["reconciliation_required"] };
  let response;
  const view = workspaceView(pending, async (path) => {
    assert.equal(path, `/projects/${projectId}/lifecycle`);
    return response.promise;
  });
  view.render();
  for (let attempt = 1; attempt <= 8; attempt++) {
    response = deferred();
    const tick = view.tick();
    await setImmediate();
    view.render();
    if (attempt === 4) response.reject(new Error("transient failure"));
    else response.resolve(pending);
    await tick;
    view.render();
    assert.equal(view.timers.size, attempt < 8 ? 1 : 0, `after follow-up ${attempt}`);
  }
});

test("a project bookmark retries transient detail errors but retires on 401, 403 or 404", async () => {
  const stopped = snapshot("stopped", 2);
  for (const status of [404, 403, 401, 503, undefined]) {
    let failing = true;
    const paths = [];
    const view = workspaceView(stopped, async (path) => {
      paths.push(path);
      if (path.endsWith("/lifecycle")) return stopped;
      if (failing) throw Object.assign(new Error("detail failed"), { status });
      return detailFor(stopped);
    });
    view.state.detailRequestState = lifecycle.INITIAL_PROJECT_DETAIL_REQUEST_STATE;
    await view.load();
    view.render();
    assert.equal(paths.length, 2);
    if ([401, 403, 404].includes(status)) {
      assert.equal(view.timers.size, 0, `no follow-up reads on ${status}`);
      assert.equal(view.state.detailRequestState.httpStatus, status);
    } else {
      failing = false;
      await view.tick();
      assert.deepEqual(paths.slice(2), [`/projects/${projectId}`, `/projects/${projectId}/lifecycle`]);
      assert.equal(view.render().executionActionBlocked, false);
    }
  }
});

test("list Delete rechecks the working Step count after confirmation", async () => {
  const project = { id: projectId, title: "Project", status: "active", working_step_count: 0 };
  const projectsRef = ref([project]), confirmation = deferred(), toasts = [], writes = [];
  const authController = createAuthGenerationController();
  authController.admitActor(actorId);
  const remove = handlers(section(projects, "const listActionBlock", "  const stopProject ="), "deleteProject", {
    ...lifecycle, actorId, projectsRef, listConfirmationSequence: ref(0), isListStale: () => false,
    authController, statusRefreshRegistry: submission.createProjectStatusRefreshRegistry(),
    confirmAction: () => confirmation.promise, setToast: (toast) => toasts.push(toast),
    executeAuthFencedDelete: (_auth, _snapshot, options) => writes.push(options.projectId),
  });
  const submitted = remove(project);
  projectsRef.current = [{ ...project, working_step_count: 1 }];
  confirmation.resolve(true);
  await submitted;
  assert.deepEqual(writes, []);
  assert.equal(toasts.at(-1)?.messageKey, "projects.deleteWorkingStep");
  projectsRef.current = [project];
  await remove(project);
  assert.deepEqual(writes, [projectId]);
});

test("Reopen publishes nothing for a rejected write or a replaced auth generation on either surface", async () => {
  const project = { id: projectId, status: "completed" };
  for (const surface of ["list", "workspace"]) {
    for (const replaceAuth of [false, true]) {
      const authController = createAuthGenerationController();
      authController.admitActor(actorId);
      const statusRefreshRegistry = submission.createProjectStatusRefreshRegistry();
      const post = deferred();
      const submit = handlers([
        section(app, "const publishStatusRefresh =", "  const submitProjectStatus ="),
        surface === "list" ? section(projects, "const submitReopen =", "  return (")
          : section(workspace, "const reopenProject = async", "  const deleteProject ="),
      ].join("\n"), surface === "list" ? "submitReopen" : "reopenProject", {
        ...submission, actorId, authController, statusRefreshRegistry, project, runAction, useCallback,
        reopenTarget: project, projectsRef: ref([project]), listActionBlockReason: () => null,
        validateExecutionAction: () => ({ projectId, lifecycle: snapshot("completed", 4) }),
        apiRequest: () => post.promise, setReopenTarget: assert.fail, setModal: assert.fail,
      });
      const result = submit("verified");
      if (replaceAuth) {
        authController.admitActor(actorId);
        post.resolve();
        await result;
      } else {
        post.reject(new Error("Reopen rejected"));
        await assert.rejects(result, /Reopen rejected/);
      }
      assert.equal(statusRefreshRegistry.getActorConfirmationSequence(actorId), 0);
    }
  }
});
