import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate } from "node:timers/promises";

import {
  beginLifecycleRequest,
  beginProjectDetailRequest,
  buildRetryApprovalRequest,
  completeLifecycleRequest,
  completeProjectDetailRequest,
  createRetryApprovalController,
  createSerialReadGate,
  failLifecycleRequest,
  failProjectDetailRequest,
  isDefinitiveRetryApprovalError,
  isRetryApprovalReceiptUnverifiable,
  lifecycleMatchesProjectSnapshot,
  lifecycleMatchesProjectView,
  lifecycleProgressMeta,
  pendingRetryApprovalCanReplay,
  pendingRetryApprovalCommands,
  prepareRetryApprovalSubmission,
  projectBecameInactive,
  projectCleanupPending,
  projectLifecycleAuthority,
  projectLifecycleViewAuthority,
  projectSummaryCounts,
  projectSummaryProgressState,
  projectWorkspaceRequests,
  resumeAuthorityRemainsCurrent,
  retireAuthority,
  retryApprovalCommandMatchesExecution,
  retryDeclineAuthority,
  retryDeclineAuthorityRemainsCurrent,
  shouldContinueWorkspacePolling,
  validateProjectLifecyclePayload,
  validateRetryApprovalResponse,
  workspaceExecutionActionBlocked,
} from "./projectLifecycle.js";

function validLifecycle(overrides = {}) {
  return {
    project_id: "project-1",
    project_status: "stopped",
    project_epoch: 2,
    progress_state: "stopped",
    can_resume: true,
    autonomous_work_available: false,
    resume_blockers: [],
    executions: [],
    ...overrides,
  };
}

function availableDetail(project, requestGeneration = 0) {
  return completeProjectDetailRequest({ project }, requestGeneration);
}


test("serial read gate waits for the previous read before issuing another", async () => {
  const gate = createSerialReadGate();
  const calls = [];
  let finishFirst;
  const firstResponse = new Promise((resolve) => { finishFirst = resolve; });
  const first = gate.run(() => {
    calls.push("first");
    return firstResponse;
  });
  const second = gate.run(() => {
    calls.push("second");
    return "second result";
  });

  await setImmediate();
  assert.deepEqual(calls, ["first"]);
  finishFirst("first result");
  assert.equal(await first, "first result");
  assert.equal(await second, "second result");
  assert.deepEqual(calls, ["first", "second"]);
  assert.equal(gate.current, null);
});


test("serial read gate isolates a rejected read from the next read", async () => {
  const gate = createSerialReadGate();
  const failure = new Error("temporary failure");
  const first = gate.run(() => Promise.reject(failure));
  const second = gate.run(() => Promise.resolve("recovered"));

  await assert.rejects(first, failure);
  assert.equal(await second, "recovered");
  assert.equal(gate.current, null);
});


test("serial read gate exposes the queued current promise until it settles", async () => {
  const gate = createSerialReadGate();
  let finishFirst;
  const firstResponse = new Promise((resolve) => { finishFirst = resolve; });
  let finishSecond;
  const secondResponse = new Promise((resolve) => { finishSecond = resolve; });

  assert.equal(gate.current, null);
  const first = gate.run(() => firstResponse);
  assert.strictEqual(gate.current, first);
  const second = gate.run(() => secondResponse);
  assert.strictEqual(gate.current, second);

  finishFirst();
  await first;
  assert.strictEqual(gate.current, second, "an older read must not clear the queued promise");
  finishSecond();
  await second;
  assert.equal(gate.current, null);
});


test("shouldContinueWorkspacePolling retries missing or mismatched detail and stops once settled", () => {
  const project = { id: "project-1", status: "stopped", project_epoch: 2 };
  const settled = validLifecycle();
  const currentDetail = availableDetail(project, 3);
  const failedInitialDetail = failProjectDetailRequest(undefined, 3);

  assert.equal(shouldContinueWorkspacePolling(failedInitialDetail, null, "project-1", 3), true);
  assert.equal(shouldContinueWorkspacePolling(failedInitialDetail, settled, "project-1", 3), true);
  assert.equal(shouldContinueWorkspacePolling(currentDetail, settled, "project-1", 3), false);
  assert.equal(
    shouldContinueWorkspacePolling(
      failProjectDetailRequest(currentDetail, 3), settled, "project-1", 3,
    ),
    true,
  );
  assert.equal(shouldContinueWorkspacePolling(currentDetail, settled, "project-1", 4), true);
  assert.equal(shouldContinueWorkspacePolling(currentDetail, settled, "other-project", 3), true);
  assert.equal(
    shouldContinueWorkspacePolling(
      currentDetail, validLifecycle({ project_epoch: 4 }), "project-1", 3,
    ),
    true,
  );
  assert.equal(
    shouldContinueWorkspacePolling(
      availableDetail({ ...project, status: "active" }, 3),
      validLifecycle({ project_status: "active", progress_state: "ready", can_resume: false }),
      "project-1",
      3,
    ),
    true,
  );
});


test("shouldContinueWorkspacePolling bounds reconciliation follow-up without stopping unsettled reads", () => {
  const detail = availableDetail(
    { id: "project-1", status: "stopped", project_epoch: 2 },
    3,
  );
  const reconciliationPending = validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    resume_blockers: ["reconciliation_required"],
  });

  assert.equal(
    shouldContinueWorkspacePolling(detail, reconciliationPending, "project-1", 3, 7),
    true,
  );
  assert.equal(
    shouldContinueWorkspacePolling(detail, reconciliationPending, "project-1", 3, 8),
    false,
  );
  assert.equal(shouldContinueWorkspacePolling(detail, validLifecycle(), "project-1", 3, 1), false);
  assert.equal(
    shouldContinueWorkspacePolling(
      failProjectDetailRequest(detail, 3), reconciliationPending, "project-1", 3, 8,
    ),
    true,
  );
  for (const blocker of ["active_execution", "cleanup_unconfirmed"]) {
    assert.equal(
      shouldContinueWorkspacePolling(detail, {
        ...reconciliationPending,
        resume_blockers: [blocker, "reconciliation_required"],
      }, "project-1", 3, 8),
      true,
    );
  }
});


test("shouldContinueWorkspacePolling waits for refreshed detail after a project status transition", () => {
  const stopped = availableDetail({ id: "project-1", status: "stopped", project_epoch: 2 }, 3);
  const completed = availableDetail({ id: "project-1", status: "completed", project_epoch: 3 }, 4);
  const transitioned = validLifecycle({
    project_status: "completed", project_epoch: 3, progress_state: "completed", can_resume: false,
  });

  assert.equal(shouldContinueWorkspacePolling(stopped, transitioned, "project-1", 3), true);
  assert.equal(shouldContinueWorkspacePolling(completed, transitioned, "project-1", 4), false);
});


test("projectBecameInactive requires an active snapshot of the same project and a newer epoch", () => {
  const active = { id: "project-1", status: "active", project_epoch: 2 };
  const completed = { ...active, status: "completed", project_epoch: 3 };
  assert.equal(projectBecameInactive(active, completed), true);
  assert.equal(projectBecameInactive(active, { ...completed, status: "stopped" }), true);
  assert.equal(projectBecameInactive(active, { ...completed, project_epoch: 5 }), true);
  assert.equal(projectBecameInactive(completed, completed), false);
  assert.equal(projectBecameInactive(null, completed), false);
  assert.equal(projectBecameInactive(active, { ...completed, id: "other-project" }), false);
  for (const project_epoch of [undefined, 1, 2]) {
    assert.equal(projectBecameInactive(active, { ...completed, project_epoch }), false);
  }
});


test("workspaceExecutionActionBlocked rejects missing, mismatched and unsettled authority", () => {
  const settled = { projectId: "project-1", lifecycle: validLifecycle({ project_status: "completed" }) };
  assert.equal(workspaceExecutionActionBlocked(settled, "project-1"), false);
  assert.equal(workspaceExecutionActionBlocked(settled, "other-project"), true);
  assert.equal(workspaceExecutionActionBlocked(null, "project-1"), true);
  for (const blocker of ["active_execution", "cleanup_unconfirmed"]) {
    assert.equal(workspaceExecutionActionBlocked({
      ...settled,
      lifecycle: { ...settled.lifecycle, resume_blockers: [blocker] },
    }, "project-1"), true);
  }
});


test("projectCleanupPending gates stopped and completed cards on the reported flag, not active cards", () => {
  for (const status of ["stopped", "completed"]) {
    assert.equal(projectCleanupPending({ status, execution_cleanup_pending: true }), true);
    assert.equal(projectCleanupPending({ status, execution_cleanup_pending: false }), false);
    assert.equal(projectCleanupPending({ status }), false);
  }
  assert.equal(projectCleanupPending({ status: "active", execution_cleanup_pending: true }), false);
});


test("project detail resolves while lifecycle authority is still pending", async () => {
  let resolveLifecycle;
  const lifecycle = new Promise((resolve) => {
    resolveLifecycle = resolve;
  });
  const paths = [];
  const request = (path) => {
    paths.push(path);
    if (path.endsWith("/lifecycle")) return lifecycle;
    return Promise.resolve({ project: { id: "project-1" } });
  };

  const requests = projectWorkspaceRequests(request, "project-1");
  const detail = await requests.detail;
  assert.deepEqual(paths, ["/projects/project-1", "/projects/project-1/lifecycle"]);
  let lifecycleSettled = false;
  void requests.lifecycle.then(() => {
    lifecycleSettled = true;
  });

  assert.equal(detail.project.id, "project-1");
  assert.equal(lifecycleSettled, false);
  resolveLifecycle(validLifecycle());
  assert.equal((await requests.lifecycle).can_resume, true);
});


test("lifecycle refresh fails closed even when the error message is empty", () => {
  const previous = completeLifecycleRequest(validLifecycle());
  assert.equal(previous.value.can_resume, true);

  const loading = beginLifecycleRequest(previous);
  assert.equal(loading.status, "loading");
  assert.strictEqual(loading.value, previous.value);
  assert.equal(loading.error, null);
  assert.equal(loading.requestGeneration, 0);

  const malformedJsonFailure = failLifecycleRequest(new Error());
  assert.deepEqual(malformedJsonFailure, {
    status: "unavailable",
    value: null,
    error: null,
    requestGeneration: 0,
  });
  assert.equal(failLifecycleRequest(new Error("rejected")).error, "rejected");
});


test("syntactically valid malformed lifecycle successes fail closed", async () => {
  const valid = validLifecycle();
  assert.strictEqual(
    validateProjectLifecyclePayload(valid, "project-1"),
    valid,
  );
  let lifecycleState = completeLifecycleRequest(valid);
  assert.equal(lifecycleState.status, "available");
  for (const payload of [
    null,
    {},
    validLifecycle({ project_id: "other-project" }),
    validLifecycle({ autonomous_work_available: "yes" }),
    validLifecycle({ executions: [{}] }),
    validLifecycle({ can_resume: true, resume_blockers: ["cleanup_unconfirmed"] }),
    validLifecycle({
      executions: [{
        execution_id: "execution-1",
        kind: "execute",
        step_id: "step-1",
        step_description: "review",
        worker: "pi-local",
        generation: 1,
        status: "cancelled",
        reason: "stopped",
        cleanup_confirmed: false,
        trace_available: true,
        blockers: ["cleanup_unconfirmed", "reconciliation_required"],
        retry_approval_required: true,
      }],
    }),
    validLifecycle({
      progress_state: "attention_required",
      can_resume: false,
      resume_blockers: ["legacy_protocol", "reconciliation_required"],
      executions: [{
        execution_id: "execution-1",
        kind: "execute",
        step_id: "step-1",
        step_description: "review",
        worker: "pi-local",
        generation: 1,
        status: "cancelled",
        reason: "stopped",
        cleanup_confirmed: true,
        trace_available: true,
        blockers: ["legacy_protocol", "reconciliation_required"],
        retry_approval_required: true,
      }],
    }),
  ]) {
    lifecycleState = completeLifecycleRequest(valid);
    const requests = projectWorkspaceRequests(
      (path) => path.endsWith("/lifecycle")
        ? Promise.resolve(payload)
        : Promise.resolve(null),
      "project-1",
    );
    await assert.rejects(requests.lifecycle, /invalid project lifecycle response/);
    lifecycleState = beginLifecycleRequest(lifecycleState);
    assert.strictEqual(lifecycleState.value, valid);
    lifecycleState = failLifecycleRequest(
      await requests.lifecycle.catch((error) => error),
    );
    assert.equal(lifecycleState.status, "unavailable");
    assert.equal(lifecycleState.value, null);
  }
});


test("review-held active, stopped, and completed projects show non-resumable attention", () => {
  for (const status of ["active", "stopped", "completed"]) {
    const lifecycle = validLifecycle({
      project_status: status,
      progress_state: "attention_required",
      can_resume: false,
      availability_blockers: ["project_review_required"],
    });
    assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
    assert.deepEqual(lifecycleProgressMeta((key) => key, lifecycle), {
      tone: "danger", label: "lifecycle.attentionRequired",
    });
    const authority = projectLifecycleAuthority(
      availableDetail({ id: "project-1", status, project_epoch: 2 }),
      completeLifecycleRequest(lifecycle),
      "project-1",
    );
    assert.equal(authority?.canResume ?? false, false);
  }
});

test("a held lifecycle cannot advertise Resume or autonomous work", () => {
  const held = validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    availability_blockers: ["project_review_required"],
  });
  for (const invalid of [
    { can_resume: true },
    { autonomous_work_available: true },
    { autonomous_work_available: undefined },
    { progress_state: "stopped" },
    { availability_blockers: undefined },
    { availability_blockers: "project_review_required" },
    { availability_blockers: ["project_review_required", "garbage"] },
  ]) {
    assert.throws(
      () => validateProjectLifecyclePayload({ ...held, ...invalid }, "project-1"),
      /invalid project lifecycle response/,
    );
  }
});

test("consistent retry authority remains a valid lifecycle response", () => {
  const retryLifecycle = validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    resume_blockers: ["reconciliation_required"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "review",
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "stopped",
      cleanup_confirmed: true,
      trace_available: true,
      blockers: ["reconciliation_required"],
      retry_approval_required: true,
    }],
  });

  assert.strictEqual(
    validateProjectLifecyclePayload(retryLifecycle, "project-1"),
    retryLifecycle,
  );
  assert.throws(
    () => validateProjectLifecyclePayload({
      ...retryLifecycle,
      executions: retryLifecycle.executions.map((execution) => ({
        ...execution,
        step_abandoned: false,
        step_reconciliation_required: true,
        retry_decline_allowed: true,
      })),
    }, "project-1"),
    /invalid project lifecycle response/,
  );
});


function stoppedRetireLifecycle(executionFields = {}) {
  return validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    resume_blockers: ["reconciliation_required"],
    executions: [{
      execution_id: "execution-1", kind: "execute", step_id: "step-1", step_description: "review",
      step_abandoned: false, step_reconciliation_required: true, retry_decline_allowed: false,
      retire_allowed: true, worker: "pi-local", generation: 1, status: "cancelled", reason: "project_stopped",
      cleanup_confirmed: true, cleanup_resolution: "trusted_supervisor", trace_available: false,
      blockers: [], retry_approval_required: false, auto_retry_on_resume: false, ...executionFields,
    }],
  });
}


test("retire_allowed is optional and distinct from retry and requires resolved cleanup", () => {
  const validate = (payload) => validateProjectLifecyclePayload(payload, "project-1");
  const legacy = stoppedRetireLifecycle();
  delete legacy.executions[0].retire_allowed;
  for (const payload of [legacy, stoppedRetireLifecycle(), stoppedRetireLifecycle({ retire_allowed: false }),
    ...["host_reboot_attestation", "process_absence_attestation"].map((resolution) => stoppedRetireLifecycle({
      status: "expired", cleanup_confirmed: false, cleanup_resolution: resolution,
    })),
  ]) assert.strictEqual(validate(payload), payload);

  for (const invalid of [
    ...[null, "true", 1].map((retire_allowed) => stoppedRetireLifecycle({ retire_allowed })),
    { ...stoppedRetireLifecycle({ cleanup_confirmed: false, cleanup_resolution: "unresolved", blockers: ["cleanup_unconfirmed"] }),
      resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"] },
    stoppedRetireLifecycle({ retry_approval_required: true, blockers: ["reconciliation_required"] }),
    stoppedRetireLifecycle({ retry_decline_allowed: true }),
    stoppedRetireLifecycle({ auto_retry_on_resume: true }),
    stoppedRetireLifecycle({ step_reconciliation_required: false }),
    stoppedRetireLifecycle({ step_abandoned: true }),
    stoppedRetireLifecycle({ status: "succeeded" }),
    stoppedRetireLifecycle({ kind: "decide" }),
    stoppedRetireLifecycle({ generation: 0 }),
    { ...stoppedRetireLifecycle(), project_status: "active" },
    { ...stoppedRetireLifecycle(), project_status: "completed" },
    { ...stoppedRetireLifecycle(), resume_blockers: [], can_resume: true },
  ]) assert.throws(() => validate(invalid), /invalid project lifecycle response/);
});


test("retire authority joins the stopped lifecycle, quarantined Step and published Fact", () => {
  const payload = stoppedRetireLifecycle();
  const [execution] = payload.executions;
  const step = { id: "step-1", to: null, concluded_at: null, abandoned: false, worker: null };
  const fact = { id: "f001", producer_execution_id: execution.execution_id, producer_step_id: step.id };
  const detail = { project: { id: "project-1", status: "stopped", project_epoch: 2 }, steps: [step],
    reconciliation_required_step_ids: [step.id], facts: [fact] };
  const authorityFor = (snapshot, view = payload, rendered = execution, generation = 7) => retireAuthority(
    completeProjectDetailRequest(snapshot, 7), completeLifecycleRequest(view, 7), "project-1", rendered, generation,
  );
  assert.deepEqual(authorityFor(detail), {
    projectId: "project-1", projectEpoch: 2, executionId: "execution-1", stepId: "step-1", generation: 1,
  });
  for (const stale of [
    { project: { ...detail.project, project_epoch: 3 } }, { project: { ...detail.project, id: "other" } },
    { steps: [] }, { steps: [{ ...step, to: "f001" }] }, { reconciliation_required_step_ids: [] },
    { facts: [] }, { facts: [{ ...fact, producer_execution_id: "other" }] },
    { facts: [{ ...fact, producer_step_id: "other" }] },
  ]) assert.equal(authorityFor({ ...detail, ...stale }), null);
  for (const flag of [undefined, false]) {
    assert.equal(authorityFor(detail, stoppedRetireLifecycle({ retire_allowed: flag })), null);
  }
  assert.equal(authorityFor(detail, payload, { ...execution, generation: 2 }), null);
  assert.equal(authorityFor(detail, payload, execution, 8), null);
  assert.equal(authorityFor({ ...detail, project: { ...detail.project, status: "active" } },
    { ...payload, project_status: "active" }), null);
});


test("operator retry candidates permit Resume without manual Step approval", () => {
  const lifecycle = validLifecycle({
    progress_state: "attention_required",
    interruption_policy: "operator_retry_on_resume",
    auto_retry_candidate_count: 1,
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "review",
      step_abandoned: false,
      step_reconciliation_required: true,
      retry_decline_allowed: false,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "project_stopped",
      cleanup_confirmed: true,
      cleanup_resolution: "trusted_supervisor",
      trace_available: true,
      blockers: [],
      retry_approval_required: false,
      auto_retry_on_resume: true,
    }],
  });
  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);

  for (const invalid of [
    { ...lifecycle, can_resume: false, resume_blockers: ["reconciliation_required"] },
    { ...lifecycle, interruption_policy: "manual" },
    { ...lifecycle, auto_retry_candidate_count: 2 },
  ]) {
    assert.throws(
      () => validateProjectLifecyclePayload(invalid, "project-1"),
      /invalid project lifecycle response/,
    );
  }
});


test("orphan quarantine can block Resume without an execution row", () => {
  const lifecycle = validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    resume_blockers: ["reconciliation_required"],
    executions: [],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


test("unrelated cleanup blocks Resume without advertising an actionable auto retry", () => {
  const lifecycle = validLifecycle({
    progress_state: "attention_required",
    can_resume: false,
    interruption_policy: "operator_retry_on_resume",
    auto_retry_candidate_count: 0,
    resume_blockers: ["cleanup_unconfirmed"],
    executions: [
      {
        execution_id: "execute-1",
        kind: "execute",
        step_id: "step-1",
        step_description: "review",
        step_abandoned: false,
        step_reconciliation_required: true,
        retry_decline_allowed: false,
        worker: "pi-local",
        generation: 1,
        status: "cancelled",
        reason: "project_stopped",
        cleanup_confirmed: true,
        cleanup_resolution: "trusted_supervisor",
        trace_available: true,
        blockers: [],
        retry_approval_required: false,
        auto_retry_on_resume: false,
      },
      {
        execution_id: "decide-1",
        kind: "decide",
        step_id: null,
        step_description: null,
        step_abandoned: false,
        step_reconciliation_required: false,
        retry_decline_allowed: false,
        worker: "planner",
        generation: 1,
        status: "cancelled",
        reason: "project_stopped",
        cleanup_confirmed: false,
        cleanup_resolution: "unresolved",
        trace_available: false,
        blockers: ["cleanup_unconfirmed"],
        retry_approval_required: false,
        auto_retry_on_resume: false,
      },
    ],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


test("active quarantined retry review does not report autonomous work as blocked", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "interrupted historical work",
      step_abandoned: false,
      step_reconciliation_required: true,
      retry_decline_allowed: true,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: true,
      blockers: ["cleanup_unconfirmed", "reconciliation_required"],
      retry_approval_required: true,
      auto_retry_on_resume: false,
    }],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


test("active quarantine requires attention only when no autonomous work remains", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "attention_required",
    can_resume: false,
    autonomous_work_available: false,
    resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "sole interrupted work",
      step_abandoned: false,
      step_reconciliation_required: true,
      retry_decline_allowed: true,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: true,
      blockers: ["cleanup_unconfirmed", "reconciliation_required"],
      retry_approval_required: true,
      auto_retry_on_resume: false,
    }],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);

  const legacy = {
    ...lifecycle,
    executions: lifecycle.executions.map(({
      step_abandoned,
      step_reconciliation_required,
      retry_decline_allowed,
      ...execution
    }) => execution),
  };
  delete legacy.autonomous_work_available;
  assert.strictEqual(validateProjectLifecyclePayload(legacy, "project-1"), legacy);
});


test("published Fact followed by release keeps quarantine explicit without retry authority", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "published before interruption",
      step_abandoned: false,
      step_reconciliation_required: true,
      retry_decline_allowed: false,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: true,
      blockers: ["cleanup_unconfirmed"],
      retry_approval_required: false,
      auto_retry_on_resume: false,
    }],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


test("active progress trusts server current authority instead of historical blockers", () => {
  const historicalExecute = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: ["active_execution"],
    executions: [{
      execution_id: "historical-execute",
      kind: "execute",
      step_id: "step-1",
      step_description: "fenced by Complete and Reopen",
      step_abandoned: false,
      step_reconciliation_required: false,
      retry_decline_allowed: false,
      worker: "pi-local",
      generation: 1,
      status: "running",
      reason: null,
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: false,
      blockers: ["active_execution"],
      retry_approval_required: false,
      auto_retry_on_resume: false,
    }],
  });
  const legacyDisplayDecision = validLifecycle({
    project_status: "active",
    progress_state: "running",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: [],
    executions: [],
  });

  assert.strictEqual(
    validateProjectLifecyclePayload(historicalExecute, "project-1"),
    historicalExecute,
  );
  assert.strictEqual(
    validateProjectLifecyclePayload(legacyDisplayDecision, "project-1"),
    legacyDisplayDecision,
  );
});


test("legacy active cleanup attention remains valid beside a running Execute", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "attention_required",
    can_resume: false,
    resume_blockers: ["active_execution", "cleanup_unconfirmed"],
    executions: [
      {
        execution_id: "execute-running",
        kind: "execute",
        step_id: "step-1",
        step_description: "running work",
        worker: "pi-local",
        generation: 1,
        status: "running",
        reason: null,
        cleanup_confirmed: false,
        cleanup_resolution: "unresolved",
        trace_available: false,
        blockers: ["active_execution"],
        retry_approval_required: false,
        auto_retry_on_resume: false,
      },
      {
        execution_id: "decide-cancelled",
        kind: "decide",
        step_id: null,
        step_description: null,
        worker: "planner",
        generation: 1,
        status: "cancelled",
        reason: "dispatcher_release",
        cleanup_confirmed: false,
        cleanup_resolution: "unresolved",
        trace_available: false,
        blockers: ["cleanup_unconfirmed"],
        retry_approval_required: false,
        auto_retry_on_resume: false,
      },
    ],
  });
  delete lifecycle.autonomous_work_available;

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


test("explicit Step lifecycle projection must agree across execution rows", () => {
  const execution = {
    kind: "execute",
    step_id: "step-1",
    step_description: "same Step",
    step_reconciliation_required: false,
    retry_decline_allowed: false,
    worker: "pi-local",
    generation: 1,
    status: "succeeded",
    reason: "step.finished",
    cleanup_confirmed: true,
    cleanup_resolution: "trusted_supervisor",
    trace_available: false,
    blockers: [],
    retry_approval_required: false,
    auto_retry_on_resume: false,
  };
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: false,
    executions: [
      { ...execution, execution_id: "execution-1", step_abandoned: false },
      { ...execution, execution_id: "execution-2", step_abandoned: true },
    ],
  });

  assert.throws(
    () => validateProjectLifecyclePayload(lifecycle, "project-1"),
    /invalid project lifecycle response/,
  );
});


test("active abandoned retry history does not restore global attention", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: ["cleanup_unconfirmed"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "operator-declined retry",
      step_abandoned: true,
      step_reconciliation_required: false,
      retry_decline_allowed: false,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: true,
      blockers: ["cleanup_unconfirmed"],
      retry_approval_required: false,
      auto_retry_on_resume: false,
    }],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
  assert.throws(
    () => validateProjectLifecyclePayload({
      ...lifecycle,
      executions: lifecycle.executions.map((execution) => ({
        ...execution,
        step_abandoned: false,
      })),
    }, "project-1"),
    /invalid project lifecycle response/,
  );
  assert.throws(
    () => validateProjectLifecyclePayload({
      ...lifecycle,
      resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
      executions: lifecycle.executions.map((execution) => ({
        ...execution,
        blockers: ["cleanup_unconfirmed", "reconciliation_required"],
        retry_approval_required: true,
      })),
    }, "project-1"),
    /invalid project lifecycle response/,
  );
});


test("legacy abandoned quarantine remains readable without restoring retry actions", () => {
  const lifecycle = validLifecycle({
    project_status: "active",
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
    resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
    executions: [{
      execution_id: "execution-legacy-abandon",
      kind: "execute",
      step_id: "step-legacy",
      step_description: "abandoned before retry-decline existed",
      step_abandoned: true,
      step_reconciliation_required: true,
      retry_decline_allowed: false,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: false,
      blockers: ["cleanup_unconfirmed"],
      retry_approval_required: false,
      auto_retry_on_resume: false,
    }],
  });

  assert.strictEqual(validateProjectLifecyclePayload(lifecycle, "project-1"), lifecycle);
});


for (const cleanupResolution of ["host_reboot_attestation", "process_absence_attestation"]) {
  test(`${cleanupResolution} is distinct from supervisor confirmation`, () => {
    const attested = validLifecycle({
      progress_state: "attention_required",
      can_resume: false,
      resume_blockers: ["reconciliation_required"],
      executions: [{
        execution_id: "execution-1",
        kind: "execute",
        step_id: "step-1",
        step_description: "review",
        worker: "pi-local",
        generation: 1,
        status: "cancelled",
        reason: "stopped",
        cleanup_confirmed: false,
        cleanup_resolution: cleanupResolution,
        trace_available: true,
        blockers: ["reconciliation_required"],
        retry_approval_required: true,
      }],
    });
    assert.strictEqual(validateProjectLifecyclePayload(attested, "project-1"), attested);
  });
}


test("individually valid detail and lifecycle snapshots require the same stopped epoch", async () => {
  const requests = projectWorkspaceRequests((path) => {
    if (path.endsWith("/lifecycle")) return Promise.resolve(validLifecycle({ project_epoch: 2 }));
    return Promise.resolve({
      project: { id: "project-1", status: "stopped", project_epoch: 4 },
    });
  }, "project-1");
  const [detail, lifecycle] = await Promise.all([requests.detail, requests.lifecycle]);

  assert.equal(
    lifecycleMatchesProjectSnapshot(detail.project, lifecycle),
    false,
  );
});


test("project lifecycle authority requires the reviewed stopped detail epoch", () => {
  const lifecycle = validLifecycle({ project_epoch: 2 });
  assert.equal(
    lifecycleMatchesProjectSnapshot(
      { id: "project-1", status: "stopped", project_epoch: 2 },
      lifecycle,
    ),
    true,
  );
  assert.equal(
    lifecycleMatchesProjectSnapshot(
      { id: "project-1", status: "stopped", project_epoch: 4 },
      lifecycle,
    ),
    false,
  );
  assert.equal(
    lifecycleMatchesProjectSnapshot(
      { id: "project-1", status: "active", project_epoch: 2 },
      lifecycle,
    ),
    false,
  );
});


test("Resume confirmation loses authority while lifecycle refreshes or fails", () => {
  const project = { id: "project-1", status: "stopped", project_epoch: 2 };
  const detail = availableDetail(project);
  const available = completeLifecycleRequest(validLifecycle());
  const reviewed = projectLifecycleAuthority(detail, available, "project-1");
  const current = projectLifecycleAuthority(detail, available, "project-1");

  assert.equal(resumeAuthorityRemainsCurrent(reviewed, current), true);
  assert.equal(
    projectLifecycleAuthority(detail, available, "project-1", 1),
    null,
  );
  assert.equal(
    projectLifecycleAuthority(
      beginProjectDetailRequest(detail, 1),
      beginLifecycleRequest(available, 1),
      "project-1",
      1,
    ),
    null,
  );
  assert.equal(
    projectLifecycleAuthority(
      detail,
      failLifecycleRequest(new Error("unavailable")),
      "project-1",
    ),
    null,
  );
  assert.equal(resumeAuthorityRemainsCurrent(reviewed, null), false);
});


test("current lifecycle cannot pair with delayed or failed stale detail", () => {
  const project = { id: "project-1", status: "stopped", project_epoch: 2 };
  const priorDetail = availableDetail(project, 1);
  const currentLifecycle = completeLifecycleRequest(validLifecycle(), 2);
  const delayedDetail = beginProjectDetailRequest(priorDetail, 2);

  assert.strictEqual(delayedDetail.value, priorDetail.value);
  assert.equal(
    projectLifecycleViewAuthority(
      delayedDetail,
      currentLifecycle,
      "project-1",
      2,
    ),
    null,
  );
  assert.equal(
    projectLifecycleAuthority(delayedDetail, currentLifecycle, "project-1", 2),
    null,
  );

  const failedDetail = failProjectDetailRequest(delayedDetail, 2);
  assert.strictEqual(failedDetail.value, priorDetail.value);
  assert.equal(
    projectLifecycleViewAuthority(failedDetail, currentLifecycle, "project-1", 2),
    null,
  );
  assert.equal(
    projectLifecycleAuthority(failedDetail, currentLifecycle, "project-1", 2),
    null,
  );

  const currentDetail = availableDetail(project, 2);
  assert.equal(
    projectLifecycleAuthority(currentDetail, currentLifecycle, "project-1", 2)?.canResume,
    true,
  );
});


test("retry approval keeps one exact receipt command until its reviewed note changes", () => {
  let sequence = 0;
  const makeKey = () => `key-${++sequence}`;
  const first = prepareRetryApprovalSubmission(
    null, "user:1", "p1", "s1", "e1", 1, "reviewed", 3, makeKey,
  );
  const retry = prepareRetryApprovalSubmission(
    first, "user:1", "p1", "s1", "e1", 1, "reviewed", 3, makeKey,
  );
  const changed = prepareRetryApprovalSubmission(
    retry, "user:1", "p1", "s1", "e1", 1, "different review", 3, makeKey,
  );

  assert.strictEqual(retry, first);
  assert.equal(first.expectedResultGeneration, 3);
  assert.equal(changed.key, "key-2");
  assert.deepEqual(buildRetryApprovalRequest(first), {
    path: "/projects/p1/steps/s1/retry-approval",
    options: {
      method: "POST",
      body: { note: "reviewed" },
      headers: {
        "Idempotency-Key": "key-1",
        "X-Rabbit-Expected-Project-Epoch": "3",
        "X-Rabbit-Execution-Id": "e1",
        "X-Rabbit-Generation": "1",
      },
      receiptBacked: true,
    },
  });
});


test("retry approval controller retains an exact command across workspace remounts", () => {
  let changes = 0;
  const controller = createRetryApprovalController(() => {
    changes += 1;
  });
  const command = prepareRetryApprovalSubmission(
    null,
    "user:1",
    "project-1",
    "step-1",
    "execution-1",
    1,
    "reviewed",
    2,
    () => "key-1",
  );

  assert.strictEqual(controller.put(command), command);
  assert.strictEqual(
    controller.getProject("user:1", "project-1")["step-1"],
    command,
  );
  assert.equal(controller.begin(command), true);
  assert.deepEqual(
    controller.getProjectInFlight("user:1", "project-1"),
    { "step-1": true },
  );
  assert.equal(controller.begin(command), false);
  assert.equal(controller.finish(command), true);
  assert.equal(controller.clear(command), true);
  assert.deepEqual(controller.getProject("user:1", "project-1"), {});
  assert.equal(changes, 4);
});


test("a pending receipt retry survives after its execution leaves the projection", () => {
  const command = prepareRetryApprovalSubmission(
    null,
    "user:1",
    "project-1",
    "step-1",
    "execution-1",
    1,
    "reviewed",
    2,
    () => "key-1",
  );
  const projectedExecution = {
    execution_id: "execution-1",
    step_id: "step-1",
    generation: 1,
    retry_approval_required: true,
  };
  assert.equal(retryApprovalCommandMatchesExecution(command, projectedExecution), true);
  assert.deepEqual(
    pendingRetryApprovalCommands(
      { executions: [projectedExecution] },
      { "step-1": command },
    ),
    [],
  );
  assert.deepEqual(
    pendingRetryApprovalCommands(
      { executions: [] },
      { "step-1": command },
    ),
    [command],
  );
});


test("historical receipt replay while active clears the Step slot for a later interruption", () => {
  const controller = createRetryApprovalController();
  const historical = prepareRetryApprovalSubmission(
    null,
    "user:1",
    "project-1",
    "step-1",
    "execution-1",
    1,
    "first review",
    2,
    () => "key-1",
  );
  controller.put(historical);
  const newerLifecycle = validateProjectLifecyclePayload(validLifecycle({
    project_status: "active",
    project_epoch: 4,
    progress_state: "ready",
    can_resume: false,
    autonomous_work_available: true,
  }), "project-1");
  const newerAuthority = projectLifecycleViewAuthority(
    availableDetail(
      { id: "project-1", status: "active", project_epoch: 4 },
      3,
    ),
    completeLifecycleRequest(newerLifecycle, 3),
    "project-1",
    3,
  );

  assert.equal(pendingRetryApprovalCanReplay(historical, newerAuthority), true);
  assert.equal(controller.clear(historical), true);
  const laterInterruption = prepareRetryApprovalSubmission(
    null,
    "user:1",
    "project-1",
    "step-1",
    "execution-2",
    3,
    "second review",
    4,
    () => "key-2",
  );
  assert.strictEqual(controller.put(laterInterruption), laterInterruption);
});


test("historical receipt replay remains available while active or completed", () => {
  const command = prepareRetryApprovalSubmission(
    null,
    "user:1",
    "project-1",
    "step-1",
    "execution-1",
    1,
    "reviewed",
    2,
    () => "key-1",
  );

  for (const [status, progressState] of [
    ["active", "ready"],
    ["completed", "completed"],
  ]) {
    const lifecycle = validateProjectLifecyclePayload(validLifecycle({
      project_status: status,
      progress_state: progressState,
      can_resume: false,
      autonomous_work_available: status === "active",
    }), "project-1");
    const project = { id: "project-1", status, project_epoch: 2 };
    const detailState = availableDetail(project, 4);
    const requestState = completeLifecycleRequest(lifecycle, 4);
    const replayAuthority = projectLifecycleViewAuthority(
      detailState,
      requestState,
      "project-1",
      4,
    );

    assert.equal(lifecycleMatchesProjectView(project, lifecycle), true);
    assert.equal(
      projectLifecycleAuthority(detailState, requestState, "project-1", 4),
      null,
    );
    assert.equal(pendingRetryApprovalCanReplay(command, replayAuthority), true);
    assert.deepEqual(buildRetryApprovalRequest(command).options.headers, {
      "Idempotency-Key": "key-1",
      "X-Rabbit-Expected-Project-Epoch": "2",
      "X-Rabbit-Execution-Id": "execution-1",
      "X-Rabbit-Generation": "1",
    });
    assert.equal(
      projectLifecycleViewAuthority(detailState, requestState, "project-1", 5),
      null,
    );
    assert.equal(
      projectLifecycleViewAuthority(
        availableDetail({ ...project, project_epoch: 3 }, 4),
        requestState,
        "project-1",
        4,
      ),
      null,
    );
  }
});


test("an unverifiable historical receipt remains retryable", () => {
  const error = Object.assign(new Error("unverifiable"), {
    status: 409,
    payload: { detail: { code: "reconciliation_receipt_unverifiable" } },
  });

  assert.equal(isRetryApprovalReceiptUnverifiable(error), true);
  assert.equal(isDefinitiveRetryApprovalError(error), false);
  assert.equal(isDefinitiveRetryApprovalError(Object.assign(new Error(), { status: 409 })), true);
});


test("retry approval accepts only the reviewed execution receipt", () => {
  const command = {
    projectId: "p1",
    stepId: "s1",
    executionId: "e1",
    expectedResultGeneration: 3,
    key: "original-key",
  };
  for (const response of [
    { project_id: "p1", step_id: "s1" },
    {
      project_id: "p1",
      step_id: "s1",
      execution_id: true,
      disposition: "retry_safe",
      generation: 0,
      event_seq: 0,
    },
    {
      project_id: "p1",
      step_id: "s1",
      execution_id: "other-execution",
      disposition: "retry_safe",
      generation: 3,
      event_seq: 4,
    },
    {
      project_id: "p1",
      step_id: "s1",
      execution_id: "e1",
      disposition: "retry_safe",
      generation: 4,
      event_seq: 4,
    },
  ]) {
    assert.throws(
      () => validateRetryApprovalResponse(response, command),
      (error) => error.uncertain === true && error.messageKey === "api.incompleteReceipt",
    );
    assert.equal(command.key, "original-key");
  }
  assert.equal(
    validateRetryApprovalResponse({
      project_id: "p1",
      step_id: "s1",
      execution_id: "e1",
      disposition: "retry_safe",
      generation: 3,
      event_seq: 4,
    }, command).execution_id,
    "e1",
  );
});


test("lifecycle status distinguishes active readiness from attention", () => {
  const t = (key) => key;
  assert.deepEqual(
    lifecycleProgressMeta(t, { progress_state: "ready" }),
    { tone: "info", label: "lifecycle.ready" },
  );
  assert.deepEqual(
    lifecycleProgressMeta(t, { progress_state: "attention_required" }),
    { tone: "danger", label: "lifecycle.attentionRequired" },
  );
});


test("project summary reports running only while a Worker is executing", () => {
  const active = {
    status: "active",
    decide: null,
    decide_generation: 3,
    decision_event_pending: false,
    knowledge_revision: 4,
    acknowledged_knowledge_revision: 4,
    working_step_count: 0,
    unclaimed_step_count: 0,
  };
  assert.equal(projectSummaryProgressState({ ...active, decide: { worker: "planner" } }), "running");
  assert.equal(projectSummaryProgressState({ ...active, working_step_count: 1 }), "running");
  assert.equal(projectSummaryProgressState({ ...active, decision_event_pending: true }), "ready");
  assert.equal(
    projectSummaryProgressState({ ...active, knowledge_revision: 5 }),
    "ready",
  );
  assert.equal(projectSummaryProgressState({ ...active, unclaimed_step_count: 1 }), "ready");
  assert.equal(projectSummaryProgressState({ ...active, decide_generation: 0 }), "ready");
  assert.equal(projectSummaryProgressState(active), "attention_required");
  assert.equal(projectSummaryProgressState({ status: "completed" }), "completed");
  assert.equal(projectSummaryProgressState({ status: "stopped" }), "stopped");
});


test("projectSummaryProgressState does not infer Ready from a queued Step with 65 quarantines", () => {
  const sample = Array.from({ length: 64 }, (_, i) => `s${String(i + 1).padStart(3, "0")}`);
  const project = { status: "active", unclaimed_step_count: 1, working_step_count: 0, decide: null,
    decide_generation: 1, decision_event_pending: false, knowledge_revision: 4, acknowledged_knowledge_revision: 4,
    reconciliation_required_count: 65, reconciliation_required_step_ids: sample };
  assert.equal(projectSummaryProgressState(project), "attention_required");
  assert.equal(projectSummaryProgressState({ ...project, reconciliation_required_count: 64 }), "ready");
  assert.equal(projectSummaryProgressState({ ...project, working_step_count: 1 }), "running");
  assert.equal(projectSummaryProgressState({ ...project, decide: { worker: "planner" } }), "running");
  for (const trigger of [{ decide_generation: 0 }, { decision_event_pending: true }, { knowledge_revision: 5 }]) {
    assert.equal(projectSummaryProgressState({ ...project, ...trigger }), "ready");
  }
});


test("projectSummaryProgressState shows attention for a clean stopped project under review hold", () => {
  const project = {
    status: "stopped",
    execution_cleanup_pending: false,
    project_review_held: false,
  };
  assert.equal(projectSummaryProgressState(project), "stopped");
  assert.equal(
    projectSummaryProgressState({ ...project, project_review_held: true }),
    "attention_required",
  );
});


test("projectSummaryProgressState shows attention for an active project with queued work under review hold", () => {
  const project = {
    status: "active",
    execution_cleanup_pending: false,
    decide_generation: 1,
    unclaimed_step_count: 1,
    project_review_held: false,
  };
  assert.equal(projectSummaryProgressState(project), "ready");
  assert.equal(
    projectSummaryProgressState({ ...project, project_review_held: true }),
    "attention_required",
  );
});


test("projectSummaryCounts classifies cleanup-pending projects like the filter without changing raw totals", () => {
  const projects = [
    { status: "active", decide: { worker: "planner" } },
    { status: "completed", execution_cleanup_pending: true },
    { status: "stopped", execution_cleanup_pending: true },
    { status: "stopped", execution_cleanup_pending: false },
  ];
  const counts = projectSummaryCounts(projects);

  assert.equal(counts.total, projects.length);
  assert.deepEqual(counts.byStatus, { active: 1, completed: 1, stopped: 2 });
  assert.deepEqual(counts.byProgress, {
    ready: 0, running: 1, attention_required: 2, stopped: 1, completed: 0,
  });
  for (const [filter, count] of Object.entries(counts.byProgress)) {
    assert.equal(count, projects.filter((project) => projectSummaryProgressState(project) === filter).length);
  }
});


test("active projects without running or queued work require attention", () => {
  assert.strictEqual(
    validateProjectLifecyclePayload(validLifecycle({
      project_status: "active",
      progress_state: "attention_required",
      can_resume: false,
      autonomous_work_available: false,
    }), "project-1").progress_state,
    "attention_required",
  );
  assert.throws(
    () => validateProjectLifecyclePayload(validLifecycle({
      project_status: "active",
      progress_state: "ready",
      can_resume: false,
      autonomous_work_available: false,
    }), "project-1"),
    /invalid project lifecycle response/,
  );
});


test("retry decline authority joins the current lifecycle and ProjectDetail Step", () => {
  const lifecycle = validateProjectLifecyclePayload(validLifecycle({
    project_status: "active",
    project_epoch: 2,
    progress_state: "attention_required",
    can_resume: false,
    autonomous_work_available: false,
    resume_blockers: ["cleanup_unconfirmed", "reconciliation_required"],
    executions: [{
      execution_id: "execution-1",
      kind: "execute",
      step_id: "step-1",
      step_description: "interrupted work",
      step_abandoned: false,
      step_reconciliation_required: true,
      retry_decline_allowed: true,
      worker: "pi-local",
      generation: 1,
      status: "cancelled",
      reason: "dispatcher_release",
      cleanup_confirmed: false,
      cleanup_resolution: "unresolved",
      trace_available: true,
      blockers: ["cleanup_unconfirmed", "reconciliation_required"],
      retry_approval_required: true,
      auto_retry_on_resume: false,
    }],
  }), "project-1");
  const execution = lifecycle.executions[0];
  const detail = {
    project: { id: "project-1", status: "active", project_epoch: 2 },
    steps: [{
      id: "step-1",
      to: null,
      concluded_at: null,
      worker: null,
      abandoned: false,
    }],
    reconciliation_required_step_ids: ["step-1"],
  };
  const lifecycleState = completeLifecycleRequest(lifecycle, 7);
  const authorityFor = (value) => retryDeclineAuthority(
    completeProjectDetailRequest(value, 7),
    lifecycleState,
    "project-1",
    execution,
    7,
  );
  const authority = authorityFor(detail);
  assert.deepEqual(authority, {
    projectId: "project-1",
    projectEpoch: 2,
    executionId: "execution-1",
    stepId: "step-1",
    generation: 1,
  });
  assert.equal(retryDeclineAuthorityRemainsCurrent(authority, authority), true);

  const contradictoryDetails = [
    { ...detail, steps: [] },
    { ...detail, reconciliation_required_step_ids: [] },
    { ...detail, reconciliation_required_step_ids: undefined },
    { ...detail, steps: [{ ...detail.steps[0], to: "fact-1" }] },
    { ...detail, steps: [{ ...detail.steps[0], concluded_at: "2026-01-01T00:00:00Z" }] },
    { ...detail, steps: [{ ...detail.steps[0], worker: "pi-local" }] },
    { ...detail, steps: [{ ...detail.steps[0], abandoned: true }] },
  ];
  for (const contradictory of contradictoryDetails) {
    assert.equal(authorityFor(contradictory), null);
  }
  assert.equal(
    retryDeclineAuthorityRemainsCurrent(authority, { ...authority, generation: 2 }),
    false,
  );
});
