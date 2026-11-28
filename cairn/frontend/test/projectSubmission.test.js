import assert from "node:assert/strict";
import test from "node:test";

import { createTranslator, resolveLocalizedMessage } from "../src/i18n/core.js";
import {
  createProjectStatusController,
  createProjectStatusRefreshRegistry,
  projectStatusSessionExpiredToast,
  projectStatusUpdatedToast,
  prepareProjectStatusSubmission,
  prepareProjectSubmission,
  prepareSubmission,
  projectIdFromCreation,
  projectStatusErrorToast,
  validateProjectStatusResponse,
} from "../src/projectSubmission.js";


test("project status toasts resolve after a delayed locale switch and have fresh identity", () => {
  const rawErrorToast = projectStatusErrorToast(new Error("raw server detail"));
  const fallbackToast = projectStatusErrorToast(new Error());
  const firstSuccess = projectStatusUpdatedToast();
  const secondSuccess = projectStatusUpdatedToast();

  assert.notStrictEqual(firstSuccess, secondSuccess);
  assert.equal(resolveLocalizedMessage(firstSuccess, createTranslator("en")), "Project status updated");
  assert.equal(resolveLocalizedMessage(projectStatusSessionExpiredToast(), createTranslator("en")), "Your session has expired. Sign in again.");
  assert.equal(resolveLocalizedMessage(fallbackToast, createTranslator("en")), "Operation failed");
  assert.equal(resolveLocalizedMessage(secondSuccess, createTranslator("ko-KR")), "프로젝트 상태를 업데이트했습니다");
  assert.equal(resolveLocalizedMessage(rawErrorToast, createTranslator("ko-KR")), "raw server detail");
});


test("an unreadable committed response keeps the key for an unchanged retry", () => {
  const body = { title: "Rabbit", origin: "start", goal: "finish", hints: [] };
  const pending = prepareProjectSubmission(null, body, () => "submission-1");

  assert.throws(() => projectIdFromCreation(null), /响应不完整/);
  const retry = prepareProjectSubmission(pending, body, () => "submission-2");

  assert.strictEqual(retry, pending);
  assert.equal(retry.key, "submission-1");
});


test("an unchanged text action keeps its submission key after failure", () => {
  const pending = prepareSubmission(null, { text: "evidence" }, () => "hint-key-1");
  const retry = prepareSubmission(pending, { text: "evidence" }, () => "hint-key-2");

  assert.strictEqual(retry, pending);
  assert.equal(retry.key, "hint-key-1");
});


test("project status controller retains the original command across poll, navigation, and auth", async () => {
  const controller = createProjectStatusController();
  const pending = controller.create("user-a", "project-a", "stopped", 0, () => "status-1");
  const requests = [];
  let rejectFirst;
  const firstSend = (request) => {
    requests.push(request);
    return new Promise((resolve, reject) => {
      rejectFirst = reject;
    });
  };

  const displayedByProject = new Map([
    ["project-a", { id: "project-a", status: "active", project_epoch: 0 }],
    ["project-b", { id: "project-b", status: "active", project_epoch: 4 }],
  ]);
  const visibleStatusControl = (actorId, projectId) => {
    const retry = controller.getPending(actorId, projectId);
    if (retry) return { kind: "retry", command: retry };
    const displayed = displayedByProject.get(projectId);
    return {
      kind: "new",
      targetStatus: displayed.status === "active" ? "stopped" : "active",
      expectedEpoch: displayed.project_epoch,
    };
  };

  const firstAttempt = controller.submit("user-a", pending, firstSend);
  displayedByProject.set("project-a", { id: "project-a", status: "stopped", project_epoch: 1 });
  assert.deepEqual(visibleStatusControl("user-a", "project-a"), {
    kind: "retry",
    command: pending,
  });
  assert.equal(controller.isInFlight("user-a", "project-a"), true);

  const otherActorAttempt = await controller.submit("user-b", pending, (request) => {
    requests.push(request);
    throw new Error("another actor must not send the command");
  });
  assert.deepEqual(otherActorAttempt, { started: false });
  const overlapping = await controller.submit("user-a", pending, (request) => {
    requests.push(request);
    throw new Error("overlapping send must not run");
  });
  assert.deepEqual(overlapping, { started: false });
  assert.equal(requests.length, 1);

  let currentProjectId = "project-b";
  assert.deepEqual(visibleStatusControl("user-a", currentProjectId), {
    kind: "new",
    targetStatus: "stopped",
    expectedEpoch: 4,
  });
  currentProjectId = null;
  assert.equal(controller.getPending("user-a", currentProjectId), undefined);
  currentProjectId = "project-a";
  assert.strictEqual(visibleStatusControl("user-a", currentProjectId).command, pending);
  assert.equal(controller.getPending("user-b", "project-a"), undefined);
  assert.strictEqual(controller.getPending("user-a", "project-a"), pending);

  rejectFirst(new Error("response lost"));
  await assert.rejects(firstAttempt, /response lost/);
  assert.strictEqual(controller.getPending("user-a", "project-a"), pending);

  const retried = await controller.submit("user-a", pending, async (request) => {
    requests.push(request);
    return { id: "project-a", status: "stopped", project_epoch: 1 };
  });
  assert.equal(retried.started, true);
  assert.equal(requests.length, 2);
  assert.deepEqual(requests[1], requests[0]);
  assert.deepEqual(requests[1], {
    path: "/projects/project-a/status",
    options: {
      method: "PUT",
      body: { status: "stopped" },
      headers: {
        "Idempotency-Key": "status-1",
        "X-Rabbit-Expected-Project-Epoch": "0",
      },
      receiptBacked: true,
    },
  });
  assert.equal(controller.getPending("user-a", "project-a"), undefined);
});


test("project status auth errors retain commands while definitive route errors clear them", async () => {
  for (const status of [401, 403]) {
    const controller = createProjectStatusController();
    const pending = controller.create("user-a", `auth-${status}`, "stopped", 2, () => `key-${status}`);
    const error = Object.assign(new Error(`HTTP ${status}`), { status });
    await assert.rejects(
      controller.submit("user-a", pending, async () => { throw error; }),
      error,
    );
    assert.strictEqual(controller.getPending("user-a", `auth-${status}`), pending);
  }

  for (const status of [404, 409, 422]) {
    const controller = createProjectStatusController();
    const pending = controller.create("user-a", `route-${status}`, "stopped", 2, () => `key-${status}`);
    const error = Object.assign(new Error(`HTTP ${status}`), { status });
    await assert.rejects(
      controller.submit("user-a", pending, async () => { throw error; }),
      error,
    );
    assert.equal(controller.getPending("user-a", `route-${status}`), undefined);
  }
});


test("creating a status command refuses to replace the actor and project pending command", () => {
  const controller = createProjectStatusController();
  const first = controller.create("user-a", "proj_001", "stopped", 4, () => "status-1");

  assert.equal(controller.create("user-a", "proj_001", "active", 5, () => "status-2"), null);
  assert.strictEqual(controller.getPending("user-a", "proj_001"), first);
  assert.equal(controller.getPending("user-b", "proj_001"), undefined);
});


test("project refresh sequences retain X while a later Y notice arrives", () => {
  const registry = createProjectStatusRefreshRegistry();
  const initialX = registry.getProjectSequence("user-a", "project-x");
  let xLoading = true;
  let consumedX = initialX;

  const xSequence = registry.publish("user-a", "project-x");
  if (!xLoading) consumedX = registry.getProjectSequence("user-a", "project-x");
  const ySequence = registry.publish("user-a", "project-y");
  xLoading = false;
  consumedX = registry.getProjectSequence("user-a", "project-x");

  assert.ok(xSequence > initialX);
  assert.ok(ySequence > xSequence);
  assert.equal(consumedX, xSequence);
  assert.equal(registry.getProjectSequence("user-a", "project-x"), xSequence);
  assert.equal(registry.getProjectSequence("user-a", "project-y"), ySequence);
  assert.equal(registry.getActorSequence("user-a"), ySequence);
  assert.equal(registry.getActorSequence("user-b"), 0);
});


test("confirmed project deletion discards only that actor and project command", () => {
  const controller = createProjectStatusController();
  controller.create("user-a", "project-a", "stopped", 1, () => "a-1");
  const otherProject = controller.create("user-a", "project-b", "stopped", 2, () => "a-2");
  const otherActor = controller.create("user-b", "project-a", "stopped", 3, () => "b-1");

  assert.equal(controller.discard("user-a", "project-a"), true);
  assert.equal(controller.getPending("user-a", "project-a"), undefined);
  assert.strictEqual(controller.getPending("user-a", "project-b"), otherProject);
  assert.strictEqual(controller.getPending("user-b", "project-a"), otherActor);
  assert.equal(controller.discard("user-a", "project-a"), false);
});


test("discard keeps in-flight identity cleanup from deleting a later command", async () => {
  const controller = createProjectStatusController();
  const first = controller.create("user-a", "project-a", "stopped", 1, () => "a-1");
  let finishFirst;
  const firstAttempt = controller.submit("user-a", first, () => new Promise((resolve) => {
    finishFirst = resolve;
  }));

  assert.equal(controller.discard("user-a", "project-a"), true);
  const replacement = controller.create("user-a", "project-a", "active", 2, () => "a-2");
  assert.ok(replacement);
  assert.equal(controller.isInFlight("user-a", "project-a"), true);
  finishFirst({ id: "project-a", status: "stopped", project_epoch: 2 });
  await firstAttempt;

  assert.strictEqual(controller.getPending("user-a", "project-a"), replacement);
  assert.equal(controller.isInFlight("user-a", "project-a"), false);
});


test("project status command signature changes with every canonical input", () => {
  const first = prepareProjectStatusSubmission(null, "user-a", "proj_001", "stopped", 4, () => "status-1");
  for (const [actorId, projectId, status, epoch, key] of [
    ["user-a", "proj_001", "active", 4, "status-2"],
    ["user-a", "proj_001", "stopped", 5, "status-3"],
    ["user-a", "proj_002", "stopped", 4, "status-4"],
    ["user-b", "proj_001", "stopped", 4, "status-5"],
  ]) {
    const changed = prepareProjectStatusSubmission(first, actorId, projectId, status, epoch, () => key);
    assert.notEqual(changed.signature, first.signature);
    assert.equal(changed.key, key);
  }
});


test("project status response validation requires the exact increment and matching data", () => {
  const command = prepareProjectStatusSubmission(null, "user-a", "proj_001", "stopped", 7, () => "status-1");
  assert.equal(
    validateProjectStatusResponse(
      { id: "proj_001", status: "stopped", project_epoch: 8 },
      command,
    ).project_epoch,
    8,
  );
  for (const invalid of [
    null,
    { id: "other", status: "stopped", project_epoch: 8 },
    { id: "proj_001", status: "active", project_epoch: 8 },
    { id: "proj_001", status: "stopped" },
    { id: "proj_001", status: "stopped", project_epoch: 7 },
    { id: "proj_001", status: "stopped", project_epoch: 8.5 },
    { id: "proj_001", status: "stopped", project_epoch: 9 },
  ]) {
    assert.throws(
      () => validateProjectStatusResponse(invalid, command),
      (error) => error.uncertain === true && error.messageKey === "api.incompleteReceipt",
    );
  }
});


test("changing the request body creates a new logical submission key", () => {
  const first = prepareProjectSubmission(
    null,
    { title: "first", origin: "start", goal: "finish" },
    () => "submission-1",
  );
  const changed = prepareProjectSubmission(
    first,
    { title: "second", origin: "start", goal: "finish" },
    () => "submission-2",
  );

  assert.equal(changed.key, "submission-2");
  assert.equal(projectIdFromCreation({ project: { id: "proj_001" } }), "proj_001");
});
