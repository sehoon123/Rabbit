import assert from "node:assert/strict";
import test from "node:test";

import {
  buildProjectStatusRequest,
  prepareProjectStatusSubmission,
  prepareProjectSubmission,
  prepareSubmission,
  projectIdFromCreation,
  validateProjectStatusResponse,
} from "../src/projectSubmission.js";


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


test("project status retries retain the original command after displayed state changes", () => {
  const pending = prepareProjectStatusSubmission(null, "proj_001", "stopped", 0, () => "status-1");
  const displayedAfterPoll = { id: "proj_001", status: "stopped", project_epoch: 1 };
  const retry = buildProjectStatusRequest(pending);

  assert.deepEqual(displayedAfterPoll, { id: "proj_001", status: "stopped", project_epoch: 1 });
  assert.deepEqual(retry, {
    path: "/projects/proj_001/status",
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
  assert.strictEqual(
    prepareProjectStatusSubmission(pending, "proj_001", "stopped", 0, () => "status-2"),
    pending,
  );
});


test("project status command signature changes with every canonical input", () => {
  const first = prepareProjectStatusSubmission(null, "proj_001", "stopped", 4, () => "status-1");
  for (const [projectId, status, epoch, key] of [
    ["proj_001", "active", 4, "status-2"],
    ["proj_001", "stopped", 5, "status-3"],
    ["proj_002", "stopped", 4, "status-4"],
  ]) {
    const changed = prepareProjectStatusSubmission(first, projectId, status, epoch, () => key);
    assert.notEqual(changed.signature, first.signature);
    assert.equal(changed.key, key);
  }
});


test("project status response validation requires the exact increment and matching data", () => {
  const command = prepareProjectStatusSubmission(null, "proj_001", "stopped", 7, () => "status-1");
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
      (error) => error.uncertain === true,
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
