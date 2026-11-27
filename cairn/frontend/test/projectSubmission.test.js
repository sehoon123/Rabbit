import assert from "node:assert/strict";
import test from "node:test";

import {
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


test("project status retries reuse a key only for the same canonical inputs", () => {
  const first = prepareProjectStatusSubmission(null, "proj_001", "stopped", 4, () => "status-1");
  assert.strictEqual(
    prepareProjectStatusSubmission(first, "proj_001", "stopped", 4, () => "status-2"),
    first,
  );
  assert.equal(
    prepareProjectStatusSubmission(first, "proj_001", "active", 4, () => "status-2").key,
    "status-2",
  );
  assert.equal(
    prepareProjectStatusSubmission(first, "proj_001", "stopped", 5, () => "status-3").key,
    "status-3",
  );
  assert.equal(
    prepareProjectStatusSubmission(first, "proj_002", "stopped", 4, () => "status-4").key,
    "status-4",
  );
});


test("project status response validation accepts only the requested bounded epoch", () => {
  assert.equal(
    validateProjectStatusResponse(
      { id: "proj_001", status: "active", project_epoch: 7 },
      "proj_001",
      "active",
      7,
    ).project_epoch,
    7,
  );
  assert.equal(
    validateProjectStatusResponse(
      { id: "proj_001", status: "stopped", project_epoch: 8 },
      "proj_001",
      "stopped",
      7,
    ).project_epoch,
    8,
  );
  for (const invalid of [
    null,
    { id: "other", status: "stopped", project_epoch: 8 },
    { id: "proj_001", status: "active", project_epoch: 8 },
    { id: "proj_001", status: "stopped" },
    { id: "proj_001", status: "stopped", project_epoch: -1 },
    { id: "proj_001", status: "stopped", project_epoch: 7.5 },
    { id: "proj_001", status: "stopped", project_epoch: 9 },
  ]) {
    assert.throws(
      () => validateProjectStatusResponse(invalid, "proj_001", "stopped", 7),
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
