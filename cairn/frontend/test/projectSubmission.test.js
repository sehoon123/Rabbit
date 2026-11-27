import assert from "node:assert/strict";
import test from "node:test";

import {
  prepareProjectSubmission,
  prepareSubmission,
  projectIdFromCreation,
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
