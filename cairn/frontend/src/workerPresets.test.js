import assert from "node:assert/strict";
import test from "node:test";

import { availableWorkerPresets } from "./workerPresets.js";

const presets = [
  { id: "pi-openai-chat", type: "pi" },
  { id: "codex", type: "codex" },
];

test("SDK worker edits hide same-type CLI presets until backend is changed", () => {
  assert.deepEqual(
    availableWorkerPresets({ type: "pi", pi_execute_backend: "sdk" }, presets),
    [presets[1]],
  );
  assert.deepEqual(
    availableWorkerPresets({ type: "pi", pi_execute_backend: "cli" }, presets),
    presets,
  );
});
