import assert from "node:assert/strict";
import test from "node:test";

import { availableWorkerPresets, workerDraftForPiBackend } from "./workerPresets.js";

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

test("switching Pi SDK on forces Execute-only and switching back preserves it", () => {
  const sdk = workerDraftForPiBackend(
    { task_types: ["decide", "execute"], env: { PI_BASE_URL: "http://provider", PI_PROVIDER_API: "openai" } },
    "sdk",
  );
  assert.deepEqual(sdk.task_types, ["execute"]);
  assert.equal(sdk.env.PI_BASE_URL, "");
  assert.equal(sdk.env.PI_PROVIDER_API, "");

  const cli = workerDraftForPiBackend(sdk, "cli");
  assert.deepEqual(cli.task_types, ["execute"]);
});
