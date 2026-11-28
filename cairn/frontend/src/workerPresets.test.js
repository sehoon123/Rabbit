import assert from "node:assert/strict";
import test from "node:test";

import {
  availableWorkerPresets,
  batchWorkerTestSuccessMessage,
  workerDraftForPiBackend,
  workerTestSuccessMessage,
} from "./workerPresets.js";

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

test("SDK health success is described as local preflight, not connectivity", () => {
  const sdk = { type: "pi", pi_execute_backend: "sdk" };
  const cli = { type: "pi", pi_execute_backend: "cli" };
  assert.equal(workerTestSuccessMessage(sdk, "sdk"), "sdk 本地 SDK 预检通过");
  assert.equal(workerTestSuccessMessage(cli, "cli"), "cli 连通性正常");
  assert.equal(batchWorkerTestSuccessMessage([sdk, cli], 2), "批量测试完成：2 个 Worker 检查通过");
  assert.equal(batchWorkerTestSuccessMessage([sdk], 1), "批量测试完成：1 个 Worker 本地 SDK 预检通过");
  assert.equal(batchWorkerTestSuccessMessage([cli], 1), "批量测试完成：1 个 Worker 连通性正常");
});
