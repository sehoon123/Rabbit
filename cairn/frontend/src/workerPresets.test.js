import assert from "node:assert/strict";
import test from "node:test";

import { createTranslator } from "./i18n/core.js";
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

test("SDK health messages use the injected translator", () => {
  const sdk = { type: "pi", pi_execute_backend: "sdk" };
  const cli = { type: "pi", pi_execute_backend: "cli" };
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(workerTestSuccessMessage(ko, sdk, "sdk"), "sdk 로컬 SDK 사전 점검 통과");
  assert.equal(workerTestSuccessMessage(en, cli, "cli"), "cli connectivity passed");
  assert.equal(batchWorkerTestSuccessMessage(ko, [sdk, cli], 2), "일괄 테스트 완료: Worker 2개 점검 통과");
  assert.equal(batchWorkerTestSuccessMessage(en, [sdk], 1), "Batch test complete: 1 Worker local SDK preflight checks passed");
  assert.equal(batchWorkerTestSuccessMessage(ko, [cli], 1), "일괄 테스트 완료: Worker 1개 연결 확인");
});
