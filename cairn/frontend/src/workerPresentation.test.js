import assert from "node:assert/strict";
import test from "node:test";

import { createTranslator, resolveLocalizedMessage } from "./i18n/core.js";
import { healthLabel, outcomeLabel, workerStatusLabel } from "./utils.js";

const ko = createTranslator("ko-KR");
const en = createTranslator("en");

test("Worker metadata headings use the exact Korean and English labels", () => {
  const labels = ["worker.provider", "worker.model", "worker.runtime"];
  assert.deepEqual(labels.map((key) => ko(key)), ["제공자", "모델", "실행 환경"]);
  assert.deepEqual(labels.map((key) => en(key)), ["Provider", "Model", "Runtime"]);
});

test("Worker model search indexes the displayed fallback and the legacy missing-model token", async () => {
  const { workerModelLabel, workerModelSearchText } = await import("./workerPresentation.js");
  const rawModel = "  provider/raw-model {model}\n原文 ";
  const worker = Object.freeze({ env: Object.freeze({ ANTHROPIC_MODEL: rawModel, CODEX_MODEL: "other-model", PI_MODEL: "other-pi" }) });
  for (const [t, expectedLabel] of [[ko, "모델 미설정"], [en, "No model configured"]]) {
    const label = workerModelLabel(t, {});
    const search = workerModelSearchText(t, {});
    assert.equal(label, expectedLabel);
    assert.ok(search.includes(label), `search is missing the displayed label ${label}`);
    assert.ok(search.includes("未配置模型"));
    assert.equal(workerModelLabel(t, worker), rawModel);
    assert.equal(workerModelSearchText(t, worker), rawModel);
  }
  assert.equal(workerModelSearchText(() => assert.fail("configured model text must not be translated"), worker), rawModel);
});

test("Pi wrapper label and search use the wrapper model, not another driver's environment", async () => {
  const { workerModelLabel, workerModelSearchText } = await import("./workerPresentation.js");
  const wrapper = { type: "pi", env: { CODEX_MODEL: "unrelated" }, display_model: "provider/wrapper-model" };
  for (const t of [en, ko]) {
    assert.equal(workerModelLabel(t, wrapper), wrapper.display_model);
    assert.equal(workerModelSearchText(t, wrapper), wrapper.display_model);
    assert.equal(workerModelLabel(t, { ...wrapper, env: { PI_MODEL: "explicit" } }), "explicit");
  }
});

test("Worker errors and test notices defer app copy but preserve raw server detail", async () => {
  const { workerLoadErrorDescriptor, workerTestFailureDescriptor } = await import("./workerPresentation.js");
  const raw = "원문\nhttps://example.test/cli?arg={worker}\n原文 ";
  const rawError = workerLoadErrorDescriptor({ message: raw, messageKey: "common.operationFailed", uncertain: true }, "worker.statusUnavailable");
  for (const t of [ko, en]) assert.equal(resolveLocalizedMessage(rawError, t), raw);
  assert.equal(rawError.uncertain, true);
  const fallback = workerLoadErrorDescriptor({}, "worker.statusUnavailable");
  assert.notEqual(resolveLocalizedMessage(fallback, ko), resolveLocalizedMessage(fallback, en));
  const worker = "Worker 원문 {detail}";
  const feedback = workerTestFailureDescriptor({ worker_name: worker, preview: raw, stderr_preview: "other" });
  assert.notEqual(resolveLocalizedMessage(feedback, ko), resolveLocalizedMessage(feedback, en));
  for (const t of [ko, en]) {
    const rendered = resolveLocalizedMessage(feedback, t);
    assert.ok(rendered.includes(worker));
    assert.ok(rendered.includes(raw));
    assert.ok(!rendered.includes("other"));
  }
  const missingDetail = workerTestFailureDescriptor({ worker_name: worker });
  assert.notEqual(resolveLocalizedMessage(missingDetail, ko), resolveLocalizedMessage(missingDetail, en));
});

test("Worker status, health and outcome helpers localize known labels and preserve unknowns", () => {
  for (const [label, known] of [[workerStatusLabel, "busy"], [healthLabel, "warning"], [outcomeLabel, "released"]]) {
    assert.notEqual(label(ko, known), label(en, known));
    for (const raw of ["Future-Value 원문", "__proto__", "toString"]) {
      assert.equal(label(ko, raw), raw);
      assert.equal(label(en, raw), raw);
    }
  }
});
