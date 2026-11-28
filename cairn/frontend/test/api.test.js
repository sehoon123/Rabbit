import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest, configureApiTranslator } from "../src/api.js";
import { createTranslator } from "../src/i18n/core.js";

configureApiTranslator(createTranslator("ko-KR"));


function useMalformedSuccess(context) {
  const originalFetch = globalThis.fetch;
  context.after(() => {
    globalThis.fetch = originalFetch;
  });
  globalThis.fetch = async () =>
    new Response("{", {
      status: 201,
      headers: { "Content-Type": "application/json" },
    });
}


test("a malformed success from a non-receipted writer warns before retry", async (context) => {
  useMalformedSuccess(context);

  await assert.rejects(
    apiRequest("/api/templates", { method: "POST", body: { title: "Template" } }),
    (error) => {
      assert.match(error.message, /작업이 반영되었을 수 있으므로/);
      assert.doesNotMatch(error.message, /원래 제출 내용/);
      assert.equal(error.uncertain, true);
      return true;
    },
  );
});


test("API errors use the injected runtime translator", async (context) => {
  useMalformedSuccess(context);
  configureApiTranslator(createTranslator("en"));
  context.after(() => configureApiTranslator(createTranslator("ko-KR")));

  await assert.rejects(
    apiRequest("/api/templates", { method: "POST", body: { title: "Template" } }),
    /operation may have succeeded/,
  );
});


test("a malformed success from a receipt-backed writer requests same-key retry", async (context) => {
  useMalformedSuccess(context);

  await assert.rejects(
    apiRequest("/projects", {
      method: "POST",
      body: { title: "Rabbit" },
      receiptBacked: true,
    }),
    (error) => {
      assert.match(error.message, /원래 제출 내용으로 다시 시도/);
      assert.equal(error.uncertain, true);
      return true;
    },
  );
});
