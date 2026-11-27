import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest } from "../src/api.js";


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
      assert.match(error.message, /操作可能已生效/);
      assert.doesNotMatch(error.message, /使用原提交重试/);
      assert.equal(error.uncertain, true);
      return true;
    },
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
      assert.match(error.message, /使用原提交重试/);
      assert.equal(error.uncertain, true);
      return true;
    },
  );
});
