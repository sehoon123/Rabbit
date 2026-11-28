import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest } from "../src/api.js";
import { createTranslator, resolveLocalizedMessage } from "../src/i18n/core.js";

function malformedSuccess() {
  return new Response("{", {
    status: 201,
    headers: { "Content-Type": "application/json" },
  });
}

function useFetch(context, implementation) {
  const originalFetch = globalThis.fetch;
  context.after(() => {
    globalThis.fetch = originalFetch;
  });
  globalThis.fetch = implementation;
}

test("a malformed success from a non-receipted writer keeps uncertainty and a stable message key", async (context) => {
  useFetch(context, async () => malformedSuccess());

  await assert.rejects(
    apiRequest("/api/templates", { method: "POST", body: { title: "Template" } }),
    (error) => {
      assert.equal(error.messageKey, "api.incompleteUncertain");
      assert.deepEqual(error.messageParams, {});
      assert.equal(error.uncertain, true);
      return true;
    },
  );
});

test("a delayed API fallback resolves with the locale current after the response", async (context) => {
  let release;
  useFetch(context, () => new Promise((resolve) => { release = resolve; }));
  const request = apiRequest("/api/templates", { method: "POST", body: { title: "Template" } });

  release(malformedSuccess());
  const error = await request.catch((caught) => caught);
  const toast = {
    message: error.message,
    messageKey: error.messageKey,
    messageParams: error.messageParams,
  };
  assert.match(resolveLocalizedMessage(toast, createTranslator("en")), /operation may have succeeded/);
  assert.match(resolveLocalizedMessage(toast, createTranslator("ko-KR")), /작업이 반영되었을 수 있으므로/);
});

test("a malformed success from a receipt-backed writer requests same-key retry", async (context) => {
  useFetch(context, async () => malformedSuccess());

  await assert.rejects(
    apiRequest("/projects", {
      method: "POST",
      body: { title: "Rabbit" },
      receiptBacked: true,
    }),
    (error) => {
      assert.equal(error.messageKey, "api.incompleteReceipt");
      assert.equal(error.uncertain, true);
      return true;
    },
  );
});

test("raw server detail and payload remain unchanged", async (context) => {
  const payload = { detail: "raw server evidence", evidence: { id: "ev-1" } };
  useFetch(context, async () => new Response(JSON.stringify(payload), {
    status: 400,
    headers: { "Content-Type": "application/json" },
  }));

  await assert.rejects(apiRequest("/api/example"), (error) => {
    assert.equal(error.message, "raw server evidence");
    assert.deepEqual(error.payload, payload);
    assert.equal(error.messageKey, undefined);
    return true;
  });
});
