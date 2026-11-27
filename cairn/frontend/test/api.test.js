import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest } from "../src/api.js";


test("a successful response with malformed JSON is an uncertain failure", async (context) => {
  const originalFetch = globalThis.fetch;
  context.after(() => {
    globalThis.fetch = originalFetch;
  });
  globalThis.fetch = async () =>
    new Response("{", {
      status: 201,
      headers: { "Content-Type": "application/json" },
    });

  await assert.rejects(
    apiRequest("/projects", { method: "POST", body: { title: "Rabbit" } }),
    /响应不完整/,
  );
});
