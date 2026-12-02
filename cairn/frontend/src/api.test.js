import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest } from "./api.js";


test("apiRequest does not add a deadline to mutations that do not opt in", async (t) => {
  const timeout = t.mock.method(AbortSignal, "timeout");
  t.mock.method(globalThis, "fetch", async (_path, options) => {
    assert.equal(options.method, "DELETE");
    assert.equal(options.signal, undefined);
    return new Response(null, { status: 204 });
  });

  assert.equal(await apiRequest("/project", { method: "DELETE" }), null);
  assert.equal(timeout.mock.callCount(), 0);
});


test("apiRequest passes an opt-in timeout to fetch and rejects an expired GET", async (t) => {
  const controller = new AbortController();
  const timeout = new DOMException("Read timed out", "TimeoutError");
  t.mock.method(AbortSignal, "timeout", (delay) => {
    assert.equal(delay, 15000);
    return controller.signal;
  });
  t.mock.method(globalThis, "fetch", (_path, { signal }) => {
    assert.equal(signal, controller.signal);
    return new Promise((_, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    });
  });

  const request = apiRequest("/project", { timeoutMs: 15000 });
  controller.abort(timeout);
  await assert.rejects(request, (error) => error === timeout);
});


test("apiRequest does not turn an aborted response body into a successful or uncertain read", async (t) => {
  for (const mediaType of ["application/json", "text/plain"]) {
    const controller = new AbortController();
    const timeout = new DOMException("Read timed out", "TimeoutError");
    const readBody = async () => {
      controller.abort(timeout);
      throw timeout;
    };
    const stubTimeout = t.mock.method(AbortSignal, "timeout", () => controller.signal);
    const stubFetch = t.mock.method(globalThis, "fetch", async () => ({
      status: 200,
      ok: true,
      headers: new Headers({ "Content-Type": mediaType }),
      json: readBody,
      text: readBody,
    }));
    try {
      await assert.rejects(apiRequest("/project", { timeoutMs: 15000 }), (error) => error === timeout);
    } finally {
      stubFetch.mock.restore();
      stubTimeout.mock.restore();
    }
  }
});
