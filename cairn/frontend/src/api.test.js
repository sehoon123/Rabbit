import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest, downloadFromApi } from "./api.js";
import { createTranslator, resolveLocalizedMessage } from "./i18n/core.js";
import { pageLoadErrorDescriptor, traceLoadErrorDescriptor } from "./utils.js";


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
  await assert.rejects(request, (error) => {
    for (const descriptor of [
      pageLoadErrorDescriptor(error, "projects.loadFailed"),
      traceLoadErrorDescriptor(error, "trace.listLoadFailed"),
      traceLoadErrorDescriptor(error, "trace.documentLoadFailed"),
    ]) {
      assert.equal(descriptor.messageKey, "api.readTimedOut");
      assert.match(resolveLocalizedMessage(descriptor, createTranslator("en")), /timed out/i);
      assert.match(resolveLocalizedMessage(descriptor, createTranslator("ko-KR")), /시간/);
    }
    return true;
  });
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
      await assert.rejects(apiRequest("/project", { timeoutMs: 15000 }), (error) => {
        assert.equal(error.messageKey, "api.readTimedOut");
        assert.ok(!error.uncertain);
        return true;
      });
    } finally {
      stubFetch.mock.restore();
      stubTimeout.mock.restore();
    }
  }
});

function withoutNativeDeadline(t) {
  const timeout = Object.getOwnPropertyDescriptor(AbortSignal, "timeout");
  const throwIfAborted = Object.getOwnPropertyDescriptor(AbortSignal.prototype, "throwIfAborted");
  delete AbortSignal.timeout;
  delete AbortSignal.prototype.throwIfAborted;
  t.after(() => {
    if (timeout) Object.defineProperty(AbortSignal, "timeout", timeout);
    if (throwIfAborted) Object.defineProperty(AbortSignal.prototype, "throwIfAborted", throwIfAborted);
  });
}

test("project reads reach fetch without AbortSignal.timeout and clear the timer only after the body", async (t) => {
  withoutNativeDeadline(t);
  let finishBody;
  const body = new Promise((resolve) => { finishBody = resolve; });
  const timer = t.mock.method(globalThis, "setTimeout", (_callback, delay) => {
    assert.equal(delay, 15000);
    return 123;
  });
  const clear = t.mock.method(globalThis, "clearTimeout", (id) => assert.equal(id, 123));
  const fetch = t.mock.method(globalThis, "fetch", async (_path, { signal }) => {
    assert.ok(signal instanceof AbortSignal);
    return { status: 200, ok: true, headers: new Headers({ "Content-Type": "application/json" }), json: () => body };
  });
  const read = apiRequest("/projects", { timeoutMs: 15000 });
  await Promise.resolve();
  assert.equal(clear.mock.callCount(), 0, "receiving headers must not clear the body deadline");
  finishBody([{ id: "project-1" }]);
  assert.deepEqual(await read, [{ id: "project-1" }]);
  assert.equal(fetch.mock.callCount(), 1);
  assert.equal(timer.mock.callCount(), 1);
  assert.equal(clear.mock.callCount(), 1);
});

test("a fallback deadline interrupts the response body without throwIfAborted", async (t) => {
  withoutNativeDeadline(t);
  let expire;
  t.mock.method(globalThis, "setTimeout", (callback) => { expire = callback; return 123; });
  const clear = t.mock.method(globalThis, "clearTimeout", () => {});
  t.mock.method(globalThis, "fetch", async (_path, { signal }) => ({
    status: 200, ok: true, headers: new Headers({ "Content-Type": "text/plain" }),
    text: () => new Promise((_, reject) => {
      signal.addEventListener("abort", () => reject(new TypeError("body interrupted")), { once: true });
      expire();
    }),
  }));
  await assert.rejects(apiRequest("/projects", { timeoutMs: 15000 }), { messageKey: "api.readTimedOut" });
  assert.equal(clear.mock.callCount(), 1);
});

test("a server timeout detail is not translated as the app read deadline", async (t) => {
  const message = "TimeoutError: upstream returned {deadline}";
  t.mock.method(globalThis, "fetch", async () => new Response(JSON.stringify({ detail: message }), {
    status: 504, headers: { "Content-Type": "application/json" },
  }));
  await assert.rejects(apiRequest("/projects", { timeoutMs: 15000 }), (error) => {
    assert.equal(error.status, 504);
    for (const descriptor of [pageLoadErrorDescriptor(error, "projects.loadFailed"), traceLoadErrorDescriptor(error, "trace.listLoadFailed")]) {
      assert.equal(resolveLocalizedMessage(descriptor, createTranslator("ko-KR")), message);
    }
    return true;
  });
});

test("apiRequest formats FastAPI 422 detail arrays and falls back on empty object payloads", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response(
    JSON.stringify({ detail: [{ loc: ["body", "title"], msg: "Field required" }] }),
    { status: 422, headers: { "Content-Type": "application/json" } },
  ));
  await assert.rejects(apiRequest("/projects", { method: "POST", body: {} }), (error) => {
    assert.equal(error.status, 422);
    assert.equal(error.message, "body.title: Field required");
    return true;
  });

  t.mock.method(globalThis, "fetch", async () => new Response(
    JSON.stringify({}),
    { status: 500, headers: { "Content-Type": "application/json" } },
  ));
  await assert.rejects(apiRequest("/projects"), (error) => {
    assert.equal(error.status, 500);
    assert.equal(error.message, "HTTP 500");
    return true;
  });
});

test("downloadFromApi attaches status and parses JSON error detail", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response(
    JSON.stringify({ detail: "Project not found" }),
    { status: 404, headers: { "Content-Type": "application/json" } },
  ));
  await assert.rejects(downloadFromApi("/projects/missing/report"), (error) => {
    assert.equal(error.status, 404);
    assert.equal(error.message, "Project not found");
    return true;
  });
});
