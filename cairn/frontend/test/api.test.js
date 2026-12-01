import assert from "node:assert/strict";
import test from "node:test";

import { apiRequest } from "../src/api.js";
import { createTranslator, resolveLocalizedMessage } from "../src/i18n/core.js";
import { authErrorDescriptor } from "../src/utils.js";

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

test("the screenshot consumer keeps malformed-success uncertainty and refresh-before-retry guidance", async (context) => {
  let release;
  useFetch(context, () => new Promise((resolve) => { release = resolve; }));
  const request = apiRequest("/api/vulnerabilities/vuln-1/evidence/screenshot", {
    method: "POST",
    body: { filename: "proof.png", content_base64: "cHJvb2Y=" },
  });

  release(malformedSuccess());
  const error = await request.catch((caught) => caught);
  const { vulnerabilityReportErrorDescriptor } = await import("../src/vulnerabilityReportPresentation.js");
  const inlineMessage = vulnerabilityReportErrorDescriptor(error, "vulnerability.screenshotUploadFailed");
  assert.equal(inlineMessage.messageKey, "api.incompleteUncertain");
  assert.equal(inlineMessage.uncertain, true);
  assert.match(resolveLocalizedMessage(inlineMessage, createTranslator("en")), /may have succeeded; refresh the status before retrying/);
  assert.match(resolveLocalizedMessage(inlineMessage, createTranslator("ko-KR")), /작업이 반영되었을 수 있으므로/);
  assert.notEqual(resolveLocalizedMessage(inlineMessage, createTranslator("ko-KR")), createTranslator("ko-KR")("vulnerability.screenshotUploadFailed"));
});

test("screenshot and report feedback resolves in the current locale without translating the server error or model", async () => {
  const { reportModelReadyDescriptor, vulnerabilityReportErrorDescriptor } = await import("../src/vulnerabilityReportPresentation.js");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  const raw = "원문 {model}\nhttps://example.test/proof.png?q={id}\n原始错误";
  const existingKey = "api.incompleteUncertain";
  const fallback = "vulnerability.screenshotUploadFailed";
  const error = vulnerabilityReportErrorDescriptor({ message: raw, messageKey: existingKey, uncertain: true }, fallback);
  assert.equal(resolveLocalizedMessage(error, ko), raw);
  assert.equal(resolveLocalizedMessage(error, en), raw);
  assert.equal(error.uncertain, true);
  const empty = vulnerabilityReportErrorDescriptor({}, fallback);
  assert.equal(empty.messageKey, fallback);
  assert.notEqual(resolveLocalizedMessage(empty, ko), resolveLocalizedMessage(empty, en));
  const model = "provider/raw-model {model}\n原文";
  const ready = reportModelReadyDescriptor(model);
  assert.notEqual(resolveLocalizedMessage(ready, ko), resolveLocalizedMessage(ready, en));
  assert.ok(resolveLocalizedMessage(ready, ko).includes(model));
  assert.ok(resolveLocalizedMessage(ready, en).includes(model));
  const generic = reportModelReadyDescriptor(null);
  assert.notEqual(resolveLocalizedMessage(generic, en), resolveLocalizedMessage(generic, ko));
});

test("login and registration preserve malformed-success uncertainty", async (context) => {
  useFetch(context, async () => malformedSuccess());

  for (const mode of ["login", "register"]) {
    const error = await apiRequest(`/api/auth/${mode}`, {
      method: "POST",
      body: { username: "rabbit", password: "secret" },
    }).catch((caught) => caught);
    const notice = authErrorDescriptor(error, mode === "register");
    assert.equal(notice.body.messageKey, "api.incompleteUncertain");
    assert.equal(notice.body.uncertain, true);
    assert.match(resolveLocalizedMessage(notice.body, createTranslator("en")), /may have succeeded; refresh the status before retrying/);
    assert.doesNotMatch(resolveLocalizedMessage(notice.body, createTranslator("en")), /try again/i);
  }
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
