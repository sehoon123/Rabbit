import assert from "node:assert/strict";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { PassThrough } from "node:stream";

import {
  JsonlDecoder,
  MAX_FRAME_BYTES,
  ProtocolError,
  TOOL_NAMES,
  ToolBroker,
  createEmptyResourceLoader,
  createSessionOptions,
  createToolDefinitions,
  normalizePiEvent,
  redactDiagnostic,
  runAdapter,
  runSession,
  validateStart,
} from "../adapter.mjs";

const fixture = JSON.parse(await readFile(new URL("./fixtures/start.json", import.meta.url), "utf8"));

function errorCode(fn, code) {
  assert.throws(fn, (error) => error instanceof ProtocolError && error.code === code);
}

function result(requestId, overrides = {}) {
  return {
    v: 1,
    type: "tool_result",
    request_id: requestId,
    status: "success",
    diagnostic: "ok",
    artifact: null,
    fact: null,
    step: null,
    content_base64: null,
    terminate: false,
    ...overrides,
  };
}

test("byte/LF decoder handles fragmentation, CRLF, split UTF-8, and Unicode separators", () => {
  const decoder = new JsonlDecoder();
  const encoded = Buffer.from('{"text":"한글\u2028line\u2029tail"}\r\n{"n":2}\n', "utf8");
  const splitInsideKorean = encoded.indexOf(Buffer.from("한", "utf8")) + 1;
  assert.deepEqual(decoder.push(encoded.subarray(0, splitInsideKorean)), []);
  assert.deepEqual(decoder.push(encoded.subarray(splitInsideKorean, encoded.length - 2)), [
    { text: "한글 line tail" },
  ]);
  assert.deepEqual(decoder.push(encoded.subarray(encoded.length - 2)), [{ n: 2 }]);
  decoder.finish();
});

test("decoder rejects oversized frames, total input, malformed UTF-8, and partial EOF", () => {
  errorCode(() => new JsonlDecoder({ maxFrameBytes: 3 }).push(Buffer.from("1234")), "frame_too_large");
  const total = new JsonlDecoder({ maxTotalBytes: 4 });
  total.push(Buffer.from("{}\n"));
  errorCode(() => total.push(Buffer.from("{}\n")), "total_input_too_large");
  errorCode(() => new JsonlDecoder().push(Buffer.from([0xff, 0x0a])), "invalid_utf8");
  const partial = new JsonlDecoder();
  partial.push(Buffer.from("{}"));
  errorCode(() => partial.finish(), "partial_frame_at_eof");
  assert.equal(MAX_FRAME_BYTES, 12 * 1024 * 1024);
});

test("generated start fixture is the exact accepted registry boundary", () => {
  assert.deepEqual(validateStart(structuredClone(fixture)), fixture);
  assert.deepEqual(fixture.tools.map((tool) => tool.name), TOOL_NAMES);
  errorCode(() => validateStart({ ...fixture, v: 2 }), "unsupported_version");
  errorCode(() => validateStart({ ...fixture, extra: true }), "invalid_start_keys");
  const changed = structuredClone(fixture);
  changed.tools[0].description += " changed";
  errorCode(() => validateStart(changed), "tool_schema_mismatch");
  const unknown = structuredClone(fixture);
  unknown.tools[0].name = "unknown";
  errorCode(() => validateStart(unknown), "tool_schema_mismatch");
  errorCode(() => validateStart({ ...fixture, tool_registry_sha256: "0".repeat(64) }), "registry_digest_mismatch");
});

test("tool broker rejects duplicate Pi IDs and unknown or duplicate result correlations", async () => {
  const sent = [];
  const broker = new ToolBroker((message) => sent.push(message));
  const first = broker.call("pi-1", "publish_observation", {});
  errorCode(() => broker.call("pi-1", "publish_observation", {}), "duplicate_pi_tool_call_id");
  errorCode(() => broker.accept(result(99)), "unknown_request_id");
  broker.accept(result(sent[0].request_id));
  assert.equal((await first).isError, false);
  errorCode(() => broker.accept(result(sent[0].request_id, { diagnostic: "changed" })), "duplicate_tool_result");
});

test("abort signals and broker cancellation reject outstanding calls", async () => {
  const controller = new AbortController();
  const broker = new ToolBroker(() => {});
  const pending = broker.call("pi-cancel", "read_artifact", {}, [controller.signal]);
  controller.abort();
  await assert.rejects(pending, (error) => error.code === "tool_call_aborted");

  const second = new ToolBroker(() => {});
  const outstanding = second.call("pi-close", "read_artifact", {});
  second.rejectAll("cancelled");
  await assert.rejects(outstanding, (error) => error.code === "cancelled");
});

test("exact three custom tools are sequential and finish termination comes only from Python result", async () => {
  const sent = [];
  const broker = new ToolBroker((message) => sent.push(message));
  const definitions = createToolDefinitions(fixture.tools, broker, new AbortController().signal);
  assert.deepEqual(definitions.map((tool) => tool.name), TOOL_NAMES);
  assert.ok(definitions.every((tool) => tool.executionMode === "sequential"));

  const pending = definitions[0].execute("finish-id", { outcome_fact_id: "f1" });
  broker.accept(result(sent[0].request_id, { terminate: true }));
  assert.equal((await pending).terminate, true);

  const publishBroker = new ToolBroker((message) => sent.push(message));
  const publish = createToolDefinitions(fixture.tools, publishBroker, new AbortController().signal)[1]
    .execute("publish-id", { description: "x", artifact: {} });
  errorCode(() => publishBroker.accept(result(1, { terminate: true })), "invalid_terminate");
  publishBroker.rejectAll("test_done");
  await assert.rejects(publish);
});

test("session options disable built-ins, persistence, retries, compaction, warming, and resources", () => {
  const sdk = {
    createExtensionRuntime: () => ({ clean: true }),
    SessionManager: { inMemory: (cwd) => ({ kind: "memory", cwd }) },
    SettingsManager: { inMemory: (settings) => ({ kind: "memory", settings }) },
  };
  const broker = new ToolBroker(() => {});
  const options = createSessionOptions(
    fixture, sdk, broker, new AbortController().signal, { runtime: true }, { id: "model" }, "/private/run",
  );
  assert.deepEqual(options.tools, TOOL_NAMES);
  assert.equal(options.customTools.length, 3);
  assert.equal(options.thinkingLevel, "off");
  assert.deepEqual(options.sessionManager, { kind: "memory", cwd: fixture.cwd });
  assert.deepEqual(options.settingsManager.settings, {
    compaction: { enabled: false }, retry: { enabled: false }, cacheWarming: "off",
  });
  assert.deepEqual(options.resourceLoader.getExtensions().extensions, []);
  assert.deepEqual(options.resourceLoader.getSkills().skills, []);
  assert.deepEqual(options.resourceLoader.getPrompts().prompts, []);
  assert.deepEqual(options.resourceLoader.getThemes().themes, []);
  assert.deepEqual(options.resourceLoader.getAgentsFiles().agentsFiles, []);
  assert.equal(options.resourceLoader.getSystemPrompt(), fixture.system_prompt);
  assert.equal(options.noTools, undefined);
});

test("empty resource loader has no discovered extension, skill, prompt, theme, or context", () => {
  const loader = createEmptyResourceLoader("system", () => ({ runtime: true }));
  assert.deepEqual(loader.getExtensions().extensions, []);
  assert.deepEqual(loader.getSkills().skills, []);
  assert.deepEqual(loader.getPrompts().prompts, []);
  assert.deepEqual(loader.getThemes().themes, []);
  assert.deepEqual(loader.getAgentsFiles().agentsFiles, []);
  assert.deepEqual(loader.getAppendSystemPrompt(), []);
});

test("installed Pi 1.6.0 accepts the explicit clean session configuration offline", async () => {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-contract-"));
  let session;
  try {
    const runtime = await sdk.ModelRuntime.create({
      authPath: join(privateDir, "auth.json"), modelsPath: null,
      allowModelNetwork: false, refreshOnCreate: false,
    });
    await runtime.setRuntimeApiKey("anthropic", "offline-contract-placeholder");
    const model = runtime.getModels("anthropic")[0];
    assert.ok(model);
    const start = { ...fixture, model: model.id };
    const options = createSessionOptions(
      start, sdk, new ToolBroker(() => {}), new AbortController().signal,
      runtime, model, privateDir,
    );
    ({ session } = await sdk.createAgentSession(options));
    assert.deepEqual(session.getActiveToolNames(), TOOL_NAMES);
    assert.equal(session.systemPrompt, `${fixture.system_prompt}\n\n<cwd>\n${fixture.cwd}\n</cwd>`);
  } finally {
    session?.dispose();
    await rm(privateDir, { recursive: true, force: true });
  }
});

test("normalization emits safe lifecycle and usage only, keeping agent_end distinct from settled", () => {
  assert.deepEqual(normalizePiEvent({ type: "agent_end", messages: [{ secret: "no" }], willRetry: true }), {
    event: "agent_end", will_retry: true,
  });
  assert.deepEqual(normalizePiEvent({ type: "agent_settled", aborted: false }), {
    event: "agent_settled", aborted: false,
  });
  assert.deepEqual(normalizePiEvent({
    type: "tool_execution_end", toolCallId: "id", toolName: "finish_step",
    result: { content: [{ text: "evidence" }] }, isError: false, durationMs: 2,
  }), {
    event: "tool_execution_end", pi_tool_call_id: "id", name: "finish_step", is_error: false, duration_ms: 2,
  });
  assert.deepEqual(normalizePiEvent({
    type: "message_update", assistantMessageEvent: { delta: "provider secret" },
    usage: { input: 4, output: 2, totalTokens: 6, model: "hidden", cost: { total: 0.1 } },
  }), { event: "usage", usage: { input: 4, output: 2, totalTokens: 6, cost: { total: 0.1 } } });
  assert.equal(normalizePiEvent({ type: "message_end", message: { content: "hidden" } }), null);
});

test("diagnostics are bounded and redact credentials", () => {
  const secret = "sk-secret-value";
  const diagnostic = redactDiagnostic(`api_key=${secret} Authorization: Bearer ${secret} ${"x".repeat(20000)}`, [secret]);
  assert.ok(!diagnostic.includes(secret));
  assert.ok(!redactDiagnostic("Authorization: Bearer another-token").includes("another-token"));
  assert.ok(Buffer.byteLength(diagnostic) <= 16 * 1024);
});

test("deadline aborts the session and rejects outstanding tool calls", async () => {
  const sent = [];
  const broker = new ToolBroker((message) => sent.push(message));
  const controller = new AbortController();
  let options;
  let aborts = 0;
  const session = {
    subscribe() { return () => {}; },
    async prompt() { await options.customTools[2].execute("deadline-call", { artifact_id: "art_00000000000000000000000000000000" }); },
    async abort() { aborts += 1; },
    dispose() {},
  };
  const sdk = {
    ModelRuntime: { async create() { return {
      async setRuntimeApiKey() {}, getModel() { return { id: fixture.model }; },
    }; } },
    createExtensionRuntime: () => ({}),
    SessionManager: { inMemory: () => ({}) },
    SettingsManager: { inMemory: () => ({}) },
    async createAgentSession(value) { options = value; return { session }; },
  };
  await runSession({ ...fixture, deadline_monotonic: 1.01 }, {
    sdk, apiKey: "deadline-secret", broker, send: (message) => sent.push(message),
    sessionAbortController: controller, monotonicSeconds: () => 1,
  });
  assert.equal(aborts, 1);
  assert.ok(sent.some((record) => record.event === "session_error" && record.code === "aborted"));
  assert.equal(broker.pending.size, 0);
  assert.ok(!JSON.stringify(sent).includes("deadline-secret"));
});

test("malformed start is rejected before SDK or model creation", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  let sdkLoads = 0;
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "not-used" },
    sdkLoader: async () => { sdkLoads += 1; throw new Error("must not load"); },
  });
  input.write(`${JSON.stringify({ ...fixture, v: 2 })}\n`);
  await assert.rejects(completion, (error) => error.code === "unsupported_version");
  assert.equal(sdkLoads, 0);
});

test("protocol cancellation aborts the session and rejects an outstanding tool request", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  let buffer = Buffer.alloc(0);
  let capturedOptions;
  let aborts = 0;
  const records = [];
  output.on("data", (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    for (;;) {
      const lf = buffer.indexOf(0x0a);
      if (lf < 0) break;
      const record = JSON.parse(buffer.subarray(0, lf).toString("utf8"));
      buffer = buffer.subarray(lf + 1);
      records.push(record);
      if (record.type === "tool_call") {
        input.write(`${JSON.stringify({ v: 1, type: "cancel", reason: "operator_cancelled" })}\n`);
      }
    }
  });
  const session = {
    subscribe() { return () => {}; },
    async prompt() { await capturedOptions.customTools[2].execute("cancel-call", { artifact_id: "art_00000000000000000000000000000000" }); },
    async abort() { aborts += 1; },
    dispose() {},
  };
  const sdk = {
    ModelRuntime: { async create() { return {
      async setRuntimeApiKey() {}, getModel() { return { id: fixture.model }; },
    }; } },
    createExtensionRuntime: () => ({}),
    SessionManager: { inMemory: () => ({}) },
    SettingsManager: { inMemory: () => ({}) },
    async createAgentSession(options) { capturedOptions = options; return { session }; },
  };
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "cancel-secret" }, sdkLoader: async () => sdk,
    monotonicSeconds: () => 1,
  });
  input.write(`${JSON.stringify(fixture)}\n`);
  await completion;
  assert.equal(aborts, 1);
  assert.ok(records.some((record) => record.event === "session_error" && record.code === "aborted"));
  assert.ok(!JSON.stringify(records).includes("cancel-secret"));
});

test("offline fake SDK exercises handshake, exact config, tool correlation, and separate settlement", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const stderr = new PassThrough();
  const records = [];
  let outputBuffer = Buffer.alloc(0);
  let capturedOptions;
  let subscriber;

  output.on("data", (chunk) => {
    outputBuffer = Buffer.concat([outputBuffer, chunk]);
    for (;;) {
      const lf = outputBuffer.indexOf(0x0a);
      if (lf < 0) break;
      const record = JSON.parse(outputBuffer.subarray(0, lf).toString("utf8"));
      outputBuffer = outputBuffer.subarray(lf + 1);
      records.push(record);
      if (record.type === "tool_call") {
        const finish = record.name === "finish_step";
        input.write(`${JSON.stringify(result(record.request_id, {
          fact: finish ? null : { fact_id: "f1", key: "fact-key" },
          step: finish ? { step_id: "s1", outcome_fact_id: "f1", key: "step-key" } : null,
          terminate: finish,
        }))}\n`);
      }
    }
  });

  const session = {
    subscribe(callback) { subscriber = callback; return () => { subscriber = undefined; }; },
    async prompt() {
      subscriber({ type: "tool_execution_start", toolCallId: "pi-publish", toolName: "publish_observation", args: { secret: "hidden" } });
      await capturedOptions.customTools[1].execute("pi-publish", { description: "observation", artifact: {} });
      subscriber({ type: "tool_execution_end", toolCallId: "pi-publish", toolName: "publish_observation", result: { evidence: "hidden" }, isError: false });
      subscriber({ type: "agent_end", messages: [{ content: "not emitted" }], willRetry: false });
      const finish = await capturedOptions.customTools[0].execute("pi-finish", { outcome_fact_id: "f1" });
      assert.equal(finish.terminate, true);
      subscriber({ type: "agent_settled", aborted: false });
    },
    async abort() {},
    dispose() {},
  };
  const sdk = {
    ModelRuntime: {
      async create(options) {
        assert.equal(options.modelsPath, null);
        assert.equal(options.allowModelNetwork, false);
        assert.equal(options.refreshOnCreate, false);
        return {
          async setRuntimeApiKey(provider, key) {
            assert.equal(provider, fixture.provider);
            assert.equal(key, "sdk-test-key");
          },
          getModel(provider, model) {
            assert.equal(provider, fixture.provider);
            assert.equal(model, fixture.model);
            return { provider, id: model };
          },
        };
      },
    },
    createExtensionRuntime: () => ({}),
    SessionManager: { inMemory: (cwd) => ({ cwd }) },
    SettingsManager: { inMemory: (settings) => ({ settings }) },
    async createAgentSession(options) { capturedOptions = options; return { session }; },
  };

  const completion = runAdapter({
    input, output, errorOutput: stderr, env: { PI_API_KEY: "sdk-test-key" },
    sdkLoader: async () => sdk, monotonicSeconds: () => 1,
  });
  input.write(`${JSON.stringify(fixture)}\n`);
  await completion;

  assert.equal(records[0].type, "hello");
  assert.equal(records[0].pi_version, "1.6.0");
  assert.equal(records.filter((record) => record.type === "tool_call").length, 2);
  assert.deepEqual(records.filter((record) => record.type === "event").map((record) => record.event), [
    "session_started", "tool_execution_start", "tool_execution_end", "agent_end", "agent_settled",
  ]);
  const serialized = JSON.stringify(records);
  assert.ok(!serialized.includes("sdk-test-key"));
  assert.ok(!serialized.includes("not emitted"));
  assert.ok(!serialized.includes("evidence"));
  assert.equal(stderr.readableLength, 0);
});
