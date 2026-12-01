import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { PassThrough, Writable } from "node:stream";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  EXECUTABLE_ENV_ALLOWLIST,
  JsonlDecoder,
  MAX_FRAME_BYTES,
  ProtocolError,
  ProtocolWriter,
  TOOL_NAMES,
  ToolBroker,
  canonicalizeMediaType,
  createEmptyResourceLoader,
  createPinnedProviderFetch,
  createSessionOptions,
  createToolDefinitions,
  installDomainFinishHook,
  isolateExecutable,
  normalizePiEvent,
  parseSdkProviderConfig,
  runAdapter,
  runSession,
  stablePiToolCallId,
  validateStart,
  validateToolResult,
} from "../adapter.mjs";

const fixture = JSON.parse(await readFile(new URL("./fixtures/start.json", import.meta.url), "utf8"));
const ARTIFACT_ID = `art_${"0".repeat(32)}`;
const CONTENT = Buffer.from("evidence");
const SHA = createHash("sha256").update(CONTENT).digest("hex");
const CUSTOM_PROVIDER = Object.freeze({
  name: "rabbit-commandcode",
  baseUrl: "https://api.commandcode.ai/provider/v1",
  api: "openai-completions",
  authHeader: true,
  headers: { "x-cmd-zdr": "1" },
  models: [{
    id: "deepseek/deepseek-v4.1-flash",
    name: "deepseek/deepseek-v4.1-flash",
    reasoning: false,
    input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    compat: {
      supportsStore: false,
      supportsDeveloperRole: false,
      supportsReasoningEffort: false,
      maxTokensField: "max_tokens",
    },
    contextWindow: 1_000_000,
    maxTokens: 128_000,
  }],
});

function errorCode(fn, code) {
  assert.throws(fn, (error) => error instanceof ProtocolError && error.code === code);
}

function baseResult(requestId, overrides = {}) {
  return {
    v: 1, type: "tool_result", request_id: requestId, status: "refusal", diagnostic: "no",
    artifact: null, fact: null, step: null, content_base64: null, terminate: false, ...overrides,
  };
}

function artifact(overrides = {}) {
  return {
    artifact_id: ARTIFACT_ID, kind: "tool_output", media_type: "text/plain",
    byte_length: CONTENT.length, sha256: SHA, key: "artifact-key", ...overrides,
  };
}

function publishArgs() {
  return { description: "observation", artifact: {
    content: CONTENT.toString("base64"), kind: "tool_output", media_type: "text/plain", redaction: "none",
  } };
}

function successFor(record) {
  if (record.name === "finish_step") return baseResult(record.request_id, {
    status: "success", diagnostic: "done", step: {
      step_id: "step-1", outcome_fact_id: record.arguments.outcome_fact_id, key: "step-key",
    }, terminate: true,
  });
  if (record.name === "publish_observation") return baseResult(record.request_id, {
    status: "success", diagnostic: "published", artifact: artifact(), fact: { fact_id: "fact-1", key: "fact-key" },
  });
  if (record.name === "capture_local_observation") return baseResult(record.request_id, {
    status: "success", diagnostic: "captured", artifact: artifact(),
    content_base64: CONTENT.toString("base64"),
  });
  if (record.name === "publish_artifact_observation") return baseResult(record.request_id, {
    status: "success", diagnostic: "published", fact: { fact_id: "fact-1", key: "fact-key" },
  });
  return baseResult(record.request_id, {
    status: "success", diagnostic: "read", artifact: artifact({ artifact_id: record.arguments.artifact_id, key: null }),
    content_base64: CONTENT.toString("base64"),
  });
}

function fakeSdk(sessionFactory, hooks = {}) {
  let options;
  const sdk = {
    ModelRuntime: { async create(value) {
      await hooks.created?.(value);
      return {
        async setRuntimeApiKey() { hooks.keySet?.(); },
        getModel(provider, id) { return { provider, id }; },
      };
    } },
    createExtensionRuntime: () => ({}),
    SessionManager: { inMemory: () => ({}) },
    SettingsManager: { inMemory: () => ({}) },
    async createAgentSession(value) {
      options = value;
      const session = sessionFactory(() => options);
      session.agent ??= { finishTurn: undefined };
      session.agent.streamFunction ??= async () => {};
      return { session };
    },
  };
  return sdk;
}

function collectJsonl(stream) {
  const records = [];
  let buffer = Buffer.alloc(0);
  stream.on("data", (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    for (;;) {
      const lf = buffer.indexOf(0x0a);
      if (lf < 0) break;
      records.push(JSON.parse(buffer.subarray(0, lf).toString("utf8")));
      buffer = buffer.subarray(lf + 1);
    }
  });
  return records;
}

function waitForExit(child, timeoutMs = 10_000) {
  return Promise.race([
    new Promise((resolve, reject) => {
      child.once("error", reject);
      child.once("close", (code, signal) => resolve({ code, signal }));
    }),
    new Promise((_, reject) => setTimeout(() => reject(new Error("child did not exit")), timeoutMs).unref()),
  ]);
}

function spawnLoopbackAdapter(env) {
  return spawn(process.execPath, [
    "--input-type=module",
    "--eval",
    "import { isolateExecutable, runAdapter } from './adapter.mjs'; const output = isolateExecutable(); try { await runAdapter({ output, testOnlyAllowLoopbackProvider: true }); } catch { process.exitCode = 1; }",
  ], {
    cwd: new URL("..", import.meta.url),
    stdio: ["pipe", "pipe", "pipe"],
    env,
  });
}

async function listen(server) {
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  assert.equal(typeof address, "object");
  return `http://127.0.0.1:${address.port}`;
}

async function closeServer(server) {
  await new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
}

async function offlineAnthropicModel() {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-model-"));
  try {
    const runtime = await sdk.ModelRuntime.create({
      authPath: join(privateDir, "auth.json"), modelsPath: null, allowModelNetwork: false, refreshOnCreate: false,
    });
    return runtime.getModels("anthropic")[0];
  } finally {
    await rm(privateDir, { recursive: true, force: true });
  }
}

test("decoder is byte/LF framed, line-at-a-time, and rejects duplicate members", () => {
  const decoder = new JsonlDecoder();
  const seen = [];
  const encoded = Buffer.from('{"text":"한글 line"}\r\n{"n":2}\n', "utf8");
  const split = encoded.indexOf(Buffer.from("한", "utf8")) + 1;
  assert.deepEqual(decoder.push(encoded.subarray(0, split), (value) => seen.push(value)), []);
  decoder.push(encoded.subarray(split), (value) => seen.push(value));
  assert.deepEqual(seen, [{ text: "한글 line" }, { n: 2 }]);
  decoder.finish();

  errorCode(() => new JsonlDecoder().push(Buffer.from('{"a":1,"a":2}\n')), "duplicate_json_member");
  errorCode(() => new JsonlDecoder().push(Buffer.from('{"a":1,"\\u0061":2}\n')), "duplicate_json_member");
  const linewise = [];
  errorCode(() => new JsonlDecoder().push(Buffer.from('{"ok":1}\nnot-json\n'), (v) => linewise.push(v)), "invalid_json");
  assert.deepEqual(linewise, [{ ok: 1 }]);
});

test("decoder rejects input limits, malformed UTF-8, and partial EOF", () => {
  errorCode(() => new JsonlDecoder({ maxFrameBytes: 3 }).push(Buffer.from("1234")), "frame_too_large");
  const handled = [];
  for (const chunks of [[Buffer.from("{}\nxx")], [Buffer.from("{}\n"), Buffer.from("xx")]]) {
    const total = new JsonlDecoder({ maxTotalBytes: 4 });
    const seen = [];
    for (const chunk of chunks) {
      try { total.push(chunk, (value) => seen.push(value)); } catch (error) {
        assert.equal(error.code, "total_input_too_large");
      }
    }
    handled.push(seen);
  }
  assert.deepEqual(handled, [[{}], [{}]]);
  errorCode(() => new JsonlDecoder().push(Buffer.from([0xff, 0x0a])), "invalid_utf8");
  const partial = new JsonlDecoder();
  partial.push(Buffer.from("{}"));
  errorCode(() => partial.finish(), "partial_frame_at_eof");
  assert.equal(MAX_FRAME_BYTES, 12 * 1024 * 1024);
});

test("generated fixture is the exact relative-budget registry boundary", () => {
  assert.deepEqual(validateStart(structuredClone(fixture)), fixture);
  assert.deepEqual(fixture.tools.map((tool) => tool.name), TOOL_NAMES);
  assert.equal(fixture.budget_ms, 3_600_000);
  errorCode(() => validateStart({ ...fixture, budget_ms: 3_600_001 }), "budget_too_large");
  errorCode(() => validateStart({ ...fixture, deadline_monotonic: 3_600 }), "invalid_start_keys");
  errorCode(() => validateStart({ ...fixture, v: 2 }), "unsupported_version");
  const changed = structuredClone(fixture);
  changed.tools[0].description += " changed";
  errorCode(() => validateStart(changed), "tool_schema_mismatch");
});

test("custom provider config is credential-free, bounded, and bound to the requested model", () => {
  const start = {
    ...fixture,
    provider: "rabbit-commandcode",
    model: "deepseek/deepseek-v4.1-flash",
  };
  assert.equal(parseSdkProviderConfig(undefined, fixture), null);
  errorCode(() => parseSdkProviderConfig(undefined, start), "invalid_provider_config");
  assert.deepEqual(parseSdkProviderConfig(JSON.stringify(CUSTOM_PROVIDER), start), CUSTOM_PROVIDER);
  const loopback = { ...CUSTOM_PROVIDER, baseUrl: "http://127.0.0.1:8766/provider/v1" };
  errorCode(() => parseSdkProviderConfig(JSON.stringify(loopback), start), "invalid_provider_config");
  assert.deepEqual(
    parseSdkProviderConfig(JSON.stringify(loopback), start, { testOnlyAllowLoopback: true }),
    loopback,
  );
  for (const baseUrl of [
    "http://@127.0.0.1:8766/provider/v1",
    "http://127.0.0.1:8766//provider/v1",
    "http://localhost:8766/provider/v1",
  ]) {
    errorCode(() => parseSdkProviderConfig(
      JSON.stringify({ ...CUSTOM_PROVIDER, baseUrl }), start, { testOnlyAllowLoopback: true },
    ), "invalid_provider_config");
  }
  errorCode(() => parseSdkProviderConfig(JSON.stringify({ ...CUSTOM_PROVIDER, apiKey: "secret" }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER,
    baseUrl: "http://remote.example.test",
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER,
    headers: { Authorization: "secret" },
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER,
    models: [{ ...CUSTOM_PROVIDER.models[0], id: "other-model" }],
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER,
    headers: { "x-cmd-zdr": "1", "X-CMD-ZDR": "0" },
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER, authHeader: false,
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER, headers: { "x-cmd-zdr": "0" },
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER, baseUrl: `${CUSTOM_PROVIDER.baseUrl}?`,
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER, name: "anthropic",
  }), { ...start, provider: "anthropic" }), "invalid_provider_config");
  const credentialModel = "sk-review-sentinel";
  const credentialProvider = structuredClone(CUSTOM_PROVIDER);
  credentialProvider.models[0].id = credentialModel;
  credentialProvider.models[0].name = credentialModel;
  errorCode(() => parseSdkProviderConfig(
    JSON.stringify(credentialProvider),
    { ...start, model: credentialModel },
    { apiKey: credentialModel },
  ), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig(JSON.stringify({
    ...CUSTOM_PROVIDER,
    models: [{
      ...CUSTOM_PROVIDER.models[0],
      compat: { ...CUSTOM_PROVIDER.models[0].compat, supportsStore: true },
    }],
  }), start), "invalid_provider_config");
  errorCode(() => parseSdkProviderConfig('{"name":"a","name":"b"}', start), "invalid_provider_config");
});

test("provider fetch pins the exact endpoint and refuses redirects before replay", async () => {
  let redirectedRequests = 0;
  const destination = createServer((_request, response) => {
    redirectedRequests += 1;
    response.writeHead(200).end("unexpected");
  });
  const destinationUrl = await listen(destination);
  const origin = createServer((_request, response) => {
    response.writeHead(307, { location: `${destinationUrl}/stolen` }).end();
  });
  const originUrl = await listen(origin);
  try {
    const pinnedFetch = createPinnedProviderFetch(`${originUrl}/provider/v1`);
    await assert.rejects(
      pinnedFetch(`${originUrl}/provider/v1/chat/completions`, {
        method: "POST", body: "credential-bearing request",
      }),
      (error) => error instanceof ProtocolError && error.code === "provider_redirect",
    );
    assert.equal(redirectedRequests, 0);
    await assert.rejects(
      pinnedFetch(`${originUrl}/other/chat/completions`, { method: "POST" }),
      (error) => error instanceof ProtocolError && error.code === "provider_destination_mismatch",
    );
  } finally {
    await Promise.all([closeServer(origin), closeServer(destination)]);
  }
});

test("result matrix matches Python normalization, registration keys, partials, and zero-byte reads", () => {
  assert.equal(canonicalizeMediaType("Text/Plain; Charset=UTF-8"), "text/plain;charset=UTF-8");
  assert.equal(canonicalizeMediaType('Application/JSON; Profile="A;B"'), 'application/json;profile="A;B"');
  errorCode(() => canonicalizeMediaType("text/plain; charset=not valid"), "invalid_tool_arguments");
  errorCode(() => canonicalizeMediaType('text/plain; charset="unterminated'), "invalid_tool_arguments");

  const normalizedArgs = publishArgs();
  normalizedArgs.artifact.media_type = "Text/Plain; Charset=UTF-8";
  const publish = { name: "publish_observation", argumentsValue: normalizedArgs };
  const normalizedArtifact = artifact({ media_type: "text/plain;charset=UTF-8" });
  validateToolResult(baseResult(1, {
    status: "success", artifact: normalizedArtifact, fact: { fact_id: "fact-1", key: "fact-key" },
  }), publish);
  validateToolResult(baseResult(1, { status: "uncertain", artifact: normalizedArtifact }), publish);
  errorCode(() => validateToolResult(baseResult(1, { status: "success" }), publish), "invalid_publish_result");
  errorCode(() => validateToolResult(baseResult(1, { artifact: { ...normalizedArtifact, key: null } }), publish), "invalid_publish_result");
  errorCode(() => validateToolResult(baseResult(1, { artifact: { ...normalizedArtifact, byte_length: 99 } }), publish), "publish_artifact_mismatch");
  errorCode(() => validateToolResult(baseResult(1, { fact: { fact_id: "f", key: "k" } }), publish), "invalid_publish_result");

  const capture = { name: "capture_local_observation", argumentsValue: { resource_id: "task-input" } };
  validateToolResult(baseResult(2, {
    status: "success", artifact: artifact(), content_base64: CONTENT.toString("base64"),
  }), capture);
  errorCode(() => validateToolResult(baseResult(2, {
    status: "success", artifact: artifact({ key: null }), content_base64: CONTENT.toString("base64"),
  }), capture), "invalid_capture_result");
  for (const key of ["", "x".repeat(257), JSON.parse('"\\ud800"'), 123]) {
    errorCode(() => validateToolResult(baseResult(2, {
      status: "success", artifact: artifact({ key }), content_base64: CONTENT.toString("base64"),
    }), capture), "invalid_artifact");
  }
  errorCode(() => validateToolResult(baseResult(2, {
    status: "success", artifact: artifact(), content_base64: "",
  }), capture), "invalid_capture_result");
  errorCode(() => validateToolResult(baseResult(2, {
    status: "success",
    artifact: artifact({ artifact_id: `art_${"A".repeat(32)}` }),
    content_base64: CONTENT.toString("base64"),
  }), capture), "invalid_artifact");
  const oversizedCapture = Buffer.alloc(64 * 1024 + 1);
  errorCode(() => validateToolResult(baseResult(2, {
    status: "success",
    artifact: artifact({
      byte_length: oversizedCapture.length,
      sha256: createHash("sha256").update(oversizedCapture).digest("hex"),
    }),
    content_base64: oversizedCapture.toString("base64"),
  }), capture), "invalid_capture_result");

  const publishExisting = {
    name: "publish_artifact_observation",
    argumentsValue: { artifact_id: ARTIFACT_ID, description: "interpreted" },
  };
  validateToolResult(baseResult(3, {
    status: "success", fact: { fact_id: "fact-1", key: "fact-key" },
  }), publishExisting);
  errorCode(() => validateToolResult(baseResult(3, {
    status: "success", artifact: artifact(), fact: { fact_id: "fact-1", key: "fact-key" },
  }), publishExisting), "invalid_publish_existing_result");

  const finish = { name: "finish_step", argumentsValue: { outcome_fact_id: "fact-1" } };
  validateToolResult(successFor({ request_id: 2, name: finish.name, arguments: finish.argumentsValue }), finish);
  errorCode(() => validateToolResult(baseResult(2, { status: "success", step: {
    step_id: "s", outcome_fact_id: "other", key: "k",
  }, terminate: true }), finish), "invalid_finish_result");
  errorCode(() => validateToolResult(baseResult(2, { terminate: true }), finish), "invalid_finish_result");

  const read = { name: "read_artifact", argumentsValue: { artifact_id: ARTIFACT_ID } };
  validateToolResult(successFor({ request_id: 3, name: read.name, arguments: read.argumentsValue }), read);
  validateToolResult(baseResult(3, { artifact: artifact({ key: null }) }), read);
  errorCode(() => validateToolResult(baseResult(3, { artifact: artifact() }), read), "invalid_read_result");
  errorCode(() => validateToolResult(baseResult(3, {
    status: "success", artifact: artifact({ key: null }), content_base64: "",
  }), read), "read_content_mismatch");
  const emptySha = createHash("sha256").update(Buffer.alloc(0)).digest("hex");
  validateToolResult(baseResult(3, {
    status: "success", artifact: artifact({ byte_length: 0, sha256: emptySha, key: null }), content_base64: "",
  }), read);
  errorCode(() => validateToolResult(baseResult(3, { content_base64: CONTENT.toString("base64") }), read), "invalid_read_result");
  errorCode(() => validateToolResult(baseResult(3, {
    artifact: artifact({ artifact_id: `art_${"1".repeat(32)}`, key: null }),
  }), read), "read_artifact_mismatch");
});

test("broker hashes IDs, fences durable finish, discards known late cancellation, and rejects unsolicited IDs", async () => {
  const sent = [];
  let finishes = 0;
  const broker = new ToolBroker(async (message) => { sent.push(message); }, { onDomainFinish: () => { finishes += 1; } });
  const pending = broker.call("provider-secret-id", "finish_step", { outcome_fact_id: "fact-1" });
  await new Promise(setImmediate);
  assert.equal(sent[0].pi_tool_call_id, stablePiToolCallId("provider-secret-id"));
  broker.accept(successFor(sent[0]));
  assert.equal((await pending).terminate, true);
  assert.equal(finishes, 1);
  const fenced = await broker.call("later", "read_artifact", { artifact_id: ARTIFACT_ID });
  assert.equal(fenced.terminate, true);
  assert.equal(fenced.isError, true);

  const cancelled = new ToolBroker(async (message) => { sent.push(message); });
  const controller = new AbortController();
  const call = cancelled.call("cancel", "read_artifact", { artifact_id: ARTIFACT_ID }, [controller.signal]);
  await new Promise(setImmediate);
  const request = sent.at(-1);
  controller.abort();
  await assert.rejects(call, (error) => error.code === "tool_call_aborted");
  assert.equal(cancelled.accept(successFor(request)), false);
  errorCode(() => cancelled.accept(baseResult(999)), "unknown_request_id");

  for (const resource_id of ["task‐input", "task_input", "TASK-INPUT"]) {
    const invalid = new ToolBroker(async () => {});
    await assert.rejects(
      invalid.call(`invalid-${resource_id}`, "capture_local_observation", { resource_id }),
      (error) => error.code === "invalid_tool_arguments",
    );
  }
});

test("synchronous broker send failure clears pending state and rejects later results", async () => {
  const broker = new ToolBroker(() => { throw new Error("send failed"); });
  await assert.rejects(broker.call("sync-send-failure", "read_artifact", { artifact_id: ARTIFACT_ID }), /send failed/);
  assert.equal(broker.pending.size, 0);
  errorCode(() => broker.accept(baseResult(1)), "unknown_request_id");
});

test("domain finish hook chains Pi's prior hook and overrides its decision after durable finish", async () => {
  let previousCalls = 0;
  const previous = async () => { previousCalls += 1; return { action: "continue" }; };
  const session = { agent: { finishTurn: previous } };
  const broker = { domainFinished: false };
  const restore = installDomainFinishHook(session, broker);
  assert.deepEqual(await session.agent.finishTurn({}, new AbortController().signal), { action: "continue" });
  broker.domainFinished = true;
  assert.deepEqual(await session.agent.finishTurn({}, new AbortController().signal), { action: "end" });
  assert.equal(previousCalls, 2);
  restore();
  assert.equal(session.agent.finishTurn, previous);
});

test("either AbortSignal cancels and an already-aborted secondary signal cleans earlier listeners", async () => {
  for (const abortedIndex of [0, 1]) {
    const controllers = [new AbortController(), new AbortController()];
    const broker = new ToolBroker(async () => {});
    const pending = broker.call(`signals-${abortedIndex}`, "read_artifact", { artifact_id: ARTIFACT_ID }, controllers.map((c) => c.signal));
    await new Promise(setImmediate);
    controllers[abortedIndex].abort();
    await assert.rejects(pending, (error) => error.code === "tool_call_aborted");
    assert.equal(broker.pending.size, 0);
  }

  const first = new AbortController();
  const second = new AbortController();
  second.abort();
  const broker = new ToolBroker(async () => {});
  await assert.rejects(broker.call("signals-pre-aborted", "read_artifact", { artifact_id: ARTIFACT_ID }, [first.signal, second.signal]),
    (error) => error.code === "tool_call_aborted");
  first.abort();
  assert.equal(broker.pending.size, 0);

  const blockedController = new AbortController();
  const blockedBroker = new ToolBroker(async () => new Promise(() => {}));
  const blockedCall = blockedBroker.call("blocked-send", "read_artifact", { artifact_id: ARTIFACT_ID }, [blockedController.signal]);
  await new Promise(setImmediate);
  blockedController.abort();
  await assert.rejects(Promise.race([
    blockedCall,
    new Promise((_, reject) => setTimeout(() => reject(new Error("blocked send did not cancel")), 100).unref()),
  ]), (error) => error.code === "tool_call_aborted");
});

test("exact registry tools are sequential and clean session options remain explicit", () => {
  const sdk = {
    createExtensionRuntime: () => ({ clean: true }),
    SessionManager: { inMemory: (cwd) => ({ kind: "memory", cwd }) },
    SettingsManager: { inMemory: (settings) => ({ kind: "memory", settings }) },
  };
  const broker = new ToolBroker(async () => {});
  const definitions = createToolDefinitions(fixture.tools, broker, new AbortController().signal);
  assert.deepEqual(definitions.map((tool) => tool.name), TOOL_NAMES);
  assert.ok(definitions.every((tool) => tool.executionMode === "sequential"));
  const options = createSessionOptions(fixture, sdk, broker, new AbortController().signal, {}, { id: "model" }, "/private");
  assert.deepEqual(options.tools, TOOL_NAMES);
  assert.deepEqual(options.settingsManager.settings, {
    compaction: { enabled: false }, retry: { enabled: false }, cacheWarming: "off",
  });
  assert.deepEqual(options.resourceLoader.getExtensions().extensions, []);
  assert.equal(options.resourceLoader.getSystemPrompt(), fixture.system_prompt);
});

test("installed Pi 1.6.0 accepts the clean configuration offline", async () => {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-contract-"));
  let session;
  try {
    const runtime = await sdk.ModelRuntime.create({ authPath: join(privateDir, "auth.json"), modelsPath: null, allowModelNetwork: false, refreshOnCreate: false });
    await runtime.setRuntimeApiKey("anthropic", "offline-placeholder");
    const model = runtime.getModels("anthropic")[0];
    const options = createSessionOptions({ ...fixture, model: model.id }, sdk, new ToolBroker(async () => {}),
      new AbortController().signal, runtime, model, privateDir);
    ({ session } = await sdk.createAgentSession(options));
    assert.deepEqual(session.getActiveToolNames(), TOOL_NAMES);
    assert.equal(session.systemPrompt, `${fixture.system_prompt}\n\n<cwd>\n${fixture.cwd}\n</cwd>`);
  } finally {
    session?.dispose();
    await rm(privateDir, { recursive: true, force: true });
  }
});

test("installed Pi 1.6.0 loads the credential-free Commandcode provider offline", async () => {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-custom-provider-"));
  try {
    const modelsPath = join(privateDir, "models.json");
    await writeFile(
      modelsPath,
      JSON.stringify({ providers: { "rabbit-commandcode": CUSTOM_PROVIDER } }),
      { encoding: "utf8", mode: 0o600 },
    );
    const runtime = await sdk.ModelRuntime.create({
      authPath: join(privateDir, "auth.json"),
      modelsPath,
      allowModelNetwork: false,
      refreshOnCreate: false,
    });
    assert.equal(runtime.getError(), undefined);
    await runtime.setRuntimeApiKey("rabbit-commandcode", "offline-placeholder");
    const model = runtime.getModel("rabbit-commandcode", "deepseek/deepseek-v4.1-flash");
    assert.equal(model?.baseUrl, "https://api.commandcode.ai/provider/v1");
    assert.equal(model?.api, "openai-completions");
    assert.equal(model?.contextWindow, 1_000_000);
    assert.equal(model?.maxTokens, 128_000);
    assert.deepEqual(model?.compat, CUSTOM_PROVIDER.models[0].compat);
  } finally {
    await rm(privateDir, { recursive: true, force: true });
  }
});


test("real Pi loop fences finish before or after a sequential sibling and makes no provider follow-up", { timeout: 10_000 }, async () => {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const { AssistantMessageEventStream } = await import("@earendil-works/pi-ai");
  for (const order of ["finish-first", "finish-last"]) {
    const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-fence-"));
    let session;
    let providerTurns = 0;
    const calls = [];
    try {
      const runtime = await sdk.ModelRuntime.create({ authPath: join(privateDir, "auth.json"), modelsPath: null, allowModelNetwork: false, refreshOnCreate: false });
      await runtime.setRuntimeApiKey("anthropic", "offline-placeholder");
      const model = runtime.getModels("anthropic")[0];
      runtime.streamSimple = () => {
        providerTurns += 1;
        const stream = new AssistantMessageEventStream();
        const finishCall = { type: "toolCall", id: `${order}-finish`, name: "finish_step", arguments: { outcome_fact_id: "fact-1" } };
        const publishCall = { type: "toolCall", id: `${order}-publish`, name: "publish_observation", arguments: publishArgs() };
        const message = {
          role: "assistant", content: order === "finish-first" ? [finishCall, publishCall] : [publishCall, finishCall],
          api: model.api, provider: model.provider, model: model.id, stopReason: "toolUse",
          usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2,
            cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } }, timestamp: Date.now(),
        };
        queueMicrotask(() => { stream.push({ type: "done", reason: "toolUse", message }); stream.end(); });
        return stream;
      };
      const broker = new ToolBroker(async (record) => {
        calls.push(record.name);
        queueMicrotask(() => broker.accept(successFor(record)));
      });
      const options = createSessionOptions({ ...fixture, model: model.id }, sdk, broker, new AbortController().signal, runtime, model, privateDir);
      ({ session } = await sdk.createAgentSession(options));
      installDomainFinishHook(session, broker);
      await session.prompt("test finish fence");
      assert.equal(providerTurns, 1);
      assert.deepEqual(calls, order === "finish-first" ? ["finish_step"] : ["publish_observation", "finish_step"]);
      assert.equal(broker.domainFinished, true);
    } finally {
      session?.dispose();
      await rm(privateDir, { recursive: true, force: true });
    }
  }
});

test("real Pi finish hook ends turns with unknown or invalid-schema siblings in either order", { timeout: 10_000 }, async () => {
  const sdk = await import("@earendil-works/pi-coding-agent");
  const { AssistantMessageEventStream } = await import("@earendil-works/pi-ai");
  for (const siblingKind of ["unknown", "invalid-schema"]) {
    for (const order of ["before", "after"]) {
      const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-finish-hook-"));
      let session;
      let providerTurns = 0;
      const hostCalls = [];
      try {
        const runtime = await sdk.ModelRuntime.create({
          authPath: join(privateDir, "auth.json"), modelsPath: null, allowModelNetwork: false, refreshOnCreate: false,
        });
        await runtime.setRuntimeApiKey("anthropic", "offline-placeholder");
        const model = runtime.getModels("anthropic")[0];
        runtime.streamSimple = () => {
          providerTurns += 1;
          const stream = new AssistantMessageEventStream();
          const finishCall = {
            type: "toolCall", id: `${siblingKind}-${order}-finish`, name: "finish_step", arguments: { outcome_fact_id: "fact-1" },
          };
          const sibling = siblingKind === "unknown"
            ? { type: "toolCall", id: `${siblingKind}-${order}-sibling`, name: "not_a_tool", arguments: {} }
            : { type: "toolCall", id: `${siblingKind}-${order}-sibling`, name: "read_artifact", arguments: {} };
          const message = {
            role: "assistant", content: order === "before" ? [sibling, finishCall] : [finishCall, sibling],
            api: model.api, provider: model.provider, model: model.id, stopReason: "toolUse",
            usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2,
              cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } }, timestamp: Date.now(),
          };
          queueMicrotask(() => { stream.push({ type: "done", reason: "toolUse", message }); stream.end(); });
          return stream;
        };
        const broker = new ToolBroker(async (record) => {
          hostCalls.push(record.name);
          queueMicrotask(() => broker.accept(successFor(record)));
        });
        const options = createSessionOptions({ ...fixture, model: model.id }, sdk, broker,
          new AbortController().signal, runtime, model, privateDir);
        ({ session } = await sdk.createAgentSession(options));
        installDomainFinishHook(session, broker);
        await session.prompt("test durable finish hook");
        assert.equal(providerTurns, 1, `${siblingKind} ${order}`);
        assert.deepEqual(hostCalls, ["finish_step"], `${siblingKind} ${order}`);
        assert.equal(broker.domainFinished, true);
      } finally {
        session?.dispose();
        await rm(privateDir, { recursive: true, force: true });
      }
    }
  }
});

test("normalization uses authoritative assistant message_end and safe stop categories", () => {
  assert.deepEqual(normalizePiEvent({ type: "message_end", message: {
    role: "assistant", stopReason: "error", errorMessage: "provider secret",
    usage: { input: 4, output: 2, totalTokens: 6, model: "hidden", cost: { total: 0.1 } },
  } }), { event: "provider_turn", stop_category: "error", usage: {
    input: 4, output: 2, totalTokens: 6, cost: { total: 0.1 },
  } });
  assert.equal(normalizePiEvent({ type: "message_update", usage: { input: 99 } }), null);
  assert.deepEqual(normalizePiEvent({ type: "agent_settled", aborted: false }), { event: "agent_settled", aborted: false });
  const lifecycle = normalizePiEvent({ type: "tool_execution_start", toolCallId: "raw-secret", toolName: "finish_step" });
  assert.equal(lifecycle.pi_tool_call_id, stablePiToolCallId("raw-secret"));
  assert.ok(!JSON.stringify(lifecycle).includes("raw-secret"));
});

test("deadline is armed before delayed SDK setup", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const records = collectJsonl(output);
  let loaded = false;
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "secret" },
    sdkLoader: () => new Promise((resolve) => setTimeout(() => { loaded = true; resolve({}); }, 40)),
  });
  input.write(`${JSON.stringify({ ...fixture, budget_ms: 10 })}\n`);
  await assert.rejects(completion, (error) => error.code === "deadline_exceeded");
  assert.equal(loaded, true);
  assert.equal(records.at(-1).outcome, "deadline_exceeded");
});

test("hung teardown keeps a separate grace to deliver the original failed terminal", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const records = collectJsonl(output);
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "secret" }, sdkLoader: () => new Promise(() => {}), drainGraceMs: 30,
  });
  input.write(`${JSON.stringify({ ...fixture, budget_ms: 10 })}\n`);
  await assert.rejects(completion, (error) => error.code === "deadline_exceeded");
  assert.deepEqual(records.filter((record) => record.type === "terminal"), [{
    v: 1, type: "terminal", outcome: "deadline_exceeded", exit_code: 1,
  }]);
});

test("coalesced repeated cancel and late known result are harmless; unsolicited result fails", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const records = collectJsonl(output);
  const sdk = fakeSdk((getOptions) => ({
    subscribe() { return () => {}; },
    async prompt() { await getOptions().customTools[2].execute("cancel-id", { artifact_id: ARTIFACT_ID }); },
    async abort() {}, dispose() {},
  }));
  output.on("data", () => {
    const call = records.find((record) => record.type === "tool_call");
    if (call && !records.cancelSent) {
      records.cancelSent = true;
      const cancel = { v: 1, type: "cancel", reason: "operator" };
      input.write(`${JSON.stringify(cancel)}\n${JSON.stringify(cancel)}\n${JSON.stringify(successFor(call))}\n`);
    }
  });
  const completion = runAdapter({ input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "cancelled");
  assert.equal(records.at(-1).outcome, "cancelled");

  const broker = new ToolBroker(async () => {});
  errorCode(() => broker.accept(baseResult(44)), "unknown_request_id");
});

test("split cancel then late result cannot change the cancelled terminal outcome", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const records = collectJsonl(output);
  const sdk = fakeSdk((getOptions) => ({
    subscribe() { return () => {}; },
    async prompt() { await getOptions().customTools[2].execute("split-cancel", { artifact_id: ARTIFACT_ID }); },
    async abort() {}, dispose() {},
  }));
  output.on("data", () => {
    const call = records.find((record) => record.type === "tool_call");
    if (call && !records.cancelSent) {
      records.cancelSent = true;
      input.write(`${JSON.stringify({ v: 1, type: "cancel", reason: "operator" })}\n`);
      setImmediate(() => input.write(`${JSON.stringify(successFor(call))}\n`));
    }
  });
  const completion = runAdapter({ input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "cancelled");
  await new Promise(setImmediate);
  assert.deepEqual(records.filter((record) => record.type === "terminal").map((record) => record.outcome), ["cancelled"]);
});

test("clean and partial EOF use the terminal controller", async () => {
  for (const partial of [false, true]) {
    const input = new PassThrough();
    const output = new PassThrough();
    const records = collectJsonl(output);
    const sdk = fakeSdk(() => ({
      subscribe() { return () => {}; }, async prompt() { await new Promise(() => {}); }, async abort() {}, dispose() {},
    }));
    const completion = runAdapter({ input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk });
    input.write(`${JSON.stringify(fixture)}\n`);
    if (partial) input.write("{");
    input.end();
    await assert.rejects(completion, (error) => error.code === (partial ? "partial_frame_at_eof" : "unexpected_eof"));
    assert.equal(records.at(-1).outcome, partial ? "protocol_error" : "unexpected_eof");
  }
});

test("graceful completion drains accepted usage and lifecycle events before success terminal", async () => {
  const input = new PassThrough();
  const records = [];
  const output = new Writable({
    highWaterMark: 1,
    write(chunk, _encoding, callback) {
      const record = JSON.parse(chunk.toString("utf8"));
      records.push(record);
      if (record.type === "event" && record.event === "provider_turn") setTimeout(callback, 30);
      else callback();
    },
  });
  let subscriber;
  const sdk = fakeSdk(() => ({
    subscribe(callback) { subscriber = callback; return () => {}; },
    async prompt() {
      subscriber({ type: "message_end", message: {
        role: "assistant", stopReason: "stop", usage: { input: 4, output: 2, totalTokens: 6 },
      } });
      subscriber({ type: "agent_end", willRetry: false });
      subscriber({ type: "agent_settled", aborted: false });
    },
    async abort() { throw new Error("graceful completion must not abort"); },
    dispose() {},
  }));
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk, drainGraceMs: 100,
  });
  input.write(`${JSON.stringify(fixture)}\n`);
  await completion;
  assert.deepEqual(records.filter((record) => record.type === "event" && [
    "provider_turn", "agent_end", "agent_settled",
  ].includes(record.event)).map((record) => record.event), ["provider_turn", "agent_end", "agent_settled"]);
  const usage = records.find((record) => record.event === "provider_turn").usage;
  assert.deepEqual(usage, { input: 4, output: 2, totalTokens: 6 });
  assert.deepEqual(records.at(-1), { v: 1, type: "terminal", outcome: "session_ended", exit_code: 0 });
});

test("provider stopReason error that does not throw produces one failed terminal outcome", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const records = collectJsonl(output);
  let subscriber;
  const sdk = fakeSdk(() => ({
    subscribe(callback) { subscriber = callback; return () => {}; },
    async prompt() {
      subscriber({ type: "message_end", message: { role: "assistant", stopReason: "error", errorMessage: "secret",
        usage: { input: 1, output: 0, totalTokens: 1 } } });
      subscriber({ type: "agent_settled", aborted: false });
    },
    async abort() {}, dispose() {},
  }));
  const completion = runAdapter({ input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "provider_error");
  assert.deepEqual(records.filter((r) => r.type === "terminal").map((r) => r.outcome), ["provider_error"]);
  assert.ok(!JSON.stringify(records).includes("secret"));
});

test("ProtocolWriter bounds frames, global queue, backpressure, and closed output", async () => {
  const sink = new PassThrough();
  const frameWriter = new ProtocolWriter(sink, { maxFrameBytes: 10 });
  await assert.rejects(frameWriter.send({ value: "too long" }), (error) => error.code === "output_frame_too_large");

  const slow = new Writable({ highWaterMark: 1, write(_chunk, _encoding, callback) { setTimeout(callback, 30); } });
  const queueWriter = new ProtocolWriter(slow, { maxQueueBytes: 25 });
  const first = queueWriter.send({ a: "12345678" });
  await assert.rejects(queueWriter.send({ b: "12345678" }), (error) => error.code === "output_queue_too_large");
  await assert.rejects(first);

  const closed = new PassThrough();
  const closedWriter = new ProtocolWriter(closed);
  closed.destroy();
  await new Promise(setImmediate);
  await assert.rejects(closedWriter.send({ ok: true }), (error) => ["output_closed", "output_error"].includes(error.code));

  const input = new PassThrough();
  let adapterWrites = 0;
  const adapterOutput = new Writable({
    write(_chunk, _encoding, callback) { adapterWrites += 1; callback(); },
    destroy(_error, callback) { callback(new Error("synchronous destroy failure")); },
  });
  const completion = runAdapter({ input, output: adapterOutput, writerOptions: { maxFrameBytes: 10 }, drainGraceMs: 20 });
  await assert.rejects(completion, (error) => error.code === "output_frame_too_large");
  assert.equal(adapterWrites, 0);
  assert.equal(input.listenerCount("data"), 0);
  assert.equal(adapterOutput.listenerCount("error"), 0);
  assert.equal(adapterOutput.listenerCount("close"), 0);
});

test("cancel interrupts a blocked legal tool send, bounds drain, and starts no post-stop events", async () => {
  for (const readerResumes of [true, false]) {
    const input = new PassThrough();
    const startedRecords = [];
    let blockedWrite;
    const output = new Writable({
      highWaterMark: 1,
      write(chunk, _encoding, callback) {
        const record = JSON.parse(chunk.toString("utf8"));
        startedRecords.push(record);
        if (record.type === "tool_call") {
          blockedWrite = callback;
          queueMicrotask(() => input.write(`${JSON.stringify({ v: 1, type: "cancel", reason: "operator" })}\n`));
          if (readerResumes) setTimeout(() => callback(), 30);
          return;
        }
        callback();
      },
    });
    let subscriber;
    const sdk = fakeSdk((getOptions) => ({
      subscribe(callback) { subscriber = callback; return () => {}; },
      async prompt() {
        const args = publishArgs();
        args.artifact.content = Buffer.alloc(256 * 1024).toString("base64");
        await getOptions().customTools[1].execute(`blocked-${readerResumes}`, args);
      },
      async abort() {
        subscriber({ type: "agent_settled", aborted: true });
        if (!readerResumes) await new Promise(() => {});
      },
      dispose() {},
    }));
    const completion = runAdapter({
      input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk, drainGraceMs: 100,
    });
    input.write(`${JSON.stringify(fixture)}\n`);
    if (readerResumes) {
      await assert.rejects(completion, (error) => error.code === "cancelled");
      const toolIndex = startedRecords.findIndex((record) => record.type === "tool_call");
      assert.ok(toolIndex >= 0);
      assert.deepEqual(startedRecords.slice(toolIndex + 1).map((record) => record.type), ["terminal"]);
      assert.equal(startedRecords.at(-1).outcome, "cancelled");
    } else {
      await assert.rejects(completion, (error) => error.code === "output_drain_timeout");
      assert.equal(output.destroyed, true);
      assert.ok(blockedWrite);
      assert.deepEqual(startedRecords.filter((record) => record.type === "event" && record.event === "agent_settled"), []);
    }
  }
});

test("asynchronous destroy errors stay handled until output close", async () => {
  const input = new PassThrough();
  const output = new Writable({
    write(chunk, _encoding, callback) {
      const record = JSON.parse(chunk.toString("utf8"));
      if (record.type !== "terminal") callback();
    },
    destroy(_error, callback) { setImmediate(() => callback(new Error("async destroy failed"))); },
  });
  const sdk = fakeSdk(() => ({
    subscribe() { return () => {}; }, async prompt() {}, async abort() {}, dispose() {},
  }));
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk, drainGraceMs: 20,
  });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "output_drain_timeout");
  assert.equal(output.destroyed, true);
  assert.equal(output.listenerCount("error"), 0);
  assert.equal(output.listenerCount("close"), 0);
});

test("output failure waits for responsive abort and session cleanup within teardown grace", async () => {
  const input = new PassThrough();
  let abortDone = false;
  let sessionCleanupDone = false;
  let sessionDir;
  let releasePrompt;
  const output = new Writable({
    write(chunk, _encoding, callback) {
      const record = JSON.parse(chunk.toString("utf8"));
      if (record.type === "event" && record.event === "agent_end") callback(new Error("output failed"));
      else callback();
    },
  });
  let subscriber;
  const sdk = fakeSdk(() => ({
    subscribe(callback) { subscriber = callback; return () => {}; },
    async prompt() {
      subscriber({ type: "agent_end", willRetry: false });
      await new Promise((resolve) => { releasePrompt = resolve; });
      await new Promise((resolve) => setTimeout(resolve, 15));
    },
    async abort() {
      await new Promise((resolve) => setTimeout(resolve, 30));
      abortDone = true;
      releasePrompt();
    },
    dispose() { sessionCleanupDone = true; },
  }), { created: ({ authPath }) => { sessionDir = dirname(authPath); } });
  const startedAt = Date.now();
  const completion = runAdapter({
    input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk, drainGraceMs: 100,
  });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "output_error");
  assert.equal(abortDone, true);
  assert.equal(sessionCleanupDone, true);
  await assert.rejects(stat(sessionDir), (error) => error.code === "ENOENT");
  assert.ok(Date.now() - startedAt >= 40);
});

test("terminal write failure rejects an otherwise successful adapter completion", async () => {
  const input = new PassThrough();
  const accepted = [];
  let terminalAttempts = 0;
  const output = new Writable({
    write(chunk, _encoding, callback) {
      const record = JSON.parse(chunk.toString("utf8"));
      if (record.type === "terminal") {
        terminalAttempts += 1;
        const error = new Error("terminal EPIPE");
        error.code = "EPIPE";
        callback(error);
      } else {
        accepted.push(record);
        callback();
      }
    },
  });
  const sdk = fakeSdk(() => ({
    subscribe() { return () => {}; }, async prompt() {}, async abort() {}, dispose() {},
  }));
  const completion = runAdapter({ input, output, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk });
  input.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(completion, (error) => error.code === "output_error");
  assert.equal(terminalAttempts, 1);
  assert.ok(accepted.some((record) => record.type === "hello"));
  assert.ok(accepted.some((record) => record.type === "event"));
});

test("terminal output cap and terminal drain timeout reject successful outcomes", async () => {
  const sdk = fakeSdk(() => ({
    subscribe() { return () => {}; }, async prompt() {}, async abort() {}, dispose() {},
  }));

  const cappedInput = new PassThrough();
  const cappedOutput = new PassThrough();
  const cappedRecords = collectJsonl(cappedOutput);
  const capped = runAdapter({
    input: cappedInput, output: cappedOutput, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk,
    writerOptions: { maxTotalBytes: 225 },
  });
  cappedInput.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(capped, (error) => error.code === "total_output_too_large");
  assert.deepEqual(cappedRecords.map((record) => record.type), ["hello", "event"]);

  const timedInput = new PassThrough();
  const timedRecords = [];
  const timedOutput = new Writable({
    highWaterMark: 1,
    write(chunk, _encoding, callback) {
      const record = JSON.parse(chunk.toString("utf8"));
      timedRecords.push(record);
      if (record.type !== "terminal") callback();
    },
  });
  const timed = runAdapter({
    input: timedInput, output: timedOutput, env: { PI_API_KEY: "secret" }, sdkLoader: async () => sdk, drainGraceMs: 30,
  });
  timedInput.write(`${JSON.stringify(fixture)}\n`);
  await assert.rejects(timed, (error) => error.code === "output_drain_timeout");
  assert.equal(timedRecords.filter((record) => record.type === "terminal").length, 1);
  assert.equal(timedOutput.destroyed, true);
});

test("session temp directory is removed even when synchronous teardown throws", async () => {
  let sessionDir;
  const sdk = fakeSdk(() => ({
    subscribe() { return () => {}; },
    async prompt() {},
    async abort() {},
    dispose() { throw new Error("dispose failed"); },
  }), { created: ({ authPath }) => { sessionDir = dirname(authPath); } });
  await assert.rejects(runSession(fixture, {
    sdk,
    apiKey: "secret",
    broker: new ToolBroker(async () => {}),
    send: async () => {},
    sessionAbortController: new AbortController(),
  }), /dispose failed/);
  await assert.rejects(stat(sessionDir), (error) => error.code === "ENOENT");
});

test("custom provider config reaches only a private ephemeral models file", async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  let loaded;
  let mode;
  const sdk = fakeSdk(() => ({
    subscribe() { return () => {}; }, async prompt() {}, async abort() {}, dispose() {},
  }), { created: async ({ modelsPath }) => {
    loaded = JSON.parse(await readFile(modelsPath, "utf8"));
    mode = (await stat(modelsPath)).mode & 0o777;
  } });
  const start = {
    ...fixture,
    provider: "rabbit-commandcode",
    model: "deepseek/deepseek-v4.1-flash",
  };
  const completion = runAdapter({
    input,
    output,
    env: {
      PI_API_KEY: "secret",
      PI_SDK_PROVIDER_CONFIG_JSON: JSON.stringify(CUSTOM_PROVIDER),
    },
    sdkLoader: async () => sdk,
  });
  input.write(`${JSON.stringify(start)}\n`);
  await completion;
  assert.deepEqual(loaded, { providers: { "rabbit-commandcode": CUSTOM_PROVIDER } });
  assert.equal(mode, 0o600);
  assert.ok(!JSON.stringify(loaded).includes("secret"));
});

test("test-only executable harness sends the real SDK wire shape and cleans secrets", async () => {
  const requests = [];
  const providerServer = createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      requests.push({
        method: request.method,
        url: request.url,
        headers: request.headers,
        body: JSON.parse(Buffer.concat(chunks).toString("utf8")),
      });
      const common = {
        id: "chatcmpl-rabbit-test", object: "chat.completion.chunk",
        created: 1_700_000_000, model: "deepseek/deepseek-v4.1-flash",
      };
      response.writeHead(200, { "content-type": "text/event-stream" });
      response.write(`data: ${JSON.stringify({
        ...common,
        choices: [{ index: 0, delta: { role: "assistant", content: "done" }, finish_reason: null }],
      })}\n\n`);
      response.write(`data: ${JSON.stringify({
        ...common,
        choices: [{ index: 0, delta: {}, finish_reason: "stop" }],
        usage: { prompt_tokens: 5, completion_tokens: 1, total_tokens: 6 },
      })}\n\n`);
      response.end("data: [DONE]\n\n");
    });
  });
  const providerUrl = await listen(providerServer);
  const privateTmp = await mkdtemp(join(tmpdir(), "rabbit-pi-wire-test-"));
  const provider = structuredClone(CUSTOM_PROVIDER);
  provider.baseUrl = `${providerUrl}/provider/v1`;
  const child = spawnLoopbackAdapter({
    ...process.env,
    TMPDIR: privateTmp,
    PI_API_KEY: "wire-secret",
    PI_SDK_PROVIDER_CONFIG_JSON: JSON.stringify(provider),
  });
  const records = collectJsonl(child.stdout);
  const stderr = [];
  child.stderr.on("data", (chunk) => stderr.push(chunk));
  child.stdin.write(`${JSON.stringify({
    ...fixture,
    provider: "rabbit-commandcode",
    model: "deepseek/deepseek-v4.1-flash",
    budget_ms: 10_000,
  })}\n`);
  try {
    const exited = await waitForExit(child);
    assert.equal(exited.code, 0);
    assert.equal(exited.signal, null);
    assert.equal(requests.length, 1);
    const [request] = requests;
    assert.equal(request.method, "POST");
    assert.equal(request.url, "/provider/v1/chat/completions");
    assert.equal(request.headers.authorization, "Bearer wire-secret");
    assert.equal(request.headers["x-cmd-zdr"], "1");
    assert.equal(request.body.model, "deepseek/deepseek-v4.1-flash");
    assert.equal(request.body.stream, true);
    assert.equal(request.body.stream_options.include_usage, true);
    assert.ok(Array.isArray(request.body.messages) && request.body.messages.length > 0);
    assert.deepEqual(request.body.tools.map((tool) => tool.function.name), TOOL_NAMES);
    assert.equal(Number.isSafeInteger(request.body.max_tokens), true);
    assert.equal("max_completion_tokens" in request.body, false);
    assert.equal("store" in request.body, false);
    assert.equal("reasoning_effort" in request.body, false);
    assert.deepEqual(records.at(-1), {
      v: 1, type: "terminal", outcome: "session_ended", exit_code: 0,
    });
    const stdoutJson = JSON.stringify(records);
    assert.equal(stdoutJson.includes("wire-secret"), false);
    assert.equal(Buffer.concat(stderr).length, 0);
    assert.deepEqual(await readdir(privateTmp), []);
  } finally {
    child.kill("SIGKILL");
    await closeServer(providerServer);
    await rm(privateTmp, { recursive: true, force: true });
  }
});

test("test-only executable real SDK refuses same-origin and cross-origin redirects", async () => {
  let initialRequests = 0;
  let sameOriginReplayRequests = 0;
  let crossOriginReplayRequests = 0;
  let redirectLocation;
  const destination = createServer((request, response) => {
    request.resume();
    crossOriginReplayRequests += 1;
    response.writeHead(200).end("unexpected");
  });
  const destinationUrl = await listen(destination);
  const origin = createServer((request, response) => {
    request.resume();
    if (request.url === "/provider/v1/chat/completions") {
      initialRequests += 1;
      response.writeHead(307, { location: redirectLocation }).end();
      return;
    }
    sameOriginReplayRequests += 1;
    response.writeHead(200).end("unexpected");
  });
  const originUrl = await listen(origin);
  const provider = structuredClone(CUSTOM_PROVIDER);
  provider.baseUrl = `${originUrl}/provider/v1`;
  const start = {
    ...fixture,
    provider: "rabbit-commandcode",
    model: "deepseek/deepseek-v4.1-flash",
    budget_ms: 10_000,
  };

  async function runRedirect(location) {
    redirectLocation = location;
    const child = spawnLoopbackAdapter({
      ...process.env,
      PI_API_KEY: "redirect-secret",
      PI_SDK_PROVIDER_CONFIG_JSON: JSON.stringify(provider),
    });
    const records = collectJsonl(child.stdout);
    const stderr = [];
    child.stderr.on("data", (chunk) => stderr.push(chunk));
    child.stdin.write(`${JSON.stringify(start)}\n`);
    try {
      const exited = await waitForExit(child);
      assert.equal(exited.code, 1);
      assert.deepEqual(records.at(-1), {
        v: 1, type: "terminal", outcome: "provider_error", exit_code: 1,
      });
      assert.equal(JSON.stringify(records).includes("redirect-secret"), false);
      assert.equal(Buffer.concat(stderr).length, 0);
    } finally {
      child.kill("SIGKILL");
    }
  }

  try {
    await runRedirect(`${originUrl}/alternate`);
    await runRedirect(`${destinationUrl}/stolen`);
    assert.equal(initialRequests, 2);
    assert.equal(sameOriginReplayRequests, 0);
    assert.equal(crossOriginReplayRequests, 0);
  } finally {
    await Promise.all([closeServer(origin), closeServer(destination)]);
  }
});

test("executable environment allowlist removes provider logs, headers, and ambient credentials", () => {
  const env = {
    PI_API_KEY: "keep",
    PI_SDK_PROVIDER_CONFIG_JSON: JSON.stringify(CUSTOM_PROVIDER),
    PATH: "/bin",
    OPENAI_LOG: "debug",
    OPENAI_CUSTOM_HEADERS: "secret",
    AWS_SECRET_ACCESS_KEY: "secret",
  };
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  const protocol = isolateExecutable({ env, stdout, stderr });
  console.log("suppressed");
  console.assert(false, "suppressed");
  stdout.write("suppressed");
  stderr.write("suppressed");
  protocol.write(Buffer.from("protocol"));
  assert.deepEqual(env, {
    PI_API_KEY: "keep",
    PI_SDK_PROVIDER_CONFIG_JSON: JSON.stringify(CUSTOM_PROVIDER),
    PATH: "/bin",
  });
  assert.ok(EXECUTABLE_ENV_ALLOWLIST.includes("NODE_EXTRA_CA_CERTS"));
  assert.equal(stdout.read().toString(), "protocol");
  assert.equal(stderr.readableLength, 0);
});

test("production executable exits with parent stdin open on malformed input", async () => {
  const child = spawn(process.execPath, [fileURLToPath(new URL("../adapter.mjs", import.meta.url))], {
    cwd: new URL("..", import.meta.url), stdio: ["pipe", "pipe", "pipe"], env: { ...process.env, PI_API_KEY: "secret" },
  });
  const stdout = [];
  const stderr = [];
  child.stdout.on("data", (chunk) => stdout.push(chunk));
  child.stderr.on("data", (chunk) => stderr.push(chunk));
  child.stdin.write("{}\n");
  const exited = await waitForExit(child);
  assert.equal(exited.code, 1);
  const lines = Buffer.concat(stdout).toString().trim().split("\n").map(JSON.parse);
  assert.equal(lines.at(-1).outcome, "protocol_error");
  assert.equal(Buffer.concat(stderr).length, 0);
});

test("production executable completes an offline provider/tool flow with parent stdin open", async () => {
  const model = await offlineAnthropicModel();
  const preload = fileURLToPath(new URL("../offline-provider-preload.mjs", import.meta.url));
  const child = spawn(process.execPath, [fileURLToPath(new URL("../adapter.mjs", import.meta.url))], {
    cwd: new URL("..", import.meta.url), stdio: ["pipe", "pipe", "pipe"],
    env: { ...process.env, PI_API_KEY: "secret", NODE_OPTIONS: `--import=${preload}`, TEST_OFFLINE_PROVIDER_MODE: "success" },
  });
  const records = collectJsonl(child.stdout);
  const stderr = [];
  child.stderr.on("data", (chunk) => stderr.push(chunk));
  child.stdout.on("data", () => {
    const call = records.find((record) => record.type === "tool_call");
    if (call && !records.resultSent) {
      records.resultSent = true;
      child.stdin.write(`${JSON.stringify(successFor(call))}\n`);
    }
  });
  child.stdin.write(`${JSON.stringify({ ...fixture, model: model.id, budget_ms: 5_000 })}\n`);
  const exited = await waitForExit(child);
  assert.equal(exited.code, 0);
  assert.deepEqual(records.filter((record) => record.type === "event" && [
    "provider_turn", "tool_execution_start", "tool_execution_end", "agent_end", "agent_settled",
  ].includes(record.event)).map((record) => record.event), [
    "provider_turn", "tool_execution_start", "tool_execution_end", "agent_end", "agent_settled",
  ]);
  const providerTurn = records.find((record) => record.event === "provider_turn");
  assert.equal(providerTurn.usage.input, 4);
  assert.equal(providerTurn.usage.output, 2);
  assert.equal(providerTurn.usage.totalTokens, 6);
  assert.ok(records.indexOf(providerTurn) < records.length - 1);
  assert.deepEqual(records.at(-1), { v: 1, type: "terminal", outcome: "domain_finished", exit_code: 0 });
  assert.equal(Buffer.concat(stderr).length, 0);
});

test("production executable exits nonzero on a deterministic terminal EPIPE", async () => {
  const model = await offlineAnthropicModel();
  const preload = fileURLToPath(new URL("../offline-provider-preload.mjs", import.meta.url));
  const child = spawn(process.execPath, [fileURLToPath(new URL("../adapter.mjs", import.meta.url))], {
    cwd: new URL("..", import.meta.url), stdio: ["pipe", "pipe", "pipe"],
    env: {
      ...process.env, PI_API_KEY: "secret", NODE_OPTIONS: `--import=${preload}`,
      TEST_OFFLINE_PROVIDER_MODE: "success", TEST_TERMINAL_WRITE_FAILURE: "1",
    },
  });
  const records = collectJsonl(child.stdout);
  const stderr = [];
  child.stderr.on("data", (chunk) => stderr.push(chunk));
  child.stdout.on("data", () => {
    const call = records.find((record) => record.type === "tool_call");
    if (call && !records.resultSent) {
      records.resultSent = true;
      child.stdin.write(`${JSON.stringify(successFor(call))}\n`);
    }
  });
  child.stdin.write(`${JSON.stringify({ ...fixture, model: model.id, budget_ms: 5_000 })}\n`);
  const exited = await waitForExit(child);
  assert.equal(exited.code, 1);
  assert.equal(exited.signal, null);
  assert.ok(records.some((record) => record.type === "hello"));
  assert.ok(records.some((record) => record.event === "agent_settled"));
  assert.equal(records.some((record) => record.type === "terminal"), false);
  assert.equal(Buffer.concat(stderr).length, 0);
});

test("production real SDK offline provider keeps stdout JSONL and leaks no console/provider sentinel", async () => {
  const model = await offlineAnthropicModel();
  const sentinel = "SDK_CONSOLE_SENTINEL_PROVIDER_SECRET";
  const preload = fileURLToPath(new URL("../offline-provider-preload.mjs", import.meta.url));
  const child = spawn(process.execPath, [fileURLToPath(new URL("../adapter.mjs", import.meta.url))], {
    cwd: new URL("..", import.meta.url), stdio: ["pipe", "pipe", "pipe"],
    env: {
      ...process.env, PI_API_KEY: "pi-api-secret", NODE_OPTIONS: `--import=${preload}`,
      TEST_SENTINEL: sentinel, ANTHROPIC_LOG: "debug", ANTHROPIC_CUSTOM_HEADERS: `x-secret: ${sentinel}`,
    },
  });
  const stdout = [];
  const stderr = [];
  child.stdout.on("data", (chunk) => stdout.push(chunk));
  child.stderr.on("data", (chunk) => stderr.push(chunk));
  child.stdin.write(`${JSON.stringify({ ...fixture, model: model.id, budget_ms: 5_000 })}\n`);
  const exited = await waitForExit(child);
  assert.equal(exited.code, 1);
  const out = Buffer.concat(stdout).toString();
  const err = Buffer.concat(stderr).toString();
  const records = out.trim().split("\n").map(JSON.parse);
  assert.equal(records.at(-1).outcome, "provider_error");
  assert.ok(!out.includes(sentinel) && !out.includes("pi-api-secret"));
  assert.ok(!err.includes(sentinel) && !err.includes("pi-api-secret"));
});
