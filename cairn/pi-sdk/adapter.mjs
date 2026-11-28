#!/usr/bin/env node

import { readFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export const PROTOCOL_VERSION = 1;
export const PI_PACKAGE = "@earendil-works/pi-coding-agent";
export const PI_VERSION = "1.6.0";
export const TOOL_NAMES = Object.freeze(["finish_step", "publish_observation", "read_artifact"]);
export const MAX_FRAME_BYTES = 12 * 1024 * 1024;
export const MAX_TOTAL_INPUT_BYTES = 32 * 1024 * 1024;
export const MAX_STDERR_BYTES = 16 * 1024;
export const MAX_RUN_SECONDS = 60 * 60;

const REGISTRY = Object.freeze(JSON.parse(readFileSync(new URL("./registry.json", import.meta.url), "utf8")));

export function validateInstalledPiVersion() {
  let installed;
  try {
    installed = JSON.parse(readFileSync(
      new URL("./node_modules/@earendil-works/pi-coding-agent/package.json", import.meta.url), "utf8",
    )).version;
  } catch {
    fail("pi_package_unavailable");
  }
  if (installed !== PI_VERSION) fail("pi_version_mismatch");
  return installed;
}

export class ProtocolError extends Error {
  constructor(code) {
    super(code);
    this.name = "ProtocolError";
    this.code = code;
  }
}

function fail(code) {
  throw new ProtocolError(code);
}

export function isRecord(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value) && Object.getPrototypeOf(value) === Object.prototype;
}

export function exactKeys(value, keys, code = "invalid_keys") {
  if (!isRecord(value)) fail(code);
  const actual = Object.keys(value).sort();
  const expected = [...keys].sort();
  if (actual.length !== expected.length || actual.some((key, index) => key !== expected[index])) fail(code);
}

function boundedString(value, min, max, code) {
  if (typeof value !== "string" || value.length < min || Buffer.byteLength(value, "utf8") > max) fail(code);
  return value;
}

function finiteNumber(value, code) {
  if (typeof value !== "number" || !Number.isFinite(value)) fail(code);
  return value;
}

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (isRecord(value)) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

export class JsonlDecoder {
  constructor({ maxFrameBytes = MAX_FRAME_BYTES, maxTotalBytes = MAX_TOTAL_INPUT_BYTES } = {}) {
    this.maxFrameBytes = maxFrameBytes;
    this.maxTotalBytes = maxTotalBytes;
    this.totalBytes = 0;
    this.buffer = Buffer.alloc(0);
    this.decoder = new TextDecoder("utf-8", { fatal: true });
  }

  push(chunk) {
    const bytes = Buffer.from(chunk);
    this.totalBytes += bytes.length;
    if (this.totalBytes > this.maxTotalBytes) fail("total_input_too_large");
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, bytes]) : bytes;
    const frames = [];
    for (;;) {
      const lf = this.buffer.indexOf(0x0a);
      if (lf < 0) break;
      let frame = this.buffer.subarray(0, lf);
      this.buffer = this.buffer.subarray(lf + 1);
      if (frame.length > this.maxFrameBytes) fail("frame_too_large");
      if (frame.length && frame[frame.length - 1] === 0x0d) frame = frame.subarray(0, frame.length - 1);
      if (!frame.length) fail("empty_frame");
      let text;
      try {
        text = this.decoder.decode(frame);
      } catch {
        fail("invalid_utf8");
      }
      let value;
      try {
        value = JSON.parse(text);
      } catch {
        fail("invalid_json");
      }
      if (!isRecord(value)) fail("frame_not_object");
      frames.push(value);
    }
    if (this.buffer.length > this.maxFrameBytes) fail("frame_too_large");
    return frames;
  }

  finish() {
    if (this.buffer.length) fail("partial_frame_at_eof");
  }
}

export function validateStart(value, { registry = REGISTRY } = {}) {
  exactKeys(value, [
    "v", "type", "run_id", "cwd", "provider", "model", "system_prompt", "prompt",
    "tools", "tool_registry_sha256", "deadline_monotonic",
  ], "invalid_start_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "start") fail("expected_start");
  boundedString(value.run_id, 1, 256, "invalid_run_id");
  boundedString(value.cwd, 1, 4096, "invalid_cwd");
  boundedString(value.provider, 1, 256, "invalid_provider");
  boundedString(value.model, 1, 512, "invalid_model");
  boundedString(value.system_prompt, 1, 256 * 1024, "invalid_system_prompt");
  boundedString(value.prompt, 1, 256 * 1024, "invalid_prompt");
  finiteNumber(value.deadline_monotonic, "invalid_deadline");
  if (value.deadline_monotonic <= 0) fail("invalid_deadline");
  if (!Array.isArray(value.tools) || value.tools.length !== TOOL_NAMES.length) fail("invalid_tools");
  for (const tool of value.tools) {
    exactKeys(tool, ["name", "description", "input_schema"], "invalid_tool_keys");
    boundedString(tool.name, 1, 128, "invalid_tool_name");
    boundedString(tool.description, 1, 16 * 1024, "invalid_tool_description");
    if (!isRecord(tool.input_schema)) fail("invalid_tool_schema");
  }
  if (canonical(value.tools) !== canonical(registry.tools)) fail("tool_schema_mismatch");
  if (typeof value.tool_registry_sha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.tool_registry_sha256)) {
    fail("invalid_registry_digest");
  }
  if (value.tool_registry_sha256 !== registry.sha256) fail("registry_digest_mismatch");
  return value;
}

export function validateCancel(value) {
  exactKeys(value, ["v", "type", "reason"], "invalid_cancel_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "cancel") fail("invalid_message_type");
  boundedString(value.reason, 1, 1024, "invalid_cancel_reason");
  return value;
}

export function validateToolResult(value, pendingName) {
  exactKeys(value, [
    "v", "type", "request_id", "status", "diagnostic", "artifact", "fact", "step",
    "content_base64", "terminate",
  ], "invalid_tool_result_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "tool_result") fail("invalid_message_type");
  if (!Number.isSafeInteger(value.request_id) || value.request_id < 1) fail("invalid_request_id");
  if (!["success", "refusal", "uncertain"].includes(value.status)) fail("invalid_tool_status");
  boundedString(value.diagnostic, 0, 16 * 1024, "invalid_diagnostic");
  if (value.artifact !== null) {
    exactKeys(value.artifact, ["artifact_id", "kind", "media_type", "byte_length", "sha256", "key"], "invalid_artifact");
    boundedString(value.artifact.artifact_id, 1, 256, "invalid_artifact");
    if (!["tool_output", "http_request", "http_response", "screenshot", "diagnostic"].includes(value.artifact.kind)) fail("invalid_artifact");
    boundedString(value.artifact.media_type, 3, 255, "invalid_artifact");
    if (!Number.isSafeInteger(value.artifact.byte_length) || value.artifact.byte_length < 0) fail("invalid_artifact");
    if (typeof value.artifact.sha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.artifact.sha256)) fail("invalid_artifact");
    if (value.artifact.key !== null) boundedString(value.artifact.key, 1, 256, "invalid_artifact");
  }
  if (value.fact !== null) {
    exactKeys(value.fact, ["fact_id", "key"], "invalid_fact");
    boundedString(value.fact.fact_id, 1, 256, "invalid_fact");
    boundedString(value.fact.key, 1, 256, "invalid_fact");
  }
  if (value.step !== null) {
    exactKeys(value.step, ["step_id", "outcome_fact_id", "key"], "invalid_step");
    boundedString(value.step.step_id, 1, 256, "invalid_step");
    boundedString(value.step.outcome_fact_id, 1, 256, "invalid_step");
    boundedString(value.step.key, 1, 256, "invalid_step");
  }
  if (value.content_base64 !== null) {
    boundedString(value.content_base64, 0, 12 * 1024 * 1024, "invalid_content");
    const decoded = Buffer.from(value.content_base64, "base64");
    if (decoded.length > 8 * 1024 * 1024 || value.content_base64.length % 4 !== 0 || decoded.toString("base64") !== value.content_base64) {
      fail("invalid_content_base64");
    }
  }
  if (typeof value.terminate !== "boolean") fail("invalid_terminate");
  if (value.terminate && (pendingName !== "finish_step" || value.status !== "success")) fail("invalid_terminate");
  return value;
}

function toolResultForPi(value) {
  const payload = {
    status: value.status,
    diagnostic: value.diagnostic,
    artifact: value.artifact,
    fact: value.fact,
    step: value.step,
    content_base64: value.content_base64,
  };
  return {
    content: [{ type: "text", text: JSON.stringify(payload) }],
    details: payload,
    isError: value.status !== "success",
    terminate: value.terminate,
  };
}

export class ToolBroker {
  constructor(send) {
    this.send = send;
    this.nextRequestId = 1;
    this.pending = new Map();
    this.seenPiToolCallIds = new Set();
    this.seenRequestIds = new Set();
    this.closed = false;
  }

  call(piToolCallId, name, argumentsValue, signals = []) {
    if (this.closed) return Promise.reject(new ProtocolError("broker_closed"));
    boundedString(piToolCallId, 1, 1024, "invalid_pi_tool_call_id");
    if (!TOOL_NAMES.includes(name)) fail("unknown_tool");
    if (!isRecord(argumentsValue)) fail("invalid_tool_arguments");
    if (this.seenPiToolCallIds.has(piToolCallId)) fail("duplicate_pi_tool_call_id");
    this.seenPiToolCallIds.add(piToolCallId);
    const requestId = this.nextRequestId++;
    return new Promise((resolve, reject) => {
      const listeners = [];
      const cleanup = () => {
        for (const [signal, listener] of listeners) signal.removeEventListener("abort", listener);
      };
      const rejectPending = (code) => {
        if (!this.pending.delete(requestId)) return;
        cleanup();
        reject(new ProtocolError(code));
      };
      for (const signal of signals.filter(Boolean)) {
        if (signal.aborted) {
          reject(new ProtocolError("tool_call_aborted"));
          return;
        }
        const listener = () => rejectPending("tool_call_aborted");
        signal.addEventListener("abort", listener, { once: true });
        listeners.push([signal, listener]);
      }
      this.pending.set(requestId, { name, resolve, reject, cleanup });
      try {
        this.send({
          v: PROTOCOL_VERSION,
          type: "tool_call",
          request_id: requestId,
          pi_tool_call_id: piToolCallId,
          name,
          arguments: argumentsValue,
        });
      } catch (error) {
        this.pending.delete(requestId);
        cleanup();
        reject(error);
      }
    });
  }

  accept(value) {
    if (!isRecord(value) || !Number.isSafeInteger(value.request_id)) fail("invalid_request_id");
    if (this.seenRequestIds.has(value.request_id)) fail("duplicate_tool_result");
    const pending = this.pending.get(value.request_id);
    if (!pending) fail("unknown_request_id");
    validateToolResult(value, pending.name);
    this.pending.delete(value.request_id);
    this.seenRequestIds.add(value.request_id);
    pending.cleanup();
    pending.resolve(toolResultForPi(value));
  }

  rejectAll(code) {
    this.closed = true;
    for (const pending of this.pending.values()) {
      pending.cleanup();
      pending.reject(new ProtocolError(code));
    }
    this.pending.clear();
  }
}

export function createEmptyResourceLoader(systemPrompt, createExtensionRuntime) {
  return {
    getExtensions: () => ({ extensions: [], errors: [], runtime: createExtensionRuntime() }),
    getSkills: () => ({ skills: [], diagnostics: [] }),
    getPrompts: () => ({ prompts: [], diagnostics: [] }),
    getThemes: () => ({ themes: [], diagnostics: [] }),
    getAgentsFiles: () => ({ agentsFiles: [] }),
    getSystemPrompt: () => systemPrompt,
    getSystemPromptSource: () => undefined,
    getAppendSystemPrompt: () => [],
    getAppendSystemPromptSources: () => [],
    extendResources: () => {},
    reload: async () => {},
  };
}

export function createToolDefinitions(tools, broker, sessionSignal) {
  return tools.map((tool) => ({
    name: tool.name,
    label: tool.name,
    description: tool.description,
    parameters: tool.input_schema,
    executionMode: "sequential",
    async execute(toolCallId, params, signal) {
      return broker.call(toolCallId, tool.name, params, [signal, sessionSignal]);
    },
  }));
}

export function createSessionOptions(start, sdk, broker, sessionSignal, modelRuntime, model, agentDir) {
  return {
    cwd: start.cwd,
    agentDir,
    modelRuntime,
    model,
    thinkingLevel: "off",
    resourceLoader: createEmptyResourceLoader(start.system_prompt, sdk.createExtensionRuntime),
    tools: [...TOOL_NAMES],
    customTools: createToolDefinitions(start.tools, broker, sessionSignal),
    sessionManager: sdk.SessionManager.inMemory(start.cwd),
    settingsManager: sdk.SettingsManager.inMemory({
      compaction: { enabled: false },
      retry: { enabled: false },
      cacheWarming: "off",
    }),
  };
}

function safeUsage(usage) {
  if (!isRecord(usage)) return null;
  const output = {};
  for (const key of ["input", "output", "cacheRead", "cacheWrite", "totalTokens"]) {
    if (typeof usage[key] === "number" && Number.isFinite(usage[key])) output[key] = usage[key];
  }
  if (isRecord(usage.cost)) {
    output.cost = {};
    for (const key of ["input", "output", "cacheRead", "cacheWrite", "total"]) {
      if (typeof usage.cost[key] === "number" && Number.isFinite(usage.cost[key])) output.cost[key] = usage.cost[key];
    }
  }
  return output;
}

export function normalizePiEvent(event) {
  if (!isRecord(event) || typeof event.type !== "string") return null;
  if (event.type === "tool_execution_start") {
    if (typeof event.toolCallId !== "string" || !TOOL_NAMES.includes(event.toolName)) return null;
    return { event: "tool_execution_start", pi_tool_call_id: event.toolCallId, name: event.toolName };
  }
  if (event.type === "tool_execution_end") {
    if (typeof event.toolCallId !== "string" || !TOOL_NAMES.includes(event.toolName)) return null;
    return {
      event: "tool_execution_end",
      pi_tool_call_id: event.toolCallId,
      name: event.toolName,
      is_error: event.isError === true,
      ...(typeof event.durationMs === "number" && Number.isFinite(event.durationMs) ? { duration_ms: event.durationMs } : {}),
    };
  }
  if (event.type === "agent_end") return { event: "agent_end", will_retry: event.willRetry === true };
  if (event.type === "agent_settled") return { event: "agent_settled", aborted: event.aborted === true };
  if (event.type === "message_update" || event.type === "message_end") {
    const usage = safeUsage(event.type === "message_end" && isRecord(event.message) ? event.message.usage : event.usage);
    return usage ? { event: "usage", usage } : null;
  }
  return null;
}

export function redactDiagnostic(value, secrets = []) {
  let text = typeof value === "string" ? value : "adapter diagnostic";
  for (const secret of secrets) {
    if (typeof secret === "string" && secret) text = text.split(secret).join("[REDACTED]");
  }
  text = text.replace(/\bbearer\s+[^\s,;]+/gi, "Bearer [REDACTED]");
  text = text.replace(/(api[_-]?key|authorization)\s*[:=]\s*[^\s,;]+/gi, "$1=[REDACTED]");
  return Buffer.from(text, "utf8").subarray(0, MAX_STDERR_BYTES).toString("utf8");
}

export async function loadSdk() {
  return import(PI_PACKAGE);
}

export async function runSession(start, {
  sdk,
  apiKey,
  broker,
  send,
  sessionAbortController,
  onSession = () => {},
  monotonicSeconds = () => Number(process.hrtime.bigint()) / 1e9,
}) {
  if (typeof apiKey !== "string" || !apiKey) fail("missing_api_key");
  const remainingMs = Math.floor((start.deadline_monotonic - monotonicSeconds()) * 1000);
  if (remainingMs <= 0) fail("deadline_expired");
  if (remainingMs > MAX_RUN_SECONDS * 1000) fail("deadline_too_far");
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-sdk-"));
  let session;
  let unsubscribe = () => {};
  let deadlineTimer;
  try {
    const modelRuntime = await sdk.ModelRuntime.create({
      authPath: join(privateDir, "auth.json"),
      modelsPath: null,
      allowModelNetwork: false,
      refreshOnCreate: false,
      signal: sessionAbortController.signal,
    });
    await modelRuntime.setRuntimeApiKey(start.provider, apiKey, { signal: sessionAbortController.signal });
    const model = modelRuntime.getModel(start.provider, start.model);
    if (!model) fail("model_not_found");
    const options = createSessionOptions(
      start, sdk, broker, sessionAbortController.signal, modelRuntime, model, privateDir,
    );
    const created = await sdk.createAgentSession(options);
    session = created.session;
    onSession(session);
    send({ v: PROTOCOL_VERSION, type: "event", event: "session_started" });
    unsubscribe = session.subscribe((event) => {
      const normalized = normalizePiEvent(event);
      if (normalized) send({ v: PROTOCOL_VERSION, type: "event", ...normalized });
    });
    deadlineTimer = setTimeout(() => {
      sessionAbortController.abort(new ProtocolError("deadline_exceeded"));
      broker.rejectAll("deadline_exceeded");
      void session.abort().catch(() => {});
    }, Math.min(remainingMs, 2_147_483_647));
    await session.prompt(start.prompt);
  } catch (error) {
    if (sessionAbortController.signal.aborted) {
      send({ v: PROTOCOL_VERSION, type: "event", event: "session_error", code: "aborted" });
    } else {
      send({ v: PROTOCOL_VERSION, type: "event", event: "session_error", code: error instanceof ProtocolError ? error.code : "session_failed" });
    }
  } finally {
    clearTimeout(deadlineTimer);
    broker.rejectAll("session_closed");
    unsubscribe();
    if (session) session.dispose();
    await rm(privateDir, { recursive: true, force: true });
  }
}

function makeSender(output) {
  return (value) => {
    const encoded = Buffer.from(`${JSON.stringify(value)}\n`, "utf8");
    if (encoded.length > MAX_FRAME_BYTES) fail("output_frame_too_large");
    output.write(encoded);
  };
}

export function runAdapter({
  input = process.stdin,
  output = process.stdout,
  errorOutput = process.stderr,
  env = process.env,
  sdkLoader = loadSdk,
  monotonicSeconds,
} = {}) {
  const send = makeSender(output);
  const decoder = new JsonlDecoder();
  const sessionAbortController = new AbortController();
  let started = false;
  let sessionPromise;
  let activeSession;
  let settled = false;
  const broker = new ToolBroker(send);

  return new Promise((resolve, reject) => {
    const cleanup = () => {
      input.off("data", onData);
      input.off("end", onEnd);
      input.off("error", onInputError);
    };
    const finish = (error) => {
      if (settled) return;
      settled = true;
      cleanup();
      if (error) reject(error);
      else resolve();
    };
    const abortSession = (code) => {
      sessionAbortController.abort(new ProtocolError(code));
      broker.rejectAll(code);
      if (activeSession && typeof activeSession.abort === "function") void activeSession.abort().catch(() => {});
    };
    const protocolFailure = (error) => {
      abortSession(error instanceof ProtocolError ? error.code : "protocol_error");
      try {
        send({ v: PROTOCOL_VERSION, type: "error", code: error instanceof ProtocolError ? error.code : "protocol_error" });
      } catch {}
      finish(error);
    };
    const handle = (value) => {
      if (!started) {
        const start = validateStart(value);
        started = true;
        sessionPromise = sdkLoader().then((sdk) => runSession(start, {
          sdk,
          apiKey: env.PI_API_KEY,
          broker,
          send,
          sessionAbortController,
          onSession: (value) => { activeSession = value; },
          monotonicSeconds,
        }));
        sessionPromise.then(() => finish(), protocolFailure);
        return;
      }
      if (value.type === "tool_result") {
        broker.accept(value);
        return;
      }
      if (value.type === "cancel") {
        validateCancel(value);
        abortSession("cancelled");
        return;
      }
      fail(value.type === "start" ? "duplicate_start" : "invalid_message_type");
    };
    const onData = (chunk) => {
      try {
        for (const value of decoder.push(chunk)) handle(value);
      } catch (error) {
        protocolFailure(error);
      }
    };
    const onEnd = () => {
      try {
        decoder.finish();
      } catch (error) {
        protocolFailure(error);
        return;
      }
      abortSession("unexpected_eof");
      finish(new ProtocolError(started ? "unexpected_eof" : "eof_before_start"));
    };
    const onInputError = () => {
      abortSession("input_error");
      finish(new ProtocolError("input_error"));
    };

    try {
      validateInstalledPiVersion();
      send({
        v: PROTOCOL_VERSION,
        type: "hello",
        pi_package: PI_PACKAGE,
        pi_version: PI_VERSION,
        registry_sha256: REGISTRY.sha256,
      });
    } catch (error) {
      errorOutput.write(`${redactDiagnostic("adapter output failure", [env.PI_API_KEY])}\n`);
      finish(error);
      return;
    }
    input.on("data", onData);
    input.on("end", onEnd);
    input.on("error", onInputError);
  });
}

async function main() {
  if (process.argv.length !== 2) throw new ProtocolError("argv_not_allowed");
  await runAdapter();
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  main().catch((error) => {
    process.stderr.write(`${redactDiagnostic(error instanceof ProtocolError ? error.code : "adapter failed", [process.env.PI_API_KEY])}\n`);
    process.exitCode = 1;
  });
}
