#!/usr/bin/env node

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export const PROTOCOL_VERSION = 1;
export const PI_PACKAGE = "@earendil-works/pi-coding-agent";
export const PI_VERSION = "1.6.0";
export const TOOL_NAMES = Object.freeze([
  "capture_local_observation", "finish_step", "publish_artifact_observation",
  "publish_observation", "read_artifact",
]);
export const MAX_FRAME_BYTES = 12 * 1024 * 1024;
export const MAX_TOTAL_INPUT_BYTES = 32 * 1024 * 1024;
export const MAX_TOTAL_OUTPUT_BYTES = 64 * 1024 * 1024;
export const MAX_OUTPUT_QUEUE_BYTES = 16 * 1024 * 1024;
export const MAX_RUN_SECONDS = 60 * 60;
export const DEFAULT_DRAIN_GRACE_MS = 1_000;
export const EXECUTABLE_ENV_ALLOWLIST = Object.freeze([
  "PI_API_KEY", "PI_SDK_PROVIDER_CONFIG_JSON",
  "PATH", "HOME", "TMPDIR", "TMP", "TEMP", "LANG", "LC_ALL", "TZ",
  "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
  "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
]);

const REGISTRY = Object.freeze(JSON.parse(readFileSync(new URL("./registry.json", import.meta.url), "utf8")));
const SUCCESS_OUTCOMES = new Set(["domain_finished", "session_ended"]);
const STOP_CATEGORIES = Object.freeze({
  stop: "stop", toolUse: "tool_use", length: "length", error: "error", aborted: "aborted",
});
const MAX_PROVIDER_CONFIG_BYTES = 64 * 1024;
const PROVIDER_APIS = new Set(["openai-completions"]);
const ALLOWED_PROVIDER_HEADERS = new Set(["x-cmd-zdr"]);
const PROVIDER_HEADER_NAME = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;
const LOOPBACK_HOSTS = new Set(["127.0.0.1", "::1", "[::1]"]);
const COMMANDCODE_PROVIDER = "rabbit-commandcode";
const COMMANDCODE_BASE_URL = "https://api.commandcode.ai/provider/v1";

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

function registrationKey(value, code) {
  if (typeof value !== "string" || !value.isWellFormed()
    || value.length < 1 || Buffer.byteLength(value, "utf8") > 256) fail(code);
  return value;
}

function canonical(value) {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (isRecord(value)) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonical(value[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

function scanJsonString(text, start) {
  let index = start + 1;
  while (index < text.length) {
    if (text[index] === "\\") index += 2;
    else if (text[index++] === "\"") return index;
  }
  fail("invalid_json");
}

// JSON.parse intentionally remains the grammar authority; this pass preserves duplicate-member strictness.
function rejectDuplicateJsonMembers(text) {
  let index = 0;
  const whitespace = () => { while (/\s/u.test(text[index] ?? "")) index += 1; };
  const value = () => {
    whitespace();
    if (text[index] === "{") {
      index += 1;
      whitespace();
      const keys = new Set();
      if (text[index] === "}") { index += 1; return; }
      for (;;) {
        whitespace();
        if (text[index] !== "\"") fail("invalid_json");
        const end = scanJsonString(text, index);
        const key = JSON.parse(text.slice(index, end));
        if (keys.has(key)) fail("duplicate_json_member");
        keys.add(key);
        index = end;
        whitespace();
        if (text[index++] !== ":") fail("invalid_json");
        value();
        whitespace();
        const delimiter = text[index++];
        if (delimiter === "}") return;
        if (delimiter !== ",") fail("invalid_json");
      }
    }
    if (text[index] === "[") {
      index += 1;
      whitespace();
      if (text[index] === "]") { index += 1; return; }
      for (;;) {
        value();
        whitespace();
        const delimiter = text[index++];
        if (delimiter === "]") return;
        if (delimiter !== ",") fail("invalid_json");
      }
    }
    if (text[index] === "\"") { index = scanJsonString(text, index); return; }
    while (index < text.length && !/[\s,}\]]/u.test(text[index])) index += 1;
  };
  value();
}

export class JsonlDecoder {
  constructor({ maxFrameBytes = MAX_FRAME_BYTES, maxTotalBytes = MAX_TOTAL_INPUT_BYTES } = {}) {
    this.maxFrameBytes = maxFrameBytes;
    this.maxTotalBytes = maxTotalBytes;
    this.totalBytes = 0;
    this.buffer = Buffer.alloc(0);
    this.decoder = new TextDecoder("utf-8", { fatal: true });
  }

  push(chunk, onFrame) {
    const bytes = Buffer.from(chunk);
    const remaining = Math.max(0, this.maxTotalBytes - this.totalBytes);
    const accepted = bytes.subarray(0, remaining);
    const overBudget = accepted.length < bytes.length;
    this.totalBytes += accepted.length;
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, accepted]) : accepted;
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
      let parsed;
      try {
        parsed = JSON.parse(text);
      } catch {
        fail("invalid_json");
      }
      rejectDuplicateJsonMembers(text);
      if (!isRecord(parsed)) fail("frame_not_object");
      frames.push(parsed);
      onFrame?.(parsed);
    }
    if (this.buffer.length > this.maxFrameBytes) fail("frame_too_large");
    if (overBudget) fail("total_input_too_large");
    return frames;
  }

  finish() {
    if (this.buffer.length) fail("partial_frame_at_eof");
  }
}

export function validateStart(value, { registry = REGISTRY } = {}) {
  exactKeys(value, [
    "v", "type", "run_id", "cwd", "provider", "model", "system_prompt", "prompt",
    "tools", "tool_registry_sha256", "budget_ms",
  ], "invalid_start_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "start") fail("expected_start");
  boundedString(value.run_id, 1, 256, "invalid_run_id");
  boundedString(value.cwd, 1, 4096, "invalid_cwd");
  boundedString(value.provider, 1, 256, "invalid_provider");
  boundedString(value.model, 1, 512, "invalid_model");
  boundedString(value.system_prompt, 1, 256 * 1024, "invalid_system_prompt");
  boundedString(value.prompt, 1, 256 * 1024, "invalid_prompt");
  if (!Number.isSafeInteger(value.budget_ms) || value.budget_ms < 1) fail("invalid_budget");
  if (value.budget_ms > MAX_RUN_SECONDS * 1000) fail("budget_too_large");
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

export function parseSdkProviderConfig(raw, start, {
  testOnlyAllowLoopback = false, apiKey,
} = {}) {
  if (raw === undefined || raw === "") {
    if (start?.provider === COMMANDCODE_PROVIDER) fail("invalid_provider_config");
    return null;
  }
  try {
    boundedString(raw, 2, MAX_PROVIDER_CONFIG_BYTES, "invalid_provider_config");
    rejectDuplicateJsonMembers(raw);
    const provider = JSON.parse(raw);
    exactKeys(provider, ["name", "baseUrl", "api", "authHeader", "headers", "models"], "invalid_provider_config");
    if (provider.name !== COMMANDCODE_PROVIDER || provider.name !== start.provider) {
      fail("invalid_provider_config");
    }
    boundedString(provider.baseUrl, 1, 2048, "invalid_provider_config");
    if (!/^[\x21-\x7e]+$/u.test(provider.baseUrl)
      || ["\\", "?", "#"].some((character) => provider.baseUrl.includes(character))) {
      fail("invalid_provider_config");
    }
    let baseUrl;
    try { baseUrl = new URL(provider.baseUrl); } catch { fail("invalid_provider_config"); }
    const testLoopback = testOnlyAllowLoopback
      && baseUrl?.protocol === "http:"
      && LOOPBACK_HOSTS.has(baseUrl.hostname.toLowerCase())
      && baseUrl.pathname === "/provider/v1"
      && provider.baseUrl === baseUrl.href;
    if (!baseUrl || baseUrl.username || baseUrl.password || baseUrl.search || baseUrl.hash
      || (provider.baseUrl !== COMMANDCODE_BASE_URL && !testLoopback)) {
      fail("invalid_provider_config");
    }
    if (!PROVIDER_APIS.has(provider.api) || provider.authHeader !== true) {
      fail("invalid_provider_config");
    }
    if (!isRecord(provider.headers) || Object.keys(provider.headers).length !== 1) {
      fail("invalid_provider_config");
    }
    const seenHeaderNames = new Set();
    for (const [name, value] of Object.entries(provider.headers)) {
      const normalizedName = name.toLowerCase();
      if (!PROVIDER_HEADER_NAME.test(name) || !ALLOWED_PROVIDER_HEADERS.has(normalizedName)
        || seenHeaderNames.has(normalizedName) || value !== "1") {
        fail("invalid_provider_config");
      }
      seenHeaderNames.add(normalizedName);
    }
    if (!Array.isArray(provider.models) || provider.models.length !== 1) fail("invalid_provider_config");
    const model = provider.models[0];
    exactKeys(model, [
      "id", "name", "reasoning", "input", "cost", "compat", "contextWindow", "maxTokens",
    ], "invalid_provider_config");
    if (model.id !== start.model || model.name !== start.model
      || !/^[A-Za-z0-9._:/-]{1,512}$/.test(model.id) || model.reasoning !== false
      || !Array.isArray(model.input) || model.input.length !== 1 || model.input[0] !== "text"
      || (typeof apiKey === "string" && apiKey.trim() && model.id.includes(apiKey.trim()))) {
      fail("invalid_provider_config");
    }
    exactKeys(model.cost, ["input", "output", "cacheRead", "cacheWrite"], "invalid_provider_config");
    if (Object.values(model.cost).some((value) => value !== 0)) fail("invalid_provider_config");
    exactKeys(model.compat, [
      "supportsStore", "supportsDeveloperRole", "supportsReasoningEffort", "maxTokensField",
    ], "invalid_provider_config");
    if (model.compat.supportsStore !== false || model.compat.supportsDeveloperRole !== false
      || model.compat.supportsReasoningEffort !== false || model.compat.maxTokensField !== "max_tokens") {
      fail("invalid_provider_config");
    }
    if (!Number.isSafeInteger(model.contextWindow) || model.contextWindow < 1
      || !Number.isSafeInteger(model.maxTokens) || model.maxTokens < 1
      || model.maxTokens > model.contextWindow) {
      fail("invalid_provider_config");
    }
    return provider;
  } catch {
    fail("invalid_provider_config");
  }
}

export function createPinnedProviderFetch(baseUrl, fetchImpl = globalThis.fetch) {
  if (typeof fetchImpl !== "function") fail("invalid_provider_config");
  let configured;
  try { configured = new URL(baseUrl); } catch { fail("invalid_provider_config"); }
  const basePath = configured.pathname.replace(/\/+$/u, "");
  const expected = new URL(configured.href);
  expected.pathname = `${basePath}/chat/completions`;
  const expectedUrl = expected.href;
  return async (input, init = {}) => {
    const rawUrl = typeof input === "string" || input instanceof URL ? input : input?.url;
    let target;
    try { target = new URL(rawUrl); } catch { fail("provider_destination_mismatch"); }
    if (target.href !== expectedUrl) fail("provider_destination_mismatch");
    const response = await fetchImpl(input, { ...init, redirect: "manual" });
    if (response.status >= 300 && response.status < 400) fail("provider_redirect");
    if (response.redirected || (response.url && response.url !== expectedUrl)) {
      fail("provider_redirect");
    }
    return response;
  };
}

export function validateCancel(value) {
  exactKeys(value, ["v", "type", "reason"], "invalid_cancel_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "cancel") fail("invalid_message_type");
  boundedString(value.reason, 1, 1024, "invalid_cancel_reason");
  return value;
}

function validateArtifact(value) {
  if (value === null) return;
  exactKeys(value, ["artifact_id", "kind", "media_type", "byte_length", "sha256", "key"], "invalid_artifact");
  if (typeof value.artifact_id !== "string" || !/^art_[0-9a-f]{32}$/.test(value.artifact_id)) {
    fail("invalid_artifact");
  }
  if (!["tool_output", "http_request", "http_response", "screenshot", "diagnostic"].includes(value.kind)) fail("invalid_artifact");
  boundedString(value.media_type, 3, 255, "invalid_artifact");
  if (!Number.isSafeInteger(value.byte_length) || value.byte_length < 0) fail("invalid_artifact");
  if (typeof value.sha256 !== "string" || !/^[0-9a-f]{64}$/.test(value.sha256)) fail("invalid_artifact");
  if (value.key !== null) registrationKey(value.key, "invalid_artifact");
}

function decodeCanonicalBase64(value, code = "invalid_content_base64") {
  boundedString(value, 0, 12 * 1024 * 1024, code);
  const decoded = Buffer.from(value, "base64");
  if (decoded.length > 8 * 1024 * 1024 || value.length % 4 !== 0 || decoded.toString("base64") !== value) fail(code);
  return decoded;
}

const MEDIA_TYPE_TOKEN = /^[A-Za-z0-9!#$&^_.+-]+$/;

export function canonicalizeMediaType(value) {
  if (typeof value !== "string" || value.length < 3 || Buffer.byteLength(value, "utf8") > 255
    || !/^[\x20-\x7e]+$/.test(value)) fail("invalid_tool_arguments");
  const parts = [];
  let start = 0;
  let quoted = false;
  let escaped = false;
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];
    if (quoted && escaped) escaped = false;
    else if (quoted && character === "\\") escaped = true;
    else if (character === "\"") quoted = !quoted;
    else if (character === ";" && !quoted) {
      parts.push(value.slice(start, index).trim());
      start = index + 1;
    }
  }
  if (quoted || escaped) fail("invalid_tool_arguments");
  parts.push(value.slice(start).trim());
  const mediaParts = parts[0]?.split("/") ?? [];
  if (mediaParts.length !== 2 || mediaParts.some((part) => !MEDIA_TYPE_TOKEN.test(part))) fail("invalid_tool_arguments");
  let normalized = mediaParts.map((part) => part.toLowerCase()).join("/");
  for (const parameter of parts.slice(1)) {
    const equals = parameter.indexOf("=");
    if (equals < 0) fail("invalid_tool_arguments");
    const name = parameter.slice(0, equals).trim();
    const parameterValue = parameter.slice(equals + 1).trim();
    if (!MEDIA_TYPE_TOKEN.test(name) || !parameterValue) fail("invalid_tool_arguments");
    if (parameterValue.startsWith("\"")) {
      if (!parameterValue.endsWith("\"") || parameterValue.length < 2) fail("invalid_tool_arguments");
      let parameterEscaped = false;
      for (const character of parameterValue.slice(1, -1)) {
        if (parameterEscaped) parameterEscaped = false;
        else if (character === "\\") parameterEscaped = true;
        else if (character === "\"") fail("invalid_tool_arguments");
      }
      if (parameterEscaped) fail("invalid_tool_arguments");
    } else if (!MEDIA_TYPE_TOKEN.test(parameterValue)) fail("invalid_tool_arguments");
    normalized += `;${name.toLowerCase()}=${parameterValue}`;
  }
  if (normalized.length > 255) fail("invalid_tool_arguments");
  return normalized;
}

function artifactMatchesPublish(artifact, args) {
  if (!isRecord(args.artifact)) fail("invalid_tool_arguments");
  const content = decodeCanonicalBase64(args.artifact.content, "invalid_tool_arguments");
  return artifact.kind === args.artifact.kind
    && artifact.media_type === canonicalizeMediaType(args.artifact.media_type)
    && artifact.byte_length === content.length
    && artifact.sha256 === createHash("sha256").update(content).digest("hex");
}

export function validateToolResult(value, pending) {
  exactKeys(value, [
    "v", "type", "request_id", "status", "diagnostic", "artifact", "fact", "step",
    "content_base64", "terminate",
  ], "invalid_tool_result_keys");
  if (value.v !== PROTOCOL_VERSION) fail("unsupported_version");
  if (value.type !== "tool_result") fail("invalid_message_type");
  if (!Number.isSafeInteger(value.request_id) || value.request_id < 1) fail("invalid_request_id");
  if (!["success", "refusal", "uncertain"].includes(value.status)) fail("invalid_tool_status");
  boundedString(value.diagnostic, 0, 16 * 1024, "invalid_diagnostic");
  validateArtifact(value.artifact);
  if (value.fact !== null) {
    exactKeys(value.fact, ["fact_id", "key"], "invalid_fact");
    boundedString(value.fact.fact_id, 1, 256, "invalid_fact");
    registrationKey(value.fact.key, "invalid_fact");
  }
  if (value.step !== null) {
    exactKeys(value.step, ["step_id", "outcome_fact_id", "key"], "invalid_step");
    boundedString(value.step.step_id, 1, 256, "invalid_step");
    boundedString(value.step.outcome_fact_id, 1, 256, "invalid_step");
    registrationKey(value.step.key, "invalid_step");
  }
  const content = value.content_base64 === null ? null : decodeCanonicalBase64(value.content_base64);
  if (typeof value.terminate !== "boolean") fail("invalid_terminate");

  const { name, argumentsValue } = typeof pending === "string"
    ? { name: pending, argumentsValue: {} }
    : pending;
  if (name === "publish_observation") {
    if (value.step !== null || content !== null || value.terminate) fail("invalid_publish_result");
    if (value.artifact !== null && value.artifact.key === null) fail("invalid_publish_result");
    if (value.artifact !== null && !artifactMatchesPublish(value.artifact, argumentsValue)) fail("publish_artifact_mismatch");
    if (value.status === "success" && (value.artifact === null || value.fact === null)) fail("invalid_publish_result");
    if (value.status !== "success" && value.fact !== null) fail("invalid_publish_result");
  } else if (name === "capture_local_observation") {
    if (value.fact !== null || value.step !== null || value.terminate) fail("invalid_capture_result");
    if (value.status === "success") {
      if (value.artifact === null || value.artifact.key === null || content === null
        || content.length > 64 * 1024) fail("invalid_capture_result");
      if (content.length !== value.artifact.byte_length
        || createHash("sha256").update(content).digest("hex") !== value.artifact.sha256) fail("invalid_capture_result");
    } else if (value.artifact !== null || content !== null) fail("invalid_capture_result");
  } else if (name === "publish_artifact_observation") {
    if (value.artifact !== null || value.step !== null || content !== null || value.terminate) fail("invalid_publish_existing_result");
    if (value.status === "success" ? value.fact === null : value.fact !== null) fail("invalid_publish_existing_result");
  } else if (name === "finish_step") {
    if (value.artifact !== null || value.fact !== null || content !== null) fail("invalid_finish_result");
    if (value.status === "success") {
      if (value.step === null || value.terminate !== true || value.step.outcome_fact_id !== argumentsValue.outcome_fact_id) {
        fail("invalid_finish_result");
      }
    } else if (value.step !== null || value.terminate) fail("invalid_finish_result");
  } else if (name === "read_artifact") {
    if (value.fact !== null || value.step !== null || value.terminate) fail("invalid_read_result");
    if (value.artifact !== null && value.artifact.key !== null) fail("invalid_read_result");
    if (value.artifact !== null && value.artifact.artifact_id !== argumentsValue.artifact_id) fail("read_artifact_mismatch");
    if (value.status === "success") {
      if (value.artifact === null || content === null) fail("invalid_read_result");
      if (content.length !== value.artifact.byte_length
        || createHash("sha256").update(content).digest("hex") !== value.artifact.sha256) fail("read_content_mismatch");
    } else if (content !== null) fail("invalid_read_result");
  } else fail("unknown_tool");
  return value;
}

function toolResultForPi(value) {
  const payload = {
    status: value.status, diagnostic: value.diagnostic, artifact: value.artifact,
    fact: value.fact, step: value.step, content_base64: value.content_base64,
  };
  return {
    content: [{ type: "text", text: JSON.stringify(payload) }],
    details: payload,
    isError: value.status !== "success",
    terminate: value.terminate,
  };
}

export function stablePiToolCallId(value) {
  boundedString(value, 1, 4096, "invalid_pi_tool_call_id");
  return `pi_${createHash("sha256").update(value).digest("hex")}`;
}

export class ToolBroker {
  constructor(send, { onDomainFinish = () => {} } = {}) {
    this.send = send;
    this.onDomainFinish = onDomainFinish;
    this.nextRequestId = 1;
    this.pending = new Map();
    this.seenPiToolCallIds = new Set();
    this.seenRequestIds = new Set();
    this.cancelledRequestIds = new Set();
    this.resolvedResults = [];
    this.closed = false;
    this.domainFinished = false;
  }

  async call(piToolCallId, name, argumentsValue, signals = []) {
    if (this.domainFinished) {
      return {
        content: [{ type: "text", text: JSON.stringify({ status: "refusal", diagnostic: "domain already finished" }) }],
        details: { status: "refusal", diagnostic: "domain already finished" },
        isError: true,
        terminate: true,
      };
    }
    if (this.closed) fail("broker_closed");
    const externalId = stablePiToolCallId(piToolCallId);
    if (!TOOL_NAMES.includes(name)) fail("unknown_tool");
    if (!isRecord(argumentsValue)) fail("invalid_tool_arguments");
    if (name === "capture_local_observation") {
      exactKeys(argumentsValue, ["resource_id"], "invalid_tool_arguments");
      if (argumentsValue.resource_id !== "task-input") fail("invalid_tool_arguments");
    }
    const retainedArguments = structuredClone(argumentsValue);
    if (this.seenPiToolCallIds.has(externalId)) fail("duplicate_pi_tool_call_id");
    this.seenPiToolCallIds.add(externalId);
    const requestId = this.nextRequestId++;
    let settle;
    const result = new Promise((resolve, reject) => { settle = { resolve, reject }; });
    void result.catch(() => {});
    const listeners = [];
    const cleanup = () => {
      for (const [signal, listener] of listeners) signal.removeEventListener("abort", listener);
    };
    const rejectPending = (code) => {
      if (!this.pending.delete(requestId)) return;
      this.cancelledRequestIds.add(requestId);
      cleanup();
      settle.reject(new ProtocolError(code));
    };
    for (const signal of signals.filter(Boolean)) {
      if (signal.aborted) {
        cleanup();
        throw new ProtocolError("tool_call_aborted");
      }
      const listener = () => rejectPending("tool_call_aborted");
      signal.addEventListener("abort", listener, { once: true });
      listeners.push([signal, listener]);
    }
    this.pending.set(requestId, { name, argumentsValue: retainedArguments, ...settle, cleanup });
    try {
      const sendPromise = Promise.resolve(this.send({
        v: PROTOCOL_VERSION, type: "tool_call", request_id: requestId,
        pi_tool_call_id: externalId, name, arguments: retainedArguments,
      }, { signals }));
      void sendPromise.catch(() => {});
      const first = await Promise.race([
        sendPromise.then(() => ({ sent: true })),
        result.then((value) => ({ value })),
      ]);
      return "value" in first ? first.value : await result;
    } catch (error) {
      if (this.pending.delete(requestId)) {
        cleanup();
        settle.reject(error);
      }
      throw error;
    }
  }

  accept(value) {
    if (!isRecord(value) || !Number.isSafeInteger(value.request_id)) fail("invalid_request_id");
    if (this.seenRequestIds.has(value.request_id)) fail("duplicate_tool_result");
    if (this.cancelledRequestIds.has(value.request_id)) {
      this.seenRequestIds.add(value.request_id);
      return false;
    }
    const pending = this.pending.get(value.request_id);
    if (!pending) fail("unknown_request_id");
    validateToolResult(value, pending);
    this.pending.delete(value.request_id);
    this.seenRequestIds.add(value.request_id);
    pending.cleanup();
    const piResult = toolResultForPi(value);
    this.resolvedResults.push(piResult);
    if (pending.name === "finish_step" && value.status === "success") {
      this.domainFinished = true;
      for (const result of this.resolvedResults) result.terminate = true;
    }
    pending.resolve(piResult);
    if (this.domainFinished && pending.name === "finish_step") this.onDomainFinish();
    return true;
  }

  rejectAll(code) {
    if (this.closed) return;
    this.closed = true;
    for (const [requestId, pending] of this.pending) {
      this.cancelledRequestIds.add(requestId);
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
  return Object.keys(output).length ? output : null;
}

export function normalizePiEvent(event) {
  if (!isRecord(event) || typeof event.type !== "string") return null;
  if (event.type === "tool_execution_start") {
    if (typeof event.toolCallId !== "string" || !TOOL_NAMES.includes(event.toolName)) return null;
    return { event: "tool_execution_start", pi_tool_call_id: stablePiToolCallId(event.toolCallId), name: event.toolName };
  }
  if (event.type === "tool_execution_end") {
    if (typeof event.toolCallId !== "string" || !TOOL_NAMES.includes(event.toolName)) return null;
    return {
      event: "tool_execution_end", pi_tool_call_id: stablePiToolCallId(event.toolCallId), name: event.toolName,
      is_error: event.isError === true,
      ...(typeof event.durationMs === "number" && Number.isFinite(event.durationMs) ? { duration_ms: event.durationMs } : {}),
    };
  }
  if (event.type === "agent_end") return { event: "agent_end", will_retry: event.willRetry === true };
  if (event.type === "agent_settled") return { event: "agent_settled", aborted: event.aborted === true };
  if (event.type === "message_end" && isRecord(event.message) && event.message.role === "assistant") {
    const stopCategory = STOP_CATEGORIES[event.message.stopReason] ?? "other";
    const usage = safeUsage(event.message.usage);
    return { event: "provider_turn", stop_category: stopCategory, ...(usage ? { usage } : {}) };
  }
  return null;
}

export async function loadSdk() {
  return import(PI_PACKAGE);
}

export function installDomainFinishHook(session, broker) {
  const previous = session.agent.finishTurn;
  const finishTurn = async (turn, signal) => {
    const previousDecision = await previous?.call(session.agent, turn, signal);
    return broker.domainFinished ? { action: "end" } : previousDecision;
  };
  session.agent.finishTurn = finishTurn;
  return () => {
    if (session.agent.finishTurn === finishTurn) session.agent.finishTurn = previous;
  };
}

export async function runSession(start, {
  sdk, apiKey, providerConfigJson, broker, send, sessionAbortController,
  onSession = () => {}, isStopped = () => false,
  testOnlyAllowLoopbackProvider = false,
}) {
  if (typeof apiKey !== "string" || !apiKey) fail("missing_api_key");
  const providerConfig = parseSdkProviderConfig(providerConfigJson, start, {
    testOnlyAllowLoopback: testOnlyAllowLoopbackProvider,
    apiKey,
  });
  const throwIfStopped = () => {
    if (isStopped() || sessionAbortController.signal.aborted) fail("session_stopped");
  };
  throwIfStopped();
  const privateDir = await mkdtemp(join(tmpdir(), "rabbit-pi-sdk-"));
  let session;
  let unsubscribe = () => {};
  let restoreFinishTurn = () => {};
  let providerFailed = false;
  try {
    throwIfStopped();
    const modelsPath = providerConfig ? join(privateDir, "models.json") : null;
    if (modelsPath) {
      await writeFile(
        modelsPath,
        JSON.stringify({ providers: { [start.provider]: providerConfig } }),
        { encoding: "utf8", mode: 0o600, flag: "wx" },
      );
    }
    const modelRuntime = await sdk.ModelRuntime.create({
      authPath: join(privateDir, "auth.json"), modelsPath,
      allowModelNetwork: false, refreshOnCreate: false, signal: sessionAbortController.signal,
    });
    if (modelRuntime.getError?.()) fail("invalid_provider_config");
    throwIfStopped();
    await modelRuntime.setRuntimeApiKey(start.provider, apiKey, { signal: sessionAbortController.signal });
    throwIfStopped();
    const model = modelRuntime.getModel(start.provider, start.model);
    if (!model || model.provider !== start.provider || model.id !== start.model) fail("model_not_found");
    const options = createSessionOptions(start, sdk, broker, sessionAbortController.signal, modelRuntime, model, privateDir);
    const created = await sdk.createAgentSession(options);
    session = created.session;
    if (providerConfig) {
      const originalStreamFunction = session.agent?.streamFunction;
      if (typeof originalStreamFunction !== "function") fail("invalid_provider_config");
      const pinnedFetch = createPinnedProviderFetch(providerConfig.baseUrl);
      session.agent.streamFunction = (requestModel, context, requestOptions = {}) => (
        originalStreamFunction(requestModel, context, { ...requestOptions, fetch: pinnedFetch })
      );
    }
    restoreFinishTurn = installDomainFinishHook(session, broker);
    onSession(session);
    throwIfStopped();
    unsubscribe = session.subscribe((event) => {
      if (event?.type === "message_end" && event.message?.role === "assistant" && event.message.stopReason === "error") {
        providerFailed = true;
      }
      let normalized;
      try { normalized = normalizePiEvent(event); } catch { normalized = null; }
      if (normalized) void send({ v: PROTOCOL_VERSION, type: "event", ...normalized }).catch(() => {});
    });
    await send({ v: PROTOCOL_VERSION, type: "event", event: "session_started" });
    throwIfStopped();
    await session.prompt(start.prompt);
    return providerFailed ? "provider_error" : broker.domainFinished ? "domain_finished" : "session_ended";
  } finally {
    try {
      try {
        unsubscribe();
      } finally {
        try {
          restoreFinishTurn();
        } finally {
          session?.dispose();
        }
      }
    } finally {
      await rm(privateDir, { recursive: true, force: true });
    }
  }
}

export class ProtocolWriter {
  constructor(output, {
    maxFrameBytes = MAX_FRAME_BYTES,
    maxTotalBytes = MAX_TOTAL_OUTPUT_BYTES,
    maxQueueBytes = MAX_OUTPUT_QUEUE_BYTES,
    onFailure = () => {},
  } = {}) {
    this.output = output;
    this.maxFrameBytes = maxFrameBytes;
    this.maxTotalBytes = maxTotalBytes;
    this.maxQueueBytes = maxQueueBytes;
    this.onFailure = onFailure;
    this.totalBytes = 0;
    this.queuedBytes = 0;
    this.failure = null;
    this.tail = Promise.resolve();
    this.closeObserved = false;
    this.onError = () => this.fail(new ProtocolError("output_error"));
    this.onClose = () => {
      this.closeObserved = true;
      this.fail(new ProtocolError("output_closed"));
    };
    output.on?.("error", this.onError);
    output.on?.("close", this.onClose);
  }

  fail(error) {
    if (this.failure) return;
    this.failure = error instanceof ProtocolError ? error : new ProtocolError("output_error");
    this.onFailure(this.failure);
  }

  send(value, { signal } = {}) {
    if (this.failure) return Promise.reject(this.failure);
    if (signal?.aborted) return Promise.reject(new ProtocolError("output_write_aborted"));
    const encoded = Buffer.from(`${JSON.stringify(value)}\n`, "utf8");
    if (encoded.length > this.maxFrameBytes) {
      const error = new ProtocolError("output_frame_too_large");
      this.fail(error);
      return Promise.reject(error);
    }
    this.totalBytes += encoded.length;
    this.queuedBytes += encoded.length;
    if (this.totalBytes > this.maxTotalBytes || this.queuedBytes > this.maxQueueBytes) {
      const error = new ProtocolError(this.totalBytes > this.maxTotalBytes ? "total_output_too_large" : "output_queue_too_large");
      this.fail(error);
      return Promise.reject(error);
    }
    const operation = this.tail.then(() => {
      if (signal?.aborted) throw new ProtocolError("output_write_aborted");
      return this.write(encoded, signal);
    });
    this.tail = operation.catch(() => {});
    return operation.finally(() => { this.queuedBytes -= encoded.length; });
  }

  write(encoded, signal) {
    if (this.failure) return Promise.reject(this.failure);
    return new Promise((resolve, reject) => {
      let settled = false;
      let writeReturned = false;
      let waitingDrain = false;
      let callbackDone = false;
      const cleanup = () => {
        this.output.off?.("drain", onDrain);
        this.output.off?.("error", onWriteError);
        this.output.off?.("close", onWriteClose);
        signal?.removeEventListener("abort", onAbort);
      };
      const done = () => {
        if (settled || !writeReturned || !callbackDone || waitingDrain) return;
        settled = true;
        cleanup();
        resolve();
      };
      const rejectWith = (code, fatal = true) => {
        if (settled) return;
        settled = true;
        cleanup();
        const error = new ProtocolError(code);
        if (fatal) this.fail(error);
        reject(error);
      };
      const onDrain = () => { waitingDrain = false; done(); };
      const onWriteError = () => rejectWith("output_error");
      const onWriteClose = () => rejectWith("output_closed");
      const onAbort = () => rejectWith("output_write_aborted", false);
      this.output.once?.("error", onWriteError);
      this.output.once?.("close", onWriteClose);
      signal?.addEventListener("abort", onAbort, { once: true });
      if (signal?.aborted) { onAbort(); return; }
      try {
        waitingDrain = this.output.write(encoded, (error) => {
          if (error) { rejectWith("output_error"); return; }
          callbackDone = true;
          done();
        }) === false;
        writeReturned = true;
        if (waitingDrain && !settled) this.output.once?.("drain", onDrain);
        else done();
      } catch {
        rejectWith("output_error");
      }
    });
  }

  async flush() {
    await this.tail;
    if (this.failure) throw this.failure;
  }

  async destroy(error = new ProtocolError("output_drain_timeout"), graceMs = DEFAULT_DRAIN_GRACE_MS) {
    this.fail(error);
    const canObserveClose = typeof this.output.once === "function";
    let timer;
    await new Promise((resolve) => {
      let done = false;
      const finish = () => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        this.output.off?.("close", finish);
        resolve();
      };
      if (canObserveClose && !this.closeObserved) this.output.once("close", finish);
      try {
        if (typeof this.output.destroy === "function") this.output.destroy();
        else this.output.end?.();
      } catch {
        this.fail(new ProtocolError("output_error"));
        finish();
        return;
      }
      if (!canObserveClose || this.closeObserved) finish();
      else timer = setTimeout(finish, graceMs);
    });
  }

  dispose() {
    this.output.off?.("error", this.onError);
    this.output.off?.("close", this.onClose);
  }
}

export function runAdapter({
  input = process.stdin,
  output = process.stdout,
  env = process.env,
  sdkLoader = loadSdk,
  writerOptions = {},
  drainGraceMs = DEFAULT_DRAIN_GRACE_MS,
  testOnlyAllowLoopbackProvider = false,
} = {}) {
  const decoder = new JsonlDecoder();
  const sessionAbortController = new AbortController();
  let started = false;
  let stopped = false;
  let stopOutcome;
  let stopError;
  let sessionPromise;
  let activeSession;
  let abortPromise = Promise.resolve();
  let deadlineTimer;
  let acceptingWrites = true;
  let settled = false;
  let resolveCompletion;
  let rejectCompletion;
  const completion = new Promise((resolve, reject) => { resolveCompletion = resolve; rejectCompletion = reject; });
  let writer;
  let broker;

  const cleanupInput = () => {
    input.off("data", onData);
    input.off("end", onEnd);
    input.off("error", onInputError);
    input.pause?.();
  };
  const beforeDrainDeadline = async (promise, deadline, timeoutCode) => {
    const remaining = Math.max(0, deadline - Date.now());
    let timer;
    try {
      return await Promise.race([
        promise,
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new ProtocolError(timeoutCode)), remaining);
        }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  };
  const settle = async () => {
    let terminalDelivered = false;
    let settlementError;
    try {
      const teardownDeadline = Date.now() + drainGraceMs;
      try {
        await beforeDrainDeadline(Promise.allSettled([
          ...[sessionPromise, abortPromise].filter(Boolean),
          writer.flush(),
        ]), teardownDeadline, "teardown_timeout");
      } catch (error) {
        if (writer.failure) throw writer.failure;
        if (!(error instanceof ProtocolError) || error.code !== "teardown_timeout") throw error;
      }
      if (writer.failure) throw writer.failure;

      const terminalDeadline = Date.now() + drainGraceMs;
      if (stopError instanceof ProtocolError && stopOutcome === "protocol_error") {
        await beforeDrainDeadline(
          writer.send({ v: PROTOCOL_VERSION, type: "error", code: stopError.code }),
          terminalDeadline,
          "output_drain_timeout",
        );
      }
      await beforeDrainDeadline(writer.send({
        v: PROTOCOL_VERSION, type: "terminal", outcome: stopOutcome,
        exit_code: SUCCESS_OUTCOMES.has(stopOutcome) ? 0 : 1,
      }), terminalDeadline, "output_drain_timeout");
      await beforeDrainDeadline(writer.flush(), terminalDeadline, "output_drain_timeout");
      terminalDelivered = true;
    } catch (error) {
      settlementError = error instanceof ProtocolError ? error : new ProtocolError("output_error");
      await writer.destroy(settlementError, drainGraceMs);
    } finally {
      clearTimeout(deadlineTimer);
      writer.dispose();
    }
    if (settled) return;
    settled = true;
    if (SUCCESS_OUTCOMES.has(stopOutcome) && terminalDelivered) resolveCompletion();
    else rejectCompletion(settlementError ?? stopError ?? new ProtocolError(stopOutcome));
  };
  const stop = (outcome, error = new ProtocolError(outcome)) => {
    if (stopped) return false;
    stopped = true;
    acceptingWrites = false;
    stopOutcome = outcome;
    stopError = error;
    cleanupInput();
    clearTimeout(deadlineTimer);
    const graceful = SUCCESS_OUTCOMES.has(outcome);
    if (!graceful && !sessionAbortController.signal.aborted) sessionAbortController.abort(error);
    broker?.rejectAll(outcome);
    if (!graceful && activeSession && typeof activeSession.abort === "function") {
      abortPromise = Promise.resolve().then(() => activeSession.abort()).catch(() => {});
    }
    void settle();
    return true;
  };
  writer = new ProtocolWriter(output, { ...writerOptions, onFailure: (error) => stop("output_error", error) });
  const send = (value, { signals = [] } = {}) => {
    if (!acceptingWrites) return Promise.reject(new ProtocolError("output_write_aborted"));
    const activeSignals = [sessionAbortController.signal, ...signals].filter(Boolean);
    const signal = activeSignals.length === 1 ? activeSignals[0] : AbortSignal.any(activeSignals);
    return writer.send(value, { signal });
  };
  broker = new ToolBroker(send);

  const handle = (value) => {
    if (!started) {
      const start = validateStart(value);
      started = true;
      deadlineTimer = setTimeout(() => stop("deadline_exceeded"), start.budget_ms);
      sessionPromise = Promise.resolve()
        .then(() => sdkLoader())
        .then((sdk) => runSession(start, {
          sdk, apiKey: env.PI_API_KEY,
          providerConfigJson: env.PI_SDK_PROVIDER_CONFIG_JSON,
          broker, send, sessionAbortController, testOnlyAllowLoopbackProvider,
          onSession: (value) => { activeSession = value; }, isStopped: () => stopped,
        }));
      sessionPromise.then(
        (outcome) => stop(outcome),
        (error) => {
          if (!stopped) stop(error instanceof ProtocolError ? error.code : "session_failed", error);
        },
      );
      return;
    }
    if (value.type === "tool_result") {
      broker.accept(value);
      return;
    }
    if (value.type === "cancel") {
      validateCancel(value);
      stop("cancelled");
      return;
    }
    fail(value.type === "start" ? "duplicate_start" : "invalid_message_type");
  };
  function onData(chunk) {
    try {
      decoder.push(chunk, handle);
    } catch (error) {
      stop("protocol_error", error instanceof ProtocolError ? error : new ProtocolError("protocol_error"));
    }
  }
  function onEnd() {
    try { decoder.finish(); } catch (error) {
      stop("protocol_error", error);
      return;
    }
    stop(started ? "unexpected_eof" : "eof_before_start");
  }
  function onInputError() { stop("input_error"); }

  try {
    validateInstalledPiVersion();
    void send({
      v: PROTOCOL_VERSION, type: "hello", pi_package: PI_PACKAGE,
      pi_version: PI_VERSION, registry_sha256: REGISTRY.sha256,
    }).catch(() => {});
  } catch (error) {
    stop("startup_error", error);
    return completion;
  }
  if (!stopped) {
    input.on("data", onData);
    input.on("end", onEnd);
    input.on("error", onInputError);
  }
  return completion;
}

export function isolateExecutable({ env = process.env, stdout = process.stdout, stderr = process.stderr } = {}) {
  const rawStdoutWrite = stdout.write.bind(stdout);
  const protocolOutput = {
    write: rawStdoutWrite,
    on: stdout.on.bind(stdout), once: stdout.once.bind(stdout), off: stdout.off.bind(stdout),
    ...(typeof stdout.destroy === "function" ? { destroy: stdout.destroy.bind(stdout) } : {}),
  };
  for (const key of Object.keys(env)) {
    if (!EXECUTABLE_ENV_ALLOWLIST.includes(key)) delete env[key];
  }
  const suppress = (_chunk, encoding, callback) => {
    if (typeof encoding === "function") encoding();
    else if (typeof callback === "function") callback();
    return true;
  };
  stdout.write = suppress;
  stderr.write = suppress;
  for (const method of Object.keys(console)) {
    if (typeof console[method] === "function") console[method] = () => {};
  }
  return protocolOutput;
}

async function main() {
  if (process.argv.length !== 2) throw new ProtocolError("argv_not_allowed");
  const output = isolateExecutable();
  await runAdapter({ output });
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  main().then(() => process.exit(0), () => process.exit(1));
}
