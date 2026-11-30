import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { apiRequest } from "./api.js";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
const styleSource = readFileSync(new URL("./styles.css", import.meta.url), "utf8");


test("apiRequest parses vendor execution-trace JSON without translating raw values", async () => {
  const originalFetch = globalThis.fetch;
  const payload = {
    execution_id: "00000000-0000-4000-8000-000000000001",
    phases: [{ phase: "execute", tools: [{ name: "bash", result: { raw: "원문" } }] }],
  };
  globalThis.fetch = async () => new Response(JSON.stringify(payload), {
    status: 200,
    headers: { "Content-Type": "application/vnd.rabbit.execution-trace+json" },
  });
  try {
    assert.deepEqual(await apiRequest("/trace"), payload);
  } finally {
    globalThis.fetch = originalFetch;
  }
});


test("project state is not blocked by diagnostics and stopped initial loads retry traces", () => {
  const workspaceSource = appSource.slice(
    appSource.indexOf("function ProjectWorkspace("),
    appSource.indexOf("const project = detail?.project;"),
  );
  const projectLoadSource = workspaceSource.slice(
    workspaceSource.indexOf("const load = useCallback"),
    workspaceSource.indexOf("const loadExecutionTraces = useCallback"),
  );

  assert.doesNotMatch(projectLoadSource, /execution-traces/);
  assert.match(
    workspaceSource,
    /load\(\{ finishLoading: true, preserveLifecycle: false \}\);\s*loadExecutionTraces\(\);/,
  );
  assert.match(
    workspaceSource,
    /currentStatus !== "stopped"\s*\|\| \(previousStatus !== "active" && previousStatus !== null\)/,
  );
});


test("project, Step, and Fact inspectors expose persisted diagnostic traces", () => {
  assert.match(appSource, /apiRequest\(`\/projects\/\$\{requestedProjectId\}\/execution-traces`\)/);
  assert.match(appSource, /`\/projects\/\$\{projectId\}\/executions\/\$\{executionId\}\/trace`/);
  assert.match(appSource, /trace\.step_id === step\.id/);
  assert.match(appSource, /trace\.execution_id === fact\.producer_execution_id/);
  assert.match(appSource, /실제 도구 실행 기록/);
  assert.match(appSource, /Fact, Finding, 예약 또는 보고 권한을 부여하지 않습니다/);
  assert.match(appSource, /traceValueText\(tool\.arguments\)/);
  assert.match(appSource, /traceValueText\(tool\.result\)/);
  assert.match(
    appSource,
    /Promise\.all\(\[loadExecutionTraces\(\), load\(\)\]\)/,
  );
  assert.match(appSource, /startBoundedTraceRefresh\(refreshStoppedDiagnostics\)/);
  assert.match(styleSource, /\.execution-tool-item pre\s*\{[^}]*white-space:\s*pre-wrap;[^}]*overflow-wrap:\s*anywhere;/s);
});
