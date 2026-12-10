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
    execution_kind: "future-kind",
    status: "future-status",
    redaction: "credentials_removed",
    phases: [{
      phase: "future-phase",
      returncode: 0,
      cancel_reason: "원문\n第二行",
      tools: [{
        name: "bash",
        call_id: "call-raw",
        arguments: { url: "https://example.test/?q={literal}", input: "원문\n第二行" },
        result: { raw: "[redacted]\n第二行" },
      }],
    }],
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
  const start = appSource.indexOf("function ProjectWorkspace(");
  const workspaceSource = appSource.slice(start, appSource.indexOf("export function GraphCanvas(", start));
  const projectLoadSource = workspaceSource.slice(
    workspaceSource.indexOf("const load = useCallback"),
    workspaceSource.indexOf("const loadExecutionTraces = useCallback"),
  );

  assert.doesNotMatch(projectLoadSource, /execution-traces|loadExecutionTraces\(/);
  assert.match(projectLoadSource, /if \(refreshOverview\) void loadOverview\(\);/);
  assert.match(
    workspaceSource,
    /load\(\{ finishLoading: true \}\);\s*loadExecutionTraces\(\);/,
  );
  assert.match(
    workspaceSource,
    /currentStatus !== "stopped"\s*\|\| \(previousStatus !== "active" && previousStatus !== null\)/,
  );
});


test("workspace trace-list reads share a per-page serial gate", () => {
  const traceLoad = appSource.slice(
    appSource.indexOf("const loadExecutionTraces = useCallback"),
    appSource.indexOf("  useEffect", appSource.indexOf("const loadExecutionTraces = useCallback")),
  );
  assert.match(appSource, /const \[executionTraceReadGate\] = useState\(createSerialReadGate\);/);
  assert.match(traceLoad, /return executionTraceReadGate\.run\(async \(\) => \{\s*if \(!isCurrentView\(\)\) return;\s*try \{\s*const traces = await requestProjectRead\(`\/projects\/\$\{requestedProjectId\}\/execution-traces`\);/);
});


test("trace list and document errors are deferred and raw trace evidence stays outside translation", () => {
  const start = appSource.indexOf("function ExecutionTraceHistory(");
  const history = appSource.slice(start, appSource.indexOf("function Inspector(", start));
  assert.match(appSource, /\bsetExecutionTraceError\(\s*traceLoadErrorDescriptor\(error, "trace\.listLoadFailed"\)/);
  assert.match(history, /\btraceLoadErrorDescriptor\(error, "trace\.documentLoadFailed"\)/);
  assert.match(history, /\bresolveLocalizedMessage\(loadError, t\)/);
  assert.match(history, /\bresolveLocalizedMessage\(errors\[trace\.execution_id\], t\)/);
  assert.doesNotMatch(history, /\bt\(\s*(?:"[^"]*"\s*,[^)]*?\b)?(?:trace|document|phase|tool)\./);
  for (const [field, fallback] of [["trace.execution_id", ""], ["trace.worker", ""], ["document.redaction", ""],
    ["document.summary.tool_count", '\\s*\\?\\?\\s*t\\("common\\.notCollected"\\)'],
    ["document.summary.parse_errors", '\\s*\\?\\?\\s*t\\("common\\.notCollected"\\)'],
    ["phase.returncode", '\\s*\\?\\?\\s*"—"'], ["phase.cancel_reason", ""], ["tool.name", ""], ["tool.call_id", ""]]) {
    assert.match(history, new RegExp(`\\{\\s*${field.replaceAll(".", "\\.")}${fallback}\\s*\\}`), field);
  }
});


test("project, Step, and Fact inspectors expose persisted diagnostic traces", () => {
  assert.match(appSource, /requestProjectRead\(`\/projects\/\$\{requestedProjectId\}\/execution-traces`\)/);
  assert.match(appSource, /requestProjectRead\(`\/projects\/\$\{projectId\}\/executions\/\$\{executionId\}\/trace`\)/);
  assert.match(appSource, /return apiRequest\(path, \{ timeoutMs: STATUS_READ_TIMEOUT_MS \}\);/);
  assert.match(appSource, /trace\.step_id === step\.id/);
  assert.match(appSource, /trace\.execution_id === fact\.producer_execution_id/);
  assert.match(appSource, /\bt\(\s*"trace\.toolHistory"\s*\)/);
  assert.match(appSource, /\bt\(\s*"trace\.warning"\s*\)/);
  assert.match(appSource, /traceValueText\(tool\.arguments\)/);
  assert.match(appSource, /traceValueText\(tool\.result\)/);
  assert.match(
    appSource,
    /startSerialRefresh\(\(\) => Promise\.all\(\[loadExecutionTraces\(\), loadOverview\(\)\]\)/,
  );
  assert.match(appSource, /startBoundedTraceRefresh\(loadExecutionTraces\)/);
  assert.match(styleSource, /\.execution-tool-item pre\s*\{[^}]*white-space:\s*pre-wrap;[^}]*overflow-wrap:\s*anywhere;/s);
});
