import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import {
  buildWorkerSessionRows,
  formatSessionBytes,
  formatSessionClock,
  formatSessionDuration,
  formatToolArguments,
  isSessionActive,
  progressDelta,
  sessionEndpointUrl,
  sessionPhaseView,
  sessionRawJsonlUrl,
} from "./workerSessionUi.js";

const fixtureUrl = new URL("../../tests/fixtures/worker_session.jsonl", import.meta.url);
const records = readFileSync(fixtureUrl, "utf8")
  .trim()
  .split("\n")
  .map((line) => JSON.parse(line));

function fixtureApiEvents() {
  const events = [];
  records.forEach((record, lineIndex) => {
    if (record.type !== "message") return;
    const message = record.message;
    message.content.forEach((item, contentIndex) => {
      const id = `${lineIndex + 1}:${contentIndex}`;
      if (item.type === "thinking") {
        events.push({ id, kind: "thinking", timestamp: record.timestamp, text: item.thinking });
      } else if (item.type === "toolCall") {
        events.push({
          id,
          kind: "tool_call",
          timestamp: record.timestamp,
          toolName: item.name,
          toolCallId: item.id,
          command: item.arguments.command,
        });
      } else if (message.role === "toolResult" && item.type === "text") {
        events.push({
          id,
          kind: "tool_result",
          timestamp: record.timestamp,
          toolName: message.toolName,
          toolCallId: message.toolCallId,
          durationMs: message.durationMs,
          tail: item.text.trim(),
        });
      }
    });
  });
  return events;
}

test("real Pi JSONL fixture exposes thinking, toolCall arguments, and result metadata", () => {
  const assistant = records.find((record) => record.message?.role === "assistant");
  const result = records.find((record) => record.message?.role === "toolResult");
  const thinking = assistant.message.content.find((item) => item.type === "thinking");
  const call = assistant.message.content.find((item) => item.type === "toolCall");

  assert.equal(thinking.thinking, "I should check the log.");
  assert.equal(call.arguments.command, "sleep 43; tail -1 log");
  assert.equal(result.message.toolName, "bash");
  assert.equal(result.message.toolCallId, "call-1");
  assert.equal(result.message.isError, false);
  assert.equal(result.message.durationMs, 43000);
  assert.equal(result.timestamp, "2026-12-10T12:00:46Z");
});

test("timeline view model pairs a tool call and result by toolCallId", () => {
  const rows = buildWorkerSessionRows(fixtureApiEvents());
  const pair = rows.find((row) => row.kind === "tool_pair");

  assert.equal(rows.filter((row) => row.kind === "tool_pair").length, 1);
  assert.equal(pair.call.toolName, "bash");
  assert.equal(pair.command, "sleep 43; tail -1 log");
  assert.equal(pair.result.durationMs, 43000);
  assert.equal(pair.latestTimestamp, "2026-12-10T12:00:46Z");
  assert.equal(rows.some((row) => row.kind === "thinking"), true);
});

test("timeline view model collapses consecutive repeated polls", () => {
  const call = fixtureApiEvents().find((event) => event.kind === "tool_call");
  const repeated = [
    call,
    { ...call, id: "6:0", toolCallId: "call-2", timestamp: "2026-12-10T12:01:00Z" },
    { ...call, id: "7:0", toolCallId: "call-3", timestamp: "2026-12-10T12:02:00Z" },
  ];

  const rows = buildWorkerSessionRows(repeated);

  assert.equal(rows.length, 1);
  assert.equal(rows[0].count, 3);
  assert.equal(rows[0].latestTimestamp, "2026-12-10T12:02:00Z");
});

test("phase, time, and progress helpers describe fixture snapshots", () => {
  assert.deepEqual(sessionPhaseView({ phase: "tool_running" }), { label: "RUNNING", tone: "running" });
  assert.deepEqual(sessionPhaseView({ phase: "thinking", stalled: true }), { label: "STALLED", tone: "stalled" });
  assert.equal(formatSessionDuration(1520), "25m 20s");
  assert.notEqual(formatSessionClock("2026-12-10T12:00:46Z"), "--:--:--");
  assert.deepEqual(progressDelta({ done: 100, total: 1000 }, { done: 140, total: 1000 }), {
    status: "advancing",
    delta: 40,
  });
  assert.deepEqual(progressDelta({ done: 900, total: 1000 }, { done: 20, total: 2000 }), {
    status: "reset",
    delta: -880,
  });
});

test("execution-scoped session helpers handle Decide/Execute URLs, terminal phases, and verbatim args", () => {
  assert.equal(
    sessionEndpointUrl({ projectId: "proj_016", executionId: "exec-1", workerName: "w1", limit: 500 }),
    "/api/projects/proj_016/executions/exec-1/session?limit=500",
  );
  assert.equal(
    sessionEndpointUrl({ projectId: "proj_016", workerName: "w1", stepId: "s005", executionKind: "execute", limit: 500 }),
    "/api/workers/w1/session?limit=500&project_id=proj_016&step_id=s005&kind=execute",
  );
  assert.equal(
    sessionRawJsonlUrl({ projectId: "proj_016", executionId: "exec-1", download: false }),
    "/api/projects/proj_016/executions/exec-1/session.jsonl",
  );
  assert.equal(
    sessionRawJsonlUrl({ projectId: "proj_016", executionId: "exec-1", download: true }),
    "/api/projects/proj_016/executions/exec-1/session.jsonl?download=1",
  );
  assert.equal(sessionRawJsonlUrl({ projectId: "proj_016", executionId: null }), null);

  assert.equal(isSessionActive({ is_active: true }, "succeeded"), true);
  assert.equal(isSessionActive({ is_active: false }, "running"), false);
  assert.equal(isSessionActive(null, "succeeded"), false);
  assert.equal(isSessionActive(null, "running"), true);

  assert.deepEqual(sessionPhaseView({ phase: "starting" }), { label: "STARTING", tone: "thinking" });
  assert.deepEqual(sessionPhaseView({ phase: "completed" }), { label: "COMPLETED", tone: "idle" });
  assert.deepEqual(sessionPhaseView({ phase: "failed" }), { label: "FAILED", tone: "error" });
  assert.deepEqual(sessionPhaseView({ phase: "cancelled" }), { label: "CANCELLED", tone: "muted" });

  assert.equal(formatSessionBytes(512), "512 B");
  assert.equal(formatSessionBytes(2048), "2.0 KB");
  assert.equal(formatToolArguments({ command: "id && whoami" }), "id && whoami");
  assert.match(formatToolArguments({ path: "/etc/passwd", offset: 1 }), /"path": "\/etc\/passwd"/);
});
