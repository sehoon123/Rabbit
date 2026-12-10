import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
const stylesSource = readFileSync(new URL("./styles.css", import.meta.url), "utf8");

function sourceBetween(start, end) {
  const startIndex = appSource.indexOf(start);
  const endIndex = appSource.indexOf(end, startIndex);
  assert.notEqual(startIndex, -1, `missing ${start}`);
  assert.notEqual(endIndex, -1, `missing ${end}`);
  return appSource.slice(startIndex, endIndex);
}

test("worker cards open the Pi session modal", () => {
  const workersPage = sourceBetween("function WorkersPage", "function WorkerSessionModal");
  assert.match(workersPage, /onClick=\{\(\) => setSelectedWorker\(worker\.name\)\}/);
  assert.match(workersPage, /<WorkerSessionModal/);
  assert.match(workersPage, /workerName=\{selectedWorker\}/);
});

test("project graph and inspector open sessions for active workers", () => {
  const workspace = sourceBetween("function ProjectWorkspace", "export function GraphCanvas");
  const graph = sourceBetween("export function GraphCanvas", "function InspectorListItem");
  const inspector = sourceBetween("function Inspector(", "function FactEvidenceLinks");

  assert.match(workspace, /project\.decide\?\.worker/);
  assert.match(workspace, /workspace\.decideInProgress/);
  assert.match(workspace, /<WorkerSessionModal/);
  assert.match(workspace, /workerName=\{sessionViewer\.worker\}/);
  assert.match(inspector, /step\.worker &&/);
  assert.match(inspector, /inspector\.liveSession/);
  assert.match(inspector, /onViewWorkerSession\(step\.worker, step\.id\)/);
  assert.match(graph, /node\.node-active-worker/);
  assert.match(graph, /toggleClass\("worker-pulse"\)/);
  assert.match(stylesSource, /\.decide-progress-badge\s*\{/);
  assert.match(stylesSource, /\.live-session-btn\s*\{/);
});

test("worker session modal fetches immediately and every five seconds", () => {
  const modal = sourceBetween("function WorkerSessionModal", "function WorkerOverviewCard");
  assert.match(modal, /\/api\/workers\/\$\{encodeURIComponent\(workerName\)\}\/session/);
  assert.match(modal, /loadSession\(\);/);
  assert.match(modal, /window\.setInterval\(loadSession, 5000\)/);
  assert.match(modal, /window\.clearInterval\(timer\)/);
});

test("worker session timeline renders model text, tool calls, and tool results", () => {
  const modal = sourceBetween("function WorkerSessionModal", "function WorkerOverviewCard");
  for (const eventType of ["text", "toolUse", "toolResult"]) {
    assert.ok(modal.includes(`event.type === "${eventType}"`), `missing ${eventType} event rendering`);
  }
  assert.match(stylesSource, /\.worker-session-modal\s*\{/);
  assert.match(stylesSource, /\.session-events\s*\{/);
  assert.match(stylesSource, /\.session-event \.event-result pre\s*\{/);
});
