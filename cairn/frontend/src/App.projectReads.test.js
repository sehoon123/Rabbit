import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { transformWithEsbuild } from "vite";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import * as icons from "lucide-react";

import { createTranslator, errorMessageDescriptor, resolveLocalizedMessage } from "./i18n/core.js";
import * as lifecycle from "./projectLifecycle.js";
import * as utils from "./utils.js";

const app = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
const t = createTranslator("en");
const empty = () => null;
function source(from, to) {
  const start = app.indexOf(from), end = app.indexOf(to, start + from.length);
  assert.ok(start >= 0 && end > start);
  return app.slice(start, end);
}
// Render the actual card/inspector JSX without mounting the router or starting its timers.
async function componentRenderer(name, next) {
  const jsx = source(`function ${name}(`, `function ${next}(`);
  const namedIcons = Object.fromEntries([...jsx.matchAll(/(?:<|\{)([A-Z]\w*)/g)]
    .map(([, name]) => [name, icons[name]]).filter(([, icon]) => icon));
  const bindings = { ...namedIcons, ...lifecycle, ...utils, React, useMemo: React.useMemo, resolveLocalizedMessage,
    useI18n: () => ({ t, formatDateTime: () => "" }), Badge: empty, MiniStat: empty, ProjectCampaignPreview: empty,
    EmptyState: ({ title, action }) => React.createElement("div", null, title, action) };
  const { code } = await transformWithEsbuild(jsx, `${name}.jsx`);
  const component = new Function(...Object.keys(bindings), `${code}\nreturn ${name};`)(...Object.values(bindings));
  return (props) => renderToStaticMarkup(React.createElement(component, props));
}

function button(markup, label) {
  const match = [...markup.matchAll(/<button\b([^>]*)>([\s\S]*?)<\/button>/g)]
    .find(([, , body]) => body.endsWith(label));
  assert.ok(match, label);
  return match[1];
}

test("card and menu buttons distinguish a stale list, real cleanup and a running Step", async () => {
  const render = await componentRenderer("ProjectCard", "ProjectCampaignPreview");
  const card = (project, listStale = false) => render({ project, listStale });
  const completed = { id: "p", title: "Project", status: "completed" };
  for (const [html, reason] of [
    [card(completed, true), t("projects.listRefreshPending")],
    [card({ ...completed, execution_cleanup_pending: true }), t("lifecycle.unsettledActionBlocked")],
  ]) {
    for (const label of ["Reopen", "Reopen project", "Delete", "Delete project"]) {
      assert.match(button(html, label), /\bdisabled\b/);
      assert.ok(button(html, label).includes(`title="${reason}"`));
    }
  }
  for (const counts of [{ working_step_count: 1 }, { working_intent_count: 1 }]) {
    const html = card({ ...completed, status: "active", ...counts });
    for (const label of ["Delete", "Delete project"]) {
      assert.match(button(html, label), /\bdisabled\b/);
      assert.ok(button(html, label).includes(`title="${t("projects.deleteWorkingStep")}"`));
    }
    for (const label of ["Stop", "Stop project"]) assert.doesNotMatch(button(html, label), /\bdisabled\b/);
  }
});

test("a settled lifecycle card offers only matching late traces from the inspector list", async () => {
  const render = await componentRenderer("ProjectLifecyclePanel", "ProjectWorkspace");
  const execution = { execution_id: "execution-1", status: "succeeded", blockers: [], trace_available: false };
  const view = { project_status: "stopped", progress_state: "stopped", can_resume: true, resume_blockers: [], executions: [execution] };
  const card = (traces, lifecycle = view) => render({ lifecycle, executionTraces: traces,
    notes: {}, approvalCommands: {}, approvingSteps: {} });
  assert.match(card([], { ...view, executions: [{ ...execution, trace_available: true }] }), /Open trace/);
  assert.match(card([{ execution_id: "other" }]), /No diagnostic trace/);
  const refreshed = card([{ execution_id: "execution-1" }]);
  assert.match(refreshed, /Open trace/);
  assert.doesNotMatch(refreshed, /No diagnostic trace/);
  assert.equal(execution.trace_available, false, "the lifecycle snapshot was not mutated");
  assert.match(app, /<ProjectLifecyclePanel\b[^>]*executionTraces=\{executionTraces\}/s);
});

test("lifecycle panel offers Conclude with evidence only for an eligible stopped execution", async () => {
  const render = await componentRenderer("ProjectLifecyclePanel", "ProjectWorkspace");
  const card = (status, retireAllowed, allowed) => render({
    lifecycle: { project_status: status, progress_state: "attention_required", resume_blockers: ["reconciliation_required"],
      executions: [{ execution_id: "execution-1", step_id: "s001", status: "expired", blockers: [], retire_allowed: retireAllowed }] },
    canRetire: () => allowed, notes: {}, executionTraces: [], approvalCommands: {}, approvingSteps: {},
  });
  const eligible = card("stopped", true, true);
  assert.doesNotMatch(button(eligible, t("lifecycle.retire")), /\bdisabled\b/);
  assert.ok(eligible.includes(t("lifecycle.retireHelp")));
  assert.ok(!eligible.includes(t("lifecycle.abandonRetry")) && !eligible.includes(t("lifecycle.approveRetry")));
  assert.match(app, /onClick=\{\(\) => onRetire\(execution\)\}/);
  assert.match(app, /onRetire=\{retireInterruptedStep\}/);
  for (const html of [card("stopped", false, true), card("stopped", undefined, true),
    card("stopped", true, false), card("active", true, true), card("completed", true, true)]) {
    assert.ok(!html.includes(t("lifecycle.retire")));
  }
});

test("a failed stopped timeline offers a gated overview retry, not an empty history", async () => {
  const gate = lifecycle.createSerialReadGate();
  let timeline, requests = 0, releaseRetry;
  const bindings = { useCallback: (callback) => callback, actorId: "a", projectId: "p",
    authController: { capture: () => ({ actorId: "a" }), isCurrent: () => true },
    workspaceViewGeneration: { current: 1 }, overviewRequestGeneration: { current: 0 }, currentProjectId: { current: "p" },
    overviewReadGate: gate, errorMessageDescriptor, setTimeline: (value) => { timeline = value; }, setCampaign: empty,
    requestProjectRead: async (path) => {
      if (path.endsWith("/campaign")) return {};
      assert.equal(path, "/api/projects/p/timeline");
      if (++requests === 1) throw new Error("temporary timeline failure");
      return new Promise((resolve) => { releaseRetry = resolve; });
    },
  };
  const reads = source("const loadOverview = useCallback", "  const load = useCallback");
  const handler = (name) => new Function(...Object.keys(bindings), `${reads}\nreturn ${name};`)(...Object.values(bindings));
  const render = await componentRenderer("Inspector", "ProjectCampaignPanel");
  const inspector = () => render({ detail: { project: { id: "p" }, facts: [], steps: [], hints: [] },
    tab: "timeline", timeline, executionTraces: [] });
  await handler("loadOverview")();
  const failed = inspector();
  assert.doesNotMatch(failed, /No saved timeline entries/);
  assert.match(failed, /temporary timeline failure/);
  button(failed, "Refresh");
  const retryOverview = handler("retryOverview");
  const first = retryOverview(), second = retryOverview();
  assert.match(inspector(), /Loading/);
  await Promise.resolve();
  assert.equal(requests, 2);
  releaseRetry([]);
  await Promise.all([first, second]);
  assert.equal(requests, 2, "repeated clicks did not queue more GETs");
  assert.match(inspector(), /No saved timeline entries/);
  assert.doesNotMatch(inspector(), /temporary timeline failure/);
  assert.match(app, /onRetryOverview=\{retryOverview\}/);
  assert.match(app, /onClick=\{onRetryOverview\}/);
});
