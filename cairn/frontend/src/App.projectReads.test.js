import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { transformWithEsbuild } from "vite";
import React from "react";
import { renderToStaticMarkup } from "react-dom/server";
import * as icons from "lucide-react";

import { createTranslator, errorMessageDescriptor, resolveLocalizedMessage } from "./i18n/core.js";
import * as lifecycle from "./projectLifecycle.js";
import { findingText, findingType } from "./resultsPresentation.js";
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
  const bindings = { ...namedIcons, Zap: icons.Zap, KeyRound: icons.KeyRound, Globe: icons.Globe,
    Shield: icons.Shield, Search: icons.Search, FileText: icons.FileText, ...lifecycle, ...utils, React,
    useMemo: React.useMemo, useState: React.useState, findingText, findingType, resolveLocalizedMessage,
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

test("card and menu buttons distinguish a stale list and a running Step", async () => {
  const render = await componentRenderer("ProjectCard", "ProjectCampaignPreview");
  const card = (project, listStale = false) => render({ project, listStale });
  const completed = { id: "p", title: "Project", status: "completed" };
  for (const [html, reason] of [
    [card(completed, true), t("projects.listRefreshPending")],
  ]) {
    for (const label of ["Reopen", "Reopen project", "Delete", "Delete project"]) {
      assert.match(button(html, label), /\bdisabled\b/);
      assert.ok(button(html, label).includes(`title="${reason}"`));
    }
  }
  for (const counts of [{ working_step_count: 1 }]) {
    const html = card({ ...completed, status: "active", ...counts });
    for (const label of ["Delete", "Delete project"]) {
      assert.match(button(html, label), /\bdisabled\b/);
      assert.ok(button(html, label).includes(`title="${t("projects.deleteWorkingStep")}"`));
    }
    for (const label of ["Stop", "Stop project"]) assert.doesNotMatch(button(html, label), /\bdisabled\b/);
  }
});

test("completed workspaces load, export, and link results to Fact details", () => {
  const workspace = source("function ProjectWorkspace(", "export function GraphCanvas(");
  assert.match(workspace, /requestProjectRead\(`\/api\/projects\/\$\{projectId\}\/results`\)/);
  assert.match(workspace, /project\.status === "completed"/);
  assert.match(workspace, /<ProjectResultsPanel/);
  assert.match(workspace, /downloadFromApi\(`\/projects\/\$\{project\.id\}\/report`/);
  assert.match(workspace, /setSelected\(\{ type: "fact", id: factId \}\)/);
  assert.match(workspace, /setTab\("details"\)/);
});

test("ProjectResultsPanel renders report metrics, collapsed summaries, and typed finding cards", async () => {
  const render = await componentRenderer("ProjectResultsPanel", "ProjectWorkspace");
  const longSummary = `Summary ${"detail ".repeat(35)}`;
  const descriptions = [
    "SQL injection confirmed ",
    "Credential password exposed ",
    "XXE reaches a local file ",
    "Admin authorization bypass ",
    "Service fingerprint collected ",
    "Response behavior observed ",
  ].map((prefix) => prefix + "evidence ".repeat(35));
  const facts = descriptions.map((description, index) => ({ id: `fact-${index}`, description }));
  const html = render({
    project: { title: "sqli-admin-password" },
    results: { total_steps: 13, total_facts: 14 },
    facts,
    steps: [],
    completedGoals: [{ id: "goal-1", description: "Extract the database", completion_description: longSummary }],
    keyFindings: facts.map((fact) => ({ ...fact, fact_id: fact.id })),
    onExport: empty,
    onViewFact: empty,
  });

  assert.match(html, /sqli-admin-password/);
  assert.match(html, /<strong>13<\/strong><small>Steps<\/small>/);
  assert.match(html, /<strong>14<\/strong><small>Facts<\/small>/);
  assert.match(html, /<strong>6<\/strong><small>Key findings<\/small>/);
  assert.match(html, /results-summary-text collapsed/);
  assert.match(html, />View details</);
  assert.equal((html.match(/class="finding-card"/g) || []).length, 6);
  for (const [label, icon] of [
    ["Injection", "zap"],
    ["Credential", "key-round"],
    ["XXE/SSRF", "globe"],
    ["Privilege", "shield"],
    ["Reconnaissance", "search"],
    ["Observation", "file-text"],
  ]) {
    assert.match(html, new RegExp(`lucide-${icon}`));
    assert.ok(html.includes(label));
  }
  assert.equal((html.match(/>View Fact</g) || []).length, 6);
  assert.match(html, />Show more</);
});

test("a failed stopped timeline accepts the server's events envelope on retry", async () => {
  const gate = lifecycle.createSerialReadGate();
  let timeline, requests = 0, releaseRetry;
  const bindings = { useCallback: (callback) => callback, actorId: "a", projectId: "p",
    authController: { capture: () => ({ actorId: "a" }), isCurrent: () => true },
    workspaceViewGeneration: { current: 1 }, overviewRequestGeneration: { current: 0 }, currentProjectId: { current: "p" },
    overviewReadGate: gate, errorMessageDescriptor, setTimeline: (value) => { timeline = value; }, setCampaign: empty,
    setResults: empty,
    requestProjectRead: async (path) => {
      if (path.endsWith("/campaign") || path.endsWith("/results")) return {};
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
  const serverTimeline = { events: [] };
  releaseRetry(serverTimeline);
  await Promise.all([first, second]);
  assert.equal(requests, 2, "repeated clicks did not queue more GETs");
  assert.deepEqual(timeline, serverTimeline);
  assert.match(inspector(), /No saved timeline entries/);
  assert.doesNotMatch(inspector(), /temporary timeline failure/);
  assert.match(app, /onRetryOverview=\{retryOverview\}/);
  assert.match(app, /onClick=\{onRetryOverview\}/);
});
