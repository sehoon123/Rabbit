import test from "node:test";
import assert from "node:assert/strict";
import {
  DEFAULT_GRAPH_VIEW_MODE,
  GRAPH_VIEW_MODES,
  buildFactGraph,
  computeGraphView,
  findCollapsedAncestors,
  fitFactGraph,
  indexFindingsByFact,
  normalizeGraphViewMode,
  searchGraphElements,
} from "./graphModel.js";
import { createTranslator } from "./i18n/core.js";

const fixture = () => ({
  facts: [
    { id: "origin", description: "起点", kind: "observation" },
    { id: "f001", description: "s001 初始信息收集完成：目标与应用版本已经确认", kind: "negative_result", test_result: "not_observed" },
  ],
  goals: [{ id: "g001", description: "验证目标并记录完整结果", status: "completed", from: ["f001"] }],
  steps: [
    { id: "s001", description: "对目标进行信息收集", from: ["origin"], to: "f001", goal_id: "g001" },
    { id: "s002", description: "对目标主机进行全面测试这是一段没有空格的很长中文说明", from: ["f001"], goal_id: "g001" },
  ],
  findings: [{ id: "finding001", fact_id: "f001" }],
});

test("completed steps are fact-to-fact edges with their own selectable identity", () => {
  const elements = buildFactGraph(fixture());
  assert.ok(!elements.some(el => el.data.id === "s001"));
  assert.deepEqual(elements.find(el => el.data.id === "step:s001:origin").data, {
    id: "step:s001:origin", source: "origin", target: "f001", stepId: "s001", label: "对目标进行信息收集", status: "concluded",
  });
  assert.ok(!elements.some(el => el.data.id === "finding001"));
});

test("open steps remain selectable compact placeholders, not overflowing text boxes", () => {
  const data = fixture();
  for (const [fields, type] of [[{}, "unclaimed"], [{ worker: "test" }, "in_progress"], [{ abandoned: true }, "step_abandoned"], [{ outcome: "failed", concluded_at: "2026-01-01T00:00:00Z" }, "step_failed"]]) {
    Object.assign(data.steps[1], { worker: null, abandoned: false, outcome: null, concluded_at: null }, fields);
    const node = buildFactGraph(data).find(el => el.data.id === "s002");
    assert.equal(node.data.nodeType, type);
    assert.equal(node.data.label, "?");
    assert.equal(node.data.description, data.steps[1].description);
    assert.equal(node.data.width, 24);
    assert.equal(node.data.worker, fields.worker || null);
    assert.equal(node.classes, fields.worker ? "node-active-worker" : "");
  }
});

test("CJK labels use explicit short lines and keep goal completion status", () => {
  const elements = buildFactGraph(fixture());
  const fact = elements.find(el => el.data.id === "f001");
  assert.ok(fact.data.label.includes("\n"));
  assert.ok(fact.data.label.split("\n").every(line => Array.from(line).length <= 20));
  assert.equal(elements.find(el => el.data.id === "g001").data.status, "completed");
});

test("fact nodes preserve kind and test-result semantics for distinct rendering", () => {
  const fact = buildFactGraph(fixture()).find(el => el.data.id === "f001");
  assert.equal(fact.data.kind, "negative_result");
  assert.equal(fact.data.testResult, "not_observed");
});

test("graph labels use the injected runtime translator", () => {
  const ko = buildFactGraph(fixture(), createTranslator("ko-KR"));
  const en = buildFactGraph(fixture(), createTranslator("en"));
  assert.equal(ko.find(el => el.data.id === "origin").data.label, "시작점");
  assert.equal(en.find(el => el.data.id === "origin").data.label, "Origin");
  assert.equal(ko.find(el => el.data.id === "goal-origin:g001").data.label, "목표");
  assert.equal(en.find(el => el.data.id === "goal-origin:g001").data.label, "Goal");
});

test("the projection never mutates facts, steps, goals or findings", () => {
  const data = fixture();
  const before = structuredClone(data);
  buildFactGraph(data);
  assert.deepEqual(data, before);
});

test("missing references cannot produce dangling graph edges", () => {
  const data = fixture();
  data.steps[0].from.push("missing");
  data.goals[0].from.push("missing");
  const elements = buildFactGraph(data);
  const ids = new Set(elements.filter(el => !el.data.source).map(el => el.data.id));
  assert.ok(elements.filter(el => el.data.source).every(el => ids.has(el.data.source) && ids.has(el.data.target)));
});

test("automatic fitting caps enlargement but keeps a large graph zoomed out", () => {
  for (const initialZoom of [0.4, 2.7]) {
    let zoom = initialZoom;
    let centered = false;
    const cy = { elements: () => [1], width: () => 900, height: () => 600, fit: () => {}, zoom: value => value === undefined ? zoom : (zoom = value), center: () => { centered = true; } };
    fitFactGraph(cy);
    assert.equal(zoom, Math.min(1, initialZoom));
    assert.equal(centered, initialZoom > 1);
  }
});

test("fact nodes preserve source_fact_ids and abandoned/failed steps drop node-active-worker", () => {
  const data = fixture();
  data.facts[1].source_fact_ids = ["origin"];
  data.steps[1].worker = "worker-a";
  data.steps[1].abandoned = true;
  const elements = buildFactGraph(data);
  const factNode = elements.find(el => el.data.id === "f001");
  const stepNode = elements.find(el => el.data.id === "s002");
  const stepEdge = elements.find(el => el.data.id === "step:s002:f001");
  assert.deepEqual(factNode.data.sourceIds, ["origin"]);
  assert.equal(stepNode.classes, "");
  assert.equal(stepEdge.data.status, "abandoned");
});

test("retry-capped unclaimed steps render as step_failed instead of stuck unclaimed", () => {
  const data = fixture();
  data.steps[1].priority = 1;
  data.steps[1].failure_count = 3;
  data.steps[1].failure_reason = "timeout";
  const elements = buildFactGraph(data);
  const stepNode = elements.find(el => el.data.id === "s002");
  const stepEdge = elements.find(el => el.data.id === "step:s002:f001");
  assert.equal(stepNode.data.nodeType, "step_failed");
  assert.equal(stepNode.data.label, "↑1");
  assert.equal(stepNode.data.failureCount, 3);
  assert.equal(stepNode.data.failureReason, "timeout");
  assert.equal(stepNode.classes, "");
  assert.equal(stepEdge.data.status, "failed");
});

const complexFixture = () => ({
  facts: [
    { id: "origin", description: "Target host 10.10.10.10", kind: "observation" },
    { id: "f001", description: "Port 80 GeoNetwork found", kind: "observation", test_result: "supported" },
    { id: "f002", description: "SSH password spray failed", kind: "negative_result", test_result: "not_observed" },
    { id: "f003", description: "GeoNetwork XSLT RCE confirmed", kind: "observation", test_result: "supported" },
    { id: "f004", description: "Internal service inconclusive probe", kind: "observation", test_result: "inconclusive" },
    { id: "f005", description: "ADCS policy file writable", kind: "observation", test_result: "inconclusive" },
  ],
  goals: [
    { id: "g001", description: "Obtain domain admin access", status: "active", from: [] },
  ],
  steps: [
    { id: "s001", description: "Initial port scan", from: ["origin"], to: "f001", goal_id: "g001" },
    { id: "s002", description: "Try SSH spray", from: ["origin", "f001"], to: "f002", goal_id: "g001" },
    { id: "s003", description: "Exploit GeoNetwork formatter", from: ["origin", "f001"], to: "f003", goal_id: "g001" },
    { id: "s004", description: "Probe internal SMB", from: ["origin", "f001", "f003"], to: "f004", goal_id: "g001" },
    { id: "s005", description: "Inspect ADCS template ACL", from: ["f001", "f003"], to: "f005", goal_id: "g001" },
    { id: "s006", description: "Exploit ADCS TameMyCerts", from: ["origin", "f003", "f005"], worker: "worker-1", goal_id: "g001" },
    { id: "s007", description: "Abandoned side quest", from: ["f001"], abandoned: true, goal_id: "g001" },
  ],
  findings: [
    { id: "fn01", fact_id: "f003", severity: "critical", title: "Unauthenticated GeoNetwork RCE" },
    { id: "fn02", fact_id: "f005", severity: "high", title: "Writable TameMyCerts PolicyDirectory" },
    { id: "fn03", fact_id: "f002", severity: "high", title: "False positive ignored", review_status: "ignored" },
  ],
});

test("normalizeGraphViewMode accepts valid lenses and falls back cleanly", () => {
  for (const mode of GRAPH_VIEW_MODES) {
    assert.equal(normalizeGraphViewMode(mode), mode);
  }
  assert.equal(normalizeGraphViewMode("unknown"), DEFAULT_GRAPH_VIEW_MODE);
});

test("all mode uses primary-parent spine, drops step_scope spam, and preserves secondary parents for on-demand inspection", () => {
  const data = complexFixture();
  const before = structuredClone(data);
  const classic = computeGraphView(data, createTranslator("en"), { mode: "classic" });
  const tree = computeGraphView(data, createTranslator("en"), { mode: "all" });

  assert.deepEqual(data, before);
  assert.equal(tree.visibleNodeIds.size, classic.visibleNodeIds.size);

  const classicEdges = classic.elements.filter((el) => el.data.source);
  const treeEdges = tree.elements.filter((el) => el.data.source);
  assert.ok(classicEdges.some((el) => el.data.status === "step_scope"));
  assert.ok(!treeEdges.some((el) => el.data.status === "step_scope"));
  assert.ok(treeEdges.length < classicEdges.length);

  // s006 cites [origin, f003, f005]; deepest primary parent is f005, secondary are origin and f003.
  const s006Edge = treeEdges.find((el) => el.data.stepId === "s006");
  assert.equal(s006Edge.data.source, "f005");
  assert.equal(s006Edge.data.target, "s006");
  assert.equal(s006Edge.classes, "clean-edge");
  const secondarySources = (tree.secondaryParentsByStep.get("s006") || []).map((ref) => ref.source).sort();
  assert.deepEqual(secondarySources, ["f003", "origin"]);
});

test("signal lens filters out dead-end negative/inconclusive/abandoned noise while keeping breakthroughs, high findings, and active steps", () => {
  const view = computeGraphView(complexFixture(), createTranslator("en"), { mode: "signal" });

  assert.ok(view.visibleNodeIds.has("origin"));
  assert.ok(view.visibleNodeIds.has("f001"));
  assert.ok(view.visibleNodeIds.has("f003"));
  assert.ok(view.visibleNodeIds.has("f005")); // kept via high finding + active step ancestor
  assert.ok(view.visibleNodeIds.has("s006")); // active worker
  assert.ok(view.visibleNodeIds.has("g001"));

  // Dead-end negative leaf (whose finding is ignored), inconclusive dead-end leaf, and abandoned step are hidden.
  assert.ok(!view.visibleNodeIds.has("f002"));
  assert.ok(!view.visibleNodeIds.has("f004"));
  assert.ok(!view.visibleNodeIds.has("s007"));
});

test("active lens isolates running/queued frontier and its primary ancestor lineage", () => {
  const data = complexFixture();
  const view = computeGraphView(data, createTranslator("en"), { mode: "active" });

  assert.equal(view.activeStepCount, 1);
  assert.deepEqual([...view.visibleNodeIds].sort(), ["f001", "f003", "f005", "g001", "origin", "s006"]);

  // When no active steps remain, activeStepCount is 0 and origin/goal remain anchored.
  data.steps[5].abandoned = true;
  const idle = computeGraphView(data, createTranslator("en"), { mode: "active" });
  assert.equal(idle.activeStepCount, 0);
  assert.deepEqual([...idle.visibleNodeIds].sort(), ["g001", "origin"]);
});

test("indexFindingsByFact records highest active severity and ignores ignored findings", () => {
  const byFact = indexFindingsByFact(complexFixture().findings);
  assert.equal(byFact.get("f003").maxSeverity, "critical");
  assert.equal(byFact.get("f005").maxSeverity, "high");
  assert.equal(byFact.has("f002"), false);

  const view = computeGraphView(complexFixture(), createTranslator("en"), { mode: "signal" });
  const f003 = view.elements.find((el) => el.data.id === "f003");
  assert.equal(f003.data.findingSeverity, "critical");
  assert.equal(f003.data.findingCount, 1);
});

test("subtree collapse hides descendants with a [+N] badge, deduplicates nested collapses, and supports ancestor lookup", () => {
  const data = complexFixture();
  // Collapse f003 (descendants in all mode: f004, f005, s006) AND nested f005 (should not double-count).
  const collapsed = computeGraphView(data, createTranslator("en"), {
    mode: "all",
    collapsedIds: new Set(["f003", "f005"]),
  });

  assert.equal(collapsed.collapsedSummary.collapsedCount, 1);
  assert.equal(collapsed.collapsedSummary.hiddenNodeCount, 3);
  assert.ok(collapsed.visibleNodeIds.has("f003"));
  assert.ok(!collapsed.visibleNodeIds.has("f004"));
  assert.ok(!collapsed.visibleNodeIds.has("f005"));
  assert.ok(!collapsed.visibleNodeIds.has("s006"));

  const f003Node = collapsed.elements.find((el) => el.data.id === "f003");
  assert.equal(f003Node.data.collapsed, true);
  assert.equal(f003Node.data.hiddenCount, 3);
  assert.ok(f003Node.data.label.includes("[+3]"));
  assert.ok(f003Node.classes.includes("node-collapsed"));

  const ancestors = findCollapsedAncestors("s006", collapsed.primaryParentOf, new Set(["f003", "f005"]));
  assert.deepEqual(ancestors, ["f005", "f003"]);

  // Classic mode ignores collapsedIds completely.
  const classic = computeGraphView(data, createTranslator("en"), {
    mode: "classic",
    collapsedIds: new Set(["f003"]),
  });
  assert.equal(classic.collapsedSummary.collapsedCount, 0);
  assert.ok(classic.visibleNodeIds.has("s006"));
});

test("searchGraphElements matches facts, linked finding titles, steps, and reports hidden matches across lenses", () => {
  const data = complexFixture();
  const signalView = computeGraphView(data, createTranslator("en"), { mode: "signal" });

  // Match by linked finding title visible in signal view.
  const rce = searchGraphElements(data, "TameMyCerts", signalView.visibleNodeIds, signalView.visibleStepIds);
  assert.ok(rce.visibleMatches.some((m) => m.type === "fact" && m.id === "f005"));
  assert.ok(rce.visibleMatches.some((m) => m.type === "step" && m.id === "s006"));

  // Match hidden in signal view (f002 SSH spray), still counted in totalMatches so UI offers 1-click reveal.
  const ssh = searchGraphElements(data, "SSH", signalView.visibleNodeIds, signalView.visibleStepIds);
  assert.equal(ssh.visibleMatches.length, 0);
  assert.equal(ssh.totalMatches, 2); // f002 + s002
});

test("cyclic step references terminate safely without infinite loops", () => {
  const cyclic = {
    facts: [
      { id: "origin", description: "Start", kind: "observation" },
      { id: "f001", description: "Node A", kind: "observation" },
      { id: "f002", description: "Node B", kind: "observation" },
    ],
    goals: [],
    steps: [
      { id: "s001", description: "A from B", from: ["f002"], to: "f001" },
      { id: "s002", description: "B from A", from: ["f001"], to: "f002" },
    ],
    findings: [],
  };
  const view = computeGraphView(cyclic, createTranslator("en"), { mode: "all", collapsedIds: ["f001"] });
  assert.ok(view.visibleNodeIds.has("f001"));
  assert.deepEqual(findCollapsedAncestors("f001", view.primaryParentOf, ["f001"]), []);
});

test("signal lens filters execution_error test_result, accepts case-insensitive supported, deduplicates goal.from, and exposes keptNodeIds/hiddenByCollapse", () => {
  const data = complexFixture();
  data.facts.push(
    { id: "f006", description: "Command timed out", kind: "observation", test_result: "execution_error" },
    { id: "f007", description: "Case-insensitive breakthrough", kind: "negative_result", test_result: "SUPPORTED" },
  );
  data.steps.push(
    { id: "s008", description: "Run noisy probe", from: ["f001"], to: "f006" },
    { id: "s009", description: "Verify token", from: ["f001"], to: "f007" },
  );
  data.goals[0].from = ["f003", "f003"];

  const signal = computeGraphView(data, createTranslator("en"), { mode: "signal", collapsedIds: new Set(["f003"]) });
  assert.ok(!signal.keptNodeIds.has("f006"));
  assert.ok(signal.keptNodeIds.has("f007"));
  assert.ok(signal.hiddenByCollapse.has("f005"));
  assert.ok(!signal.hiddenByCollapse.has("f002")); // filtered by lens, not collapse

  const evidenceEdges = signal.elements.filter((el) => el.data.status === "goal_evidence" && el.data.source === "f003");
  assert.equal(evidenceEdges.length, 1);

  const classic = computeGraphView(data, createTranslator("en"), { mode: "classic" });
  const classicEvidenceEdges = classic.elements.filter((el) => el.data.status === "goal_evidence" && el.data.source === "f003");
  assert.equal(classicEvidenceEdges.length, 1);
});

test("completed projects ignore leftover open steps in Active and Signal lenses", () => {
  const data = complexFixture();
  data.project = { id: "proj_done", status: "completed" };
  const active = computeGraphView(data, createTranslator("en"), { mode: "active" });
  assert.equal(active.activeStepCount, 0);
  assert.equal(active.counts.active, 0);
  assert.ok(!active.visibleNodeIds.has("s006"));
  assert.deepEqual([...active.visibleNodeIds].sort(), ["g001", "origin"]);

  const signal = computeGraphView(data, createTranslator("en"), { mode: "signal" });
  assert.ok(!signal.visibleNodeIds.has("s006"));
  assert.ok(signal.visibleNodeIds.has("f003"));
});

test("extra facts with producer_step_id but no step.to attach to their producer step's source", () => {
  const data = {
    facts: [
      { id: "origin", description: "Start", kind: "observation" },
      { id: "f001", producer_step_id: "s001", description: "Extra mid-step observation", kind: "observation", test_result: "supported" },
      { id: "f002", producer_step_id: "s001", description: "Main step outcome", kind: "observation", test_result: "supported" },
    ],
    goals: [],
    steps: [
      { id: "s001", description: "Collect evidence", from: ["origin"], to: "f002" },
    ],
    findings: [],
  };
  const signal = computeGraphView(data, createTranslator("en"), { mode: "signal" });
  assert.equal(signal.primaryParentOf.get("f001"), "origin");
  const signalExtra = signal.elements.find(
    (el) => el.data?.source === "origin" && el.data?.target === "f001" && el.data?.stepId === "s001",
  );
  assert.ok(signalExtra);
  assert.equal(signalExtra.classes, "clean-edge");
  assert.equal(signalExtra.data.id, "step:s001:f001:origin");
  assert.equal(signalExtra.data.status, "concluded");
  assert.ok(signal.elements.some((el) => el.data?.id === "step:s001:origin" && el.data?.target === "f002"));

  const classic = computeGraphView(data, createTranslator("en"), { mode: "classic" });
  assert.ok(classic.elements.some(
    (el) => el.data?.source === "origin" && el.data?.target === "f001" && el.data?.stepId === "s001",
  ));
});
