import test from "node:test";
import assert from "node:assert/strict";
import { buildFactGraph, fitFactGraph } from "./graphModel.js";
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
  assert.equal(stepNode.data.label, "P1");
  assert.equal(stepNode.data.failureCount, 3);
  assert.equal(stepNode.data.failureReason, "timeout");
  assert.equal(stepNode.classes, "");
  assert.equal(stepEdge.data.status, "failed");
});
