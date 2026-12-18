import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");

test("tree selection highlights secondary source nodes without injecting cross-graph edges", () => {
  assert.doesNotMatch(appSource, /secondary-ref-edge/);
  assert.match(appSource, /selector: "node\.secondary-ref"/);
  assert.match(appSource, /"underlay-color": "#8b5cf6"/);
  const addSecondary = appSource.slice(
    appSource.indexOf("const addSecondaryNodes"),
    appSource.indexOf("if (selected.type === \"step\")", appSource.indexOf("const addSecondaryNodes")),
  );
  assert.match(addSecondary, /srcEl\.addClass\("secondary-ref"\)/);
  assert.doesNotMatch(addSecondary, /group:\s*"edges"/);
  assert.match(appSource, /addSecondaryNodes\(resolvedView\.secondaryParentsByTarget\.get\(focusId\)\)/);
  assert.match(appSource, /addSecondaryNodes\(resolvedView\.secondaryParentsByStep\.get\(selected\.id\)\)/);
});

test("Inspector exposes source facts and producer inputs as clickable evidence links", () => {
  assert.match(appSource, /<Inspector\s+detail=\{detail\}\s+graphView=\{graphView\}/);
  assert.match(appSource, /function Inspector\(\{ detail, graphView = null,/);
  assert.match(appSource, /const factProducer = fact/);
  assert.match(appSource, /secondaryParentsByTarget\?\.get\(fact\.id\)/);
  assert.match(appSource, /<FactEvidenceLinks factIds=\{factInputIds\}/);
  assert.match(appSource, /<FactEvidenceLinks factIds=\{step\.from \|\| \[\]\}/);
});
