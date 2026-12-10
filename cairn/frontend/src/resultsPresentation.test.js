import assert from "node:assert/strict";
import test from "node:test";

import { findingText, findingType } from "./resultsPresentation.js";

test("findingType detects each security finding category in priority order", () => {
  assert.equal(findingType("UNION SQL injection confirmed with admin access"), "injection");
  assert.equal(findingType("Exposed credential for a service account"), "credential");
  assert.equal(findingType("Blind SSRF reaches internal metadata"), "xxe");
  assert.equal(findingType("Forged JWT grants admin access"), "privilege");
  assert.equal(findingType("Server fingerprint collected"), "recon");
  assert.equal(findingType("응답 지문 확인"), "recon");
  assert.equal(findingType("Verbose response header observed"), "observation");
  assert.equal(findingType(null), "observation");
});

test("findingText splits the title and collapsed preview without losing full text", () => {
  const description = `${"T".repeat(80)}${"P".repeat(150)}${"F".repeat(20)}`;
  const text = findingText(description);

  assert.equal(text.title, "T".repeat(80));
  assert.equal(text.preview, "P".repeat(150));
  assert.equal(text.body, `${"P".repeat(150)}${"F".repeat(20)}`);
  assert.equal(text.canExpand, true);
  assert.equal(text.title + text.body, description);
  assert.equal(findingText("short finding").canExpand, false);
});
