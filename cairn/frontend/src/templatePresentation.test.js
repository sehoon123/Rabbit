import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { DICTIONARIES, createTranslator, resolveLocalizedMessage } from "./i18n/core.js";
import { pageLoadErrorDescriptor } from "./utils.js";

const appSource = readFileSync(new URL("./App.jsx", import.meta.url), "utf8");
const styleSource = readFileSync(new URL("./styles.css", import.meta.url), "utf8");
const templateSource = appSource.match(/^function TemplatesPage\([\s\S]*?(?=^function PasswordModal\()/m)?.[0];
assert.ok(templateSource, "missing template island");
const editorSource = templateSource.slice(templateSource.indexOf("function TemplateEditor("));
const loadPresentation = () => import("./templatePresentation.js");

test("template category labels switch locale without changing legacy grouping or template content", async () => {
  const { TEMPLATE_CATEGORIES, templateCategory } = await loadPresentation();
  const cases = [
    [{ is_builtin: false, title: "内网 CTF Web" }, "custom"],
    [{ is_builtin: true, title: "内网 CTF Web" }, "ctf"],
    [{ is_builtin: true, title: "Web 内网" }, "web"],
    [{ is_builtin: true, title: "内网", origin: "外网" }, "internal"],
    [{ is_builtin: true, title: "外网" }, "recon"],
    [{ is_builtin: true, origin: "信息收集" }, "recon"],
    [{ is_builtin: true, goal: "先侦察" }, "recon"],
    [{ is_builtin: true, title: "unknown builtin" }, "web"],
  ];
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.deepEqual(Object.keys(TEMPLATE_CATEGORIES), ["all", "web", "internal", "recon", "ctf", "custom"]);
  for (const { labelKey } of Object.values(TEMPLATE_CATEGORIES)) {
    for (const dictionary of Object.values(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, labelKey), labelKey);
    assert.notEqual(ko(labelKey), en(labelKey));
  }
  for (const [template, expected] of cases) {
    const before = structuredClone(template);
    assert.equal(templateCategory(Object.freeze(template)), expected);
    assert.deepEqual(template, before);
  }
});

test("template editor chrome switches locale without changing the draft or normalized create request", async () => {
  const { buildTemplateCreateRequest } = await loadPresentation();
  const draft = Object.freeze({
    title: "원문 标题\nhttps://example.test/" + "x".repeat(160),
    origin: "  raw origin https://example.test/a?b=1  ",
    goal: "raw goal\n第二行",
    hints: " first hint \n\n第二条提示\nhttps://example.test/hint ",
  });
  const before = structuredClone(draft);
  const koChrome = createTranslator("ko-KR")("templates.editorTitle");
  const koRequest = buildTemplateCreateRequest(draft);
  const enChrome = createTranslator("en")("templates.editorTitle");
  const enRequest = buildTemplateCreateRequest(draft);

  assert.equal(koChrome, "새 템플릿");
  assert.equal(enChrome, "New template");
  assert.deepEqual(draft, before);
  assert.deepEqual(enRequest, koRequest);
  assert.deepEqual(enRequest, {
    path: "/api/templates",
    options: {
      method: "POST",
      body: {
        title: draft.title,
        origin: draft.origin,
        goal: draft.goal,
        hints: [
          { content: "first hint", creator: "Human" },
          { content: "第二条提示", creator: "Human" },
          { content: "https://example.test/hint", creator: "Human" },
        ],
      },
    },
  });
  assert.match(editorSource, /\bonSave\(\s*form\s*\)/);
  assert.doesNotMatch(editorSource, /\buseEffect\s*\(/);
  assert.doesNotMatch(templateSource, /<TemplateEditor\b[^>]*\bkey\s*=/);
  assert.match(editorSource, /<form\b[^>]*\bonKeyDown\s*=\s*\{\s*preventComposedEnterSubmit\s*\}/);
});

test("template delete confirmation can switch locale while retaining the raw title", async () => {
  const { templateDeleteConfirmation } = await loadPresentation();
  const title = "原始 제목 {title}\nhttps://example.test/" + "x".repeat(160);
  const options = templateDeleteConfirmation({ title });
  const render = (locale) => [options.title, options.message, options.confirmLabel]
    .map((descriptor) => resolveLocalizedMessage(descriptor, createTranslator(locale)));

  assert.equal(options.tone, "danger");
  assert.equal(options.message.messageParams.title, title);
  assert.deepEqual(render("ko-KR"), ["템플릿 삭제", `‘${title}’ 템플릿을 삭제하시겠습니까?`, "삭제"]);
  assert.deepEqual(render("en"), ["Delete template", `Delete template “${title}”?`, "Delete"]);
  assert.match(templateSource, /\bconfirmAction\(\s*templateDeleteConfirmation\(\s*template\s*\)/);
});

test("template actions defer localization and preserve raw server error details", () => {
  const loadKey = templateSource.match(/\bpageLoadErrorDescriptor\(\s*error,\s*"([\w.]+)"/)?.[1];
  const successDescriptors = [...templateSource.matchAll(/\brunAction\(\s*\{\s*messageKey:\s*"([\w.]+)"/g)]
    .map(([, messageKey]) => ({ messageKey }));
  assert.equal(loadKey, "templates.loadFailed");
  assert.deepEqual(successDescriptors.map(({ messageKey }) => messageKey).sort(), ["templates.created", "templates.deleted"]);
  const descriptors = [pageLoadErrorDescriptor({}, loadKey), ...successDescriptors];
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  for (const descriptor of descriptors) {
    assert.ok(Object.hasOwn(DICTIONARIES["ko-KR"], descriptor.messageKey));
    assert.ok(Object.hasOwn(DICTIONARIES.en, descriptor.messageKey));
    assert.notEqual(resolveLocalizedMessage(descriptor, ko), resolveLocalizedMessage(descriptor, en));
  }
  const message = "원문服务器错误\nhttps://example.test/a?x=1";
  const raw = pageLoadErrorDescriptor({ message, uncertain: true }, loadKey);
  assert.equal(resolveLocalizedMessage(raw, ko), message);
  assert.equal(resolveLocalizedMessage(raw, en), message);
  assert.equal(raw.uncertain, true);
});

test("template UI uses bilingual chrome keys and keeps evidence and selection raw", () => {
  assert.doesNotMatch(templateSource, /\p{Script=Han}/u);
  const literalKeys = [...templateSource.matchAll(/\bt\(\s*"([\w.]+)"/g)].map(([, key]) => key);
  assert.ok(literalKeys.length > 0);
  for (const key of literalKeys) {
    for (const dictionary of Object.values(DICTIONARIES)) assert.ok(Object.hasOwn(dictionary, key), key);
  }
  assert.doesNotMatch(templateSource, /\bt\((?!\s*(?:"|labelKey\b))/);
  assert.doesNotMatch(templateSource, /\bclampText\s*\(/);
  for (const field of ["title", "origin", "goal"]) {
    assert.match(templateSource, new RegExp(`\\{\\s*template\\.${field}\\s*\\}`));
  }
  assert.match(templateSource, /\bsetProjectTemplate\(\s*template\s*\)/);
  assert.match(templateSource, /\binitial\s*=\s*\{\s*projectTemplate\s*\}/);
});

test("template list and delete keep their original request path and method", () => {
  assert.match(templateSource, /\bapiRequest\(\s*"\/api\/templates"\s*\)/);
  assert.match(templateSource, /\bapiRequest\(\s*`\/api\/templates\/\$\{template\.id\}`\s*,\s*\{\s*method:\s*"DELETE"/);
  assert.match(templateSource, /\bbuildTemplateCreateRequest\(\s*form\s*\)/);
});

test("template evidence preserves line breaks and wraps long tokens", () => {
  for (const selector of [".template-card h3", ".template-description", ".template-section p", ".template-editor textarea"]) {
    const rules = [...styleSource.matchAll(/([^{}]+)\{([^{}]*)\}/g)]
      .filter(([, selectors]) => selectors.split(",").some((part) => part.trim() === selector))
      .map(([, , declarations]) => declarations).join("\n");
    assert.match(rules, /white-space:\s*pre-wrap\b/, selector);
    assert.match(rules, /overflow-wrap:\s*anywhere\b/, selector);
    assert.doesNotMatch(rules, /overflow:\s*hidden|text-overflow:\s*ellipsis|-webkit-line-clamp/, selector);
  }
});
