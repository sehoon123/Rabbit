import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";
import test from "node:test";
import { parse } from "@babel/parser";

import { DICTIONARIES, KOREAN_FALLBACK_ALLOWLIST, createTranslator, errorMessageDescriptor, resolveLocalizedMessage } from "./core.js";
import { notificationLevelLabel } from "../utils.js";

const sourceRoot = new URL("../", import.meta.url);
function* sourcePaths(prefix = "") {
  for (const entry of readdirSync(new URL(prefix, sourceRoot), { withFileTypes: true })) {
    const path = `${prefix}${entry.name}`;
    if (entry.isDirectory()) yield* sourcePaths(`${path}/`);
    else if (/\.jsx?$/.test(path) && !/\.test\.jsx?$/.test(path)) yield path;
  }
}

function* walk(node) {
  if (!node || typeof node.type !== "string") return;
  yield node;
  for (const value of Object.values(node)) {
    if (Array.isArray(value)) {
      for (const child of value) yield* walk(child);
    } else yield* walk(value);
  }
}

const sources = new Map(Array.from(sourcePaths(), (path) => {
  const text = readFileSync(new URL(path, sourceRoot), "utf8");
  return [path, { path, text, nodes: [...walk(parse(text, { sourceType: "module", plugins: ["jsx"] }).program)] }];
}));
const app = sources.get("App.jsx");
const bell = sources.get("components/notifications/NotificationBell.jsx");
const at = (entry, node) => `${entry.path}:${node.loc.start.line}`;
const spelling = (entry, node) => entry.text.slice(node.start, node.end);
const propertyName = (property) => property.key?.name ?? property.key?.value;
const binding = (entry, name) => entry.nodes.find((node) => node.type === "VariableDeclarator" && node.id.name === name)?.init;
const callNamed = (node, name) => node.type === "CallExpression" && node.callee.name === name;
const han = /\p{Script=Han}/u;

const reviewedHanUses = {
  "templatePresentation.js": [
    'if (text.includes("内网")) return "internal";',
    'if (text.includes("外网") || text.includes("信息收集") || text.includes("侦察")) return "recon";',
  ],
  "projectSubmission.js": ['export const PROJECT_REOPEN_DESCRIPTION_SEED = "补充验证或重新探索";'],
  "utils.js": ['if (error?.status === 400 && String(error.message || "").includes("验证码")) {'],
  "workerPresentation.js": ['return configuredWorkerModel(worker) || `${t("worker.modelNotConfigured")} 未配置模型`;'],
  "vulnerabilityReportPresentation.js": ['return `${projectTitle || "渗透测试"}-渗透测试报告.docx`;'],
};

test("production frontend Han literals occur only in exact reviewed non-UI uses", () => {
  const failures = [];
  for (const entry of sources.values()) {
    const reviewed = (reviewedHanUses[entry.path] || []).map((fragment) => {
      const index = entry.text.indexOf(fragment);
      if (index < 0 || entry.text.indexOf(fragment, index + 1) !== -1) failures.push(`${entry.path}: missing or repeated exact reviewed use ${fragment}`);
      return [index, index < 0 ? -1 : index + fragment.length];
    });
    for (const node of entry.nodes) {
      const text = node.type === "TemplateElement" ? (node.value.cooked ?? node.value.raw) : node.value ?? node.pattern;
      if (typeof text !== "string" || !han.test(text)) continue;
      if (!reviewed.some(([start, end]) => node.start >= start && node.end <= end)) failures.push(`${at(entry, node)}: ${text.trim()}`);
    }
  }
  assert.deepEqual(failures, []);
  assert.doesNotMatch(app.text, han, "App.jsx must not contain Han copy or compatibility data");
});

function staticChoices(expression) {
  if (expression?.type === "StringLiteral") return [expression.value];
  if (expression?.type === "ConditionalExpression") return [...staticChoices(expression.consequent), ...staticChoices(expression.alternate)];
  if (expression?.type === "LogicalExpression") return [...staticChoices(expression.left), ...staticChoices(expression.right)];
  return [];
}

function assertBoth(key, location) {
  assert.ok(Object.hasOwn(DICTIONARIES.en, key), `${location}: missing English ${key}`);
  if (!KOREAN_FALLBACK_ALLOWLIST.includes(key)) assert.ok(Object.hasOwn(DICTIONARIES["ko-KR"], key), `${location}: missing Korean ${key}`);
}

function literalMap(entry, init) {
  const map = init?.type === "ObjectExpression" ? init : init?.arguments?.[0];
  assert.equal(map?.type, "ObjectExpression", `${entry.path}: expected a closed label map`);
  return map;
}

function assertMap(entry, map) {
  for (const property of map.properties) {
    assert.equal(property.type, "ObjectProperty", `${at(entry, property)}: label maps must remain closed`);
    if (property.value.type === "ObjectExpression") assertMap(entry, property.value);
    else {
      assert.equal(property.value.type, "StringLiteral", `${at(entry, property)}: label key must be literal`);
      assertBoth(property.value.value, at(entry, property));
    }
  }
}

const forwardedKeys = {
  "App.jsx": new Set(['LIFECYCLE_BLOCKER_MESSAGE_KEYS[blocker] || "lifecycle.blocker.unknown"', "viewTitleKey", "statusKey", "labelKey"]),
  "i18n/core.js": new Set(["message.messageKey"]),
  "projectLifecycle.js": new Set(["meta.messageKey"]),
  "utils.js": new Set(["key"]),
};
const fallbackCalls = new Set(["pageLoadErrorDescriptor", "traceLoadErrorDescriptor", "vulnerabilityReportErrorDescriptor", "workerLoadErrorDescriptor", "showError"]);

test("every literal translation or descriptor key and every closed dynamic map has dictionary coverage", () => {
  const severityViews = literalMap(app, binding(app, "severityViews"));
  assertMap(app, severityViews);
  assertMap(app, literalMap(app, binding(app, "statusViews")));
  const viewTitleKey = binding(app, "viewTitleKey");
  for (const key of staticChoices(viewTitleKey)) assertBoth(key, at(app, viewTitleKey));
  const report = app.nodes.find((node) => node.type === "FunctionDeclaration" && node.id.name === "VulnerabilityNarrativeCard");
  const statusKey = binding({ nodes: [...walk(report.body)] }, "statusKey");
  assertMap(app, literalMap(app, statusKey.object));
  for (const [path, name] of [["utils.js", "LABEL_KEYS"], ["projectLifecycle.js", "PROGRESS_META"], ["projectLifecycle.js", "LIFECYCLE_BLOCKER_MESSAGE_KEYS"], ["templatePresentation.js", "TEMPLATE_CATEGORIES"]]) {
    const entry = sources.get(path);
    const map = literalMap(entry, binding(entry, name));
    if (name === "TEMPLATE_CATEGORIES" || name === "PROGRESS_META") {
      for (const { value } of map.properties) {
        const property = value.properties.find((field) => propertyName(field) === (name === "TEMPLATE_CATEGORIES" ? "labelKey" : "messageKey"));
        assert.equal(property?.value?.type, "StringLiteral");
        assertBoth(property.value.value, at(entry, property));
      }
    } else assertMap(entry, map);
  }
  for (const entry of sources.values()) {
    for (const node of entry.nodes) {
      let expression;
      if (callNamed(node, "t")) {
        expression = node.arguments[0];
        if (expression?.type !== "StringLiteral" && expression?.type !== "ConditionalExpression") {
          if (expression?.object?.name === "severityViews" && !expression.computed) {
            assert.ok(severityViews.properties.some((property) => propertyName(property) === expression.property.name), at(entry, node));
          } else {
            assert.ok(forwardedKeys[entry.path]?.has(spelling(entry, expression)), `${at(entry, node)}: unreviewed dynamic translation key`);
          }
        } else if (expression.type === "ConditionalExpression") {
          assert.equal(staticChoices(expression).length, 2, at(entry, node));
        }
      } else if (node.type === "ObjectProperty" && propertyName(node) === "messageKey") expression = node.value;
      else if (node.type === "VariableDeclarator" && node.id.name === "messageKey") expression = node.init;
      else if (node.type === "AssignmentExpression" && node.left.property?.name === "messageKey") expression = node.right;
      else if (callNamed(node, "messageKey") || callNamed(node, "clientMessageError")) expression = node.arguments[0];
      else if (node.type === "CallExpression" && fallbackCalls.has(node.callee.name)) expression = node.arguments[1];
      for (const key of staticChoices(expression)) assertBoth(key, at(entry, node));
    }
  }
});

test("asynchronous actions, stored toasts and confirmations never translate before render", () => {
  const eager = [];
  for (const entry of sources.values()) {
    for (const node of entry.nodes) {
      if (["runAction", "confirmAction", "setToast"].some((name) => callNamed(node, name))
        && [...walk(node.arguments[0])].some((child) => callNamed(child, "t"))) eager.push(at(entry, node));
    }
  }
  assert.deepEqual(eager, []);
  assert.match(app.text, /setToast\(\{ type: "info", messageKey: "auth\.phoneUnavailable" \}\)/);
});

test("shared close, copy, search, paging, layout and menu labels are localized and forms remain IME-safe", () => {
  const ariaKeys = [app, sources.get("components/ui.jsx")].flatMap(({ nodes }) => nodes
    .filter((node) => node.type === "JSXAttribute" && node.name.name === "aria-label" && node.value?.expression?.callee?.name === "t")
    .flatMap((node) => staticChoices(node.value.expression.arguments[0])));
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  for (const key of ["common.closeToast", "common.closeModal", "proofPacket.copyRequest", "proofPacket.copyResponse", "reportDraft.copyScript",
    "search.global", "common.clearSearch", "vulnerabilities.search", "projects.previousPage", "projects.nextPage", "vulnerabilities.pageSize",
    "workspace.graphLayout", "worker.gridView", "worker.listView", "projects.moreActions"]) {
    assert.ok(ariaKeys.includes(key), `unwired localized accessible name: ${key}`);
    assert.notEqual(ko(key, { count: 1 }), en(key, { count: 1 }), key);
  }
  const forms = [...sources.values()].flatMap(({ nodes }) => nodes.filter((node) => node.type === "JSXOpeningElement" && node.name.name === "form"));
  assert.ok(forms.length > 0);
  for (const form of forms) {
    assert.equal(form.attributes.find((attribute) => attribute.name?.name === "onKeyDown")?.value.expression.name, "preventComposedEnterSubmit");
  }
});

test("notification shell is localized while title, long body and links stay raw", () => {
  assert.match(bell.text, /<strong>\{item\.title\}<\/strong>/);
  assert.match(bell.text, /item\.body\s*&&\s*<p>\{item\.body\}<\/p>/);
  assert.match(bell.text, /\bgo\(item\.link\)/);
  assert.doesNotMatch(bell.text, /\bclampText\(|\bt\(\s*item\./);
  assert.match(bell.text, /\bnotificationLevelLabel\(t, item\.level \|\| "info"\)/);
  assert.match(bell.text, /\bgroupNotificationsByDate\(filteredItems\)/);
  assert.match(bell.text, /\bformatDateTime\(item\.created_at\)/);
  const css = readFileSync(new URL("styles.css", sourceRoot), "utf8");
  const wrapping = css.match(/\.notification-item-main strong,\s*\.notification-item-main p\s*\{([^}]*)\}/)?.[1] ?? "";
  assert.match(wrapping, /white-space:\s*pre-wrap;/);
  assert.match(wrapping, /overflow-wrap:\s*anywhere;/);
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  for (const key of ["notification.bellLabel", "notification.title", "notification.filter", "notification.unread", "notification.warning", "notification.unknownDate"]) {
    assert.ok(bell.text.includes(`t("${key}"`));
    assert.notEqual(ko(key, { count: 3 }), en(key, { count: 3 }));
  }
  assert.equal(notificationLevelLabel(ko, "future-level"), "future-level");
  assert.equal(notificationLevelLabel(en, "future-level"), "future-level");
});

test("notification errors keep raw messages ahead of deferred localized fallbacks", () => {
  const callback = binding(bell, "showError").arguments[0];
  const messages = [];
  const showError = new Function("setToast", "errorMessageDescriptor", `return (${spelling(bell, callback)});`)((toast) => messages.push(toast), errorMessageDescriptor);
  const raw = "서버 원문\nhttps://example.test/a?x={value}\n原文";
  showError({ message: raw, messageKey: "common.operationFailed", uncertain: true }, "notification.loadFailed");
  showError({}, "notification.loadFailed");
  showError({ messageKey: "api.incompleteUncertain", uncertain: true }, "notification.loadFailed");
  const ko = createTranslator("ko-KR");
  const en = createTranslator("en");
  assert.equal(resolveLocalizedMessage(messages[0], ko), raw);
  assert.equal(resolveLocalizedMessage(messages[0], en), raw);
  assert.equal(messages[0].uncertain, true);
  assert.equal(messages[1].messageKey, "notification.loadFailed");
  assert.notEqual(resolveLocalizedMessage(messages[1], ko), resolveLocalizedMessage(messages[1], en));
  assert.equal(messages[2].messageKey, "api.incompleteUncertain");
  assert.equal(messages[2].uncertain, true);
});

test("client DOCX filenames keep the exact pre-localization output", async () => {
  const { clientReportDownloadFilename } = await import("../vulnerabilityReportPresentation.js");
  const title = " 원문 {title} \nhttps://example.test/报告 ";
  assert.equal(clientReportDownloadFilename(title), `${title}-渗透测试报告.docx`);
  for (const missing of [undefined, null, ""]) assert.equal(clientReportDownloadFilename(missing), "渗透测试-渗透测试报告.docx");
});
