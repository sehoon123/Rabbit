import { parseHintLines } from "./utils.js";

export const TEMPLATE_CATEGORIES = Object.freeze({
  all: { labelKey: "templates.categoryAll" },
  web: { labelKey: "templates.categoryWeb", tone: "info" },
  internal: { labelKey: "templates.categoryInternal", tone: "high" },
  recon: { labelKey: "templates.categoryRecon", tone: "medium" },
  ctf: { labelKey: "templates.categoryCtf", tone: "critical" },
  custom: { labelKey: "templates.categoryCustom", tone: "success" },
});

// Built-in templates have no API category; these compatibility terms classify stored text for display only.
export function templateCategory(template) {
  if (!template.is_builtin) return "custom";
  const text = `${template.title || ""} ${template.origin || ""} ${template.goal || ""}`;
  if (/CTF/i.test(text)) return "ctf";
  if (/web/i.test(text)) return "web";
  if (text.includes("内网")) return "internal";
  if (text.includes("外网") || text.includes("信息收集") || text.includes("侦察")) return "recon";
  return "web";
}

export function templateDeleteConfirmation(template) {
  return {
    title: { messageKey: "templates.deleteTitle" },
    message: { messageKey: "templates.deleteMessage", messageParams: { title: template.title } },
    tone: "danger",
    confirmLabel: { messageKey: "templates.deleteConfirm" },
  };
}

export function buildTemplateCreateRequest(form) {
  return {
    path: "/api/templates",
    options: {
      method: "POST",
      body: {
        title: form.title,
        origin: form.origin,
        goal: form.goal,
        hints: parseHintLines(form.hints),
      },
    },
  };
}
