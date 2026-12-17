// Mid-run milestone publisher for Cairn Execute workers.
// Captures execution-scoped callback config once at load and removes it from
// the child-process environment so shell tools do not inherit API credentials.

const MILESTONE_CONFIG = (() => {
  const env = process.env;
  const config = {
    baseUrl: (env.CAIRN_API_BASE_URL || "").trim().replace(/\/+$/, ""),
    projectId: (env.CAIRN_PROJECT_ID || "").trim(),
    stepId: (env.CAIRN_STEP_ID || "").trim(),
    executionId: (env.CAIRN_EXECUTION_ID || "").trim(),
    generation: (env.CAIRN_GENERATION || "").trim(),
    internalToken: (env.CAIRN_INTERNAL_TOKEN || "").trim(),
  };
  for (const key of [
    "CAIRN_API_BASE_URL",
    "CAIRN_PROJECT_ID",
    "CAIRN_STEP_ID",
    "CAIRN_EXECUTION_ID",
    "CAIRN_GENERATION",
    "CAIRN_INTERNAL_TOKEN",
  ]) {
    delete env[key];
  }
  return config;
})();

import { Type } from "@earendil-works/pi-ai";

async function postMilestone(payload, signal) {
  const url = `${MILESTONE_CONFIG.baseUrl}/projects/${encodeURIComponent(MILESTONE_CONFIG.projectId)}/steps/${encodeURIComponent(MILESTONE_CONFIG.stepId)}/facts`;
  const headers = {
    "Content-Type": "application/json",
    "X-Rabbit-Execution-Id": MILESTONE_CONFIG.executionId,
    "X-Rabbit-Generation": MILESTONE_CONFIG.generation,
  };
  if (MILESTONE_CONFIG.internalToken) {
    headers["X-Cairn-Internal-Token"] = MILESTONE_CONFIG.internalToken;
  }
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 15000);
  const abort = () => controller.abort();
  if (signal) {
    if (signal.aborted) controller.abort();
    else signal.addEventListener("abort", abort, { once: true });
  }
  try {
    const response = await fetch(url, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
      signal: controller.signal,
    });
    const text = await response.text();
    return { response, text };
  } finally {
    clearTimeout(timeout);
    if (signal) signal.removeEventListener("abort", abort);
  }
}

function parseDetail(text) {
  try {
    const parsed = JSON.parse(text);
    if (parsed && typeof parsed === "object" && typeof parsed.detail === "string") {
      return parsed.detail;
    }
    if (parsed && typeof parsed === "object" && typeof parsed.id === "string") {
      return parsed.id;
    }
  } catch {
    // Fall through to raw text.
  }
  return (text || "").trim().slice(0, 500);
}

export default function registerMilestoneTool(pi) {
  pi.registerTool({
    name: "publish_milestone",
    label: "Publish Milestone",
    description:
      "Publish a concise, verified positive milestone Fact immediately during execution so the planner and other workers can use it before this Step ends. " +
      "Only verified positive results; never attempts, recon, negatives, inconclusive results, or speculation. Maximum 800 characters and 4 milestones per execution.",
    parameters: Type.Object({
      description: Type.String({
        description:
          "Concise description (<=800 characters) of what was verified and how to use it, with brief verbatim proof where useful.",
      }),
      source_fact_ids: Type.Optional(
        Type.Array(Type.String(), {
          description: "Optional supporting Fact IDs.",
        }),
      ),
    }),
    async execute(_toolCallId, params, signal, _onUpdate, _ctx) {
      const missing = [];
      if (!MILESTONE_CONFIG.baseUrl) missing.push("CAIRN_API_BASE_URL");
      if (!MILESTONE_CONFIG.projectId) missing.push("CAIRN_PROJECT_ID");
      if (!MILESTONE_CONFIG.stepId) missing.push("CAIRN_STEP_ID");
      if (!MILESTONE_CONFIG.executionId) missing.push("CAIRN_EXECUTION_ID");
      if (!MILESTONE_CONFIG.generation) missing.push("CAIRN_GENERATION");
      if (missing.length > 0) {
        return {
          content: [
            {
              type: "text",
              text: `publish_milestone unavailable: missing execution context (${missing.join(", ")}).`,
            },
          ],
          details: {},
          isError: true,
        };
      }
      const description = typeof params?.description === "string" ? params.description.trim() : "";
      if (!description) {
        return {
          content: [{ type: "text", text: "publish_milestone rejected: description is required." }],
          details: {},
          isError: true,
        };
      }
      if (description.length > 800) {
        return {
          content: [
            {
              type: "text",
              text: "publish_milestone rejected: description must be at most 800 characters.",
            },
          ],
          details: {},
          isError: true,
        };
      }
      const sourceIds = Array.isArray(params?.source_fact_ids)
        ? params.source_fact_ids.filter((x) => typeof x === "string" && x.trim())
        : [];
      const payload = {
        description,
        kind: "observation",
        test_result: "supported",
        source_fact_ids: sourceIds,
        artifact_ids: [],
        interim: true,
      };

      let lastError = null;
      for (let attempt = 0; attempt < 2; attempt += 1) {
        try {
          const { response, text } = await postMilestone(payload, signal);
          if (response.status === 200 || response.status === 201) {
            const detail = parseDetail(text);
            return {
              content: [
                {
                  type: "text",
                  text: `Published interim milestone Fact ${detail}. Continue the Step and return the final outcome Fact when done.`,
                },
              ],
              details: { fact_id: detail },
            };
          }
          const detail = parseDetail(text);
          if (response.status >= 500 && attempt === 0) {
            lastError = `HTTP ${response.status}`;
            continue;
          }
          return {
            content: [
              {
                type: "text",
                text: `publish_milestone rejected (HTTP ${response.status}): ${detail}`,
              },
            ],
            details: { status: response.status },
            isError: true,
          };
        } catch (error) {
          lastError = error instanceof Error ? error.message : String(error);
          if (signal?.aborted) {
            return {
              content: [{ type: "text", text: "publish_milestone cancelled." }],
              details: {},
              isError: true,
            };
          }
        }
      }
      return {
        content: [
          {
            type: "text",
            text: `publish_milestone failed after retry: ${lastError || "network error"}`,
          },
        ],
        details: {},
        isError: true,
      };
    },
  });
}
