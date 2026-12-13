// Explicitly loaded by Cairn; sets a sensible default timeout when the model
// omits one, and provides non-shackling step-budget awareness (CAIRN_STEP_TIMEOUT_SECONDS)
// so workers clamp late shell commands and return clean JSON instead of hitting SIGKILL.
export default function registerBashTimeout(pi) {
  const defaultTimeout = 300;
  const configuredDefault = Number(process.env.CAIRN_BASH_TIMEOUT_SECONDS ?? defaultTimeout);
  const fallback = Number.isFinite(configuredDefault) && configuredDefault > 0
    ? configuredDefault
    : defaultTimeout;
  const configuredMax = Number(process.env.CAIRN_BASH_TIMEOUT_MAX_SECONDS);
  const hardMax = Number.isFinite(configuredMax) && configuredMax > 0 ? configuredMax : null;

  const configuredStepTimeout = Number(process.env.CAIRN_STEP_TIMEOUT_SECONDS);
  const stepTimeout = Number.isFinite(configuredStepTimeout) && configuredStepTimeout > 0
    ? configuredStepTimeout
    : null;
  const deadlineMs = stepTimeout !== null ? Date.now() + stepTimeout * 1000 : null;
  const warnSec = stepTimeout !== null ? Math.min(180, Math.floor(stepTimeout * 0.25)) : 0;
  const reserveSec = stepTimeout !== null ? Math.min(60, Math.floor(stepTimeout * 0.2)) : 0;
  const blockSec = stepTimeout !== null ? Math.min(45, Math.floor(stepTimeout * 0.15)) : 0;

  const remainingSeconds = () => (
    deadlineMs === null ? null : Math.floor((deadlineMs - Date.now()) / 1000)
  );

  pi.on("tool_call", async (event) => {
    if (event.toolName !== "bash") return;
    if (!event?.input || typeof event.input !== "object") return;

    const rem = remainingSeconds();
    if (rem !== null && rem <= blockSec) {
      return {
        block: true,
        reason:
          `Step time budget nearly exhausted (~${Math.max(0, rem)}s left). ` +
          "Do not start new shell commands; return your final JSON object now with all confirmed evidence " +
          "(you may still use read to check an existing file if needed).",
      };
    }

    const requested = event.input.timeout;
    let effective = typeof requested === "number" && Number.isFinite(requested) && requested > 0
      ? requested
      : fallback;
    if (hardMax !== null) {
      effective = Math.min(effective, hardMax);
    }
    if (rem !== null) {
      const budgetCap = Math.min(Math.max(1, rem), Math.max(10, rem - reserveSec));
      effective = Math.min(effective, budgetCap);
    }
    event.input.timeout = effective;
  });

  pi.on("tool_result", async (event) => {
    const rem = remainingSeconds();
    if (rem === null || rem > warnSec) return;
    const baseContent = Array.isArray(event?.content) ? event.content : [];
    return {
      content: [
        ...baseContent,
        {
          type: "text",
          text:
            `\n[Time budget: ~${Math.max(0, rem)}s remaining before step timeout. ` +
            "Wrap up soon and return your final JSON object with all newly confirmed evidence.]",
        },
      ],
    };
  });
}
