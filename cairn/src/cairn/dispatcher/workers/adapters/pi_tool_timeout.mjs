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
  const startedAtMs = Date.now();
  const deadlineMs = stepTimeout !== null ? startedAtMs + stepTimeout * 1000 : null;
  const warnSec = stepTimeout !== null ? Math.min(180, Math.floor(stepTimeout * 0.25)) : 0;
  const reserveSec = stepTimeout !== null ? Math.min(30, Math.floor(stepTimeout * 0.15)) : 0;
  const blockSec = stepTimeout !== null ? Math.min(15, Math.floor(stepTimeout * 0.1)) : 0;
  const midpointSec = stepTimeout !== null && stepTimeout >= 600 ? Math.floor(stepTimeout * 0.5) : null;
  let midpointNotified = false;

  const clampedByCallId = new Map();
  let lastClamped = null;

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
    const hasExplicitTimeout = typeof requested === "number" && Number.isFinite(requested) && requested > 0;
    let effective = hasExplicitTimeout ? requested : fallback;
    if (hardMax !== null) {
      effective = Math.min(effective, hardMax);
    }
    if (rem !== null) {
      const budgetCap = Math.max(1, Math.min(rem - blockSec, Math.max(10, rem - reserveSec)));
      effective = Math.min(effective, budgetCap);
    }
    event.input.timeout = effective;

    const hasCallId = typeof event.toolCallId === "string" && event.toolCallId.length > 0;
    if (hasExplicitTimeout && hardMax !== null && requested > hardMax) {
      const info = { requested, effective, hardMax };
      if (hasCallId) {
        if (clampedByCallId.size >= 64) {
          clampedByCallId.delete(clampedByCallId.keys().next().value);
        }
        clampedByCallId.set(event.toolCallId, info);
      } else {
        lastClamped = info;
      }
    } else if (hasCallId) {
      clampedByCallId.delete(event.toolCallId);
    } else {
      lastClamped = null;
    }
  });

  pi.on("tool_result", async (event) => {
    const notes = [];
    if (event?.toolName === "bash") {
      let clamped = null;
      const hasCallId = typeof event.toolCallId === "string" && event.toolCallId.length > 0;
      if (hasCallId) {
        if (clampedByCallId.has(event.toolCallId)) {
          clamped = clampedByCallId.get(event.toolCallId);
          clampedByCallId.delete(event.toolCallId);
        }
      } else if (lastClamped !== null) {
        clamped = lastClamped;
        lastClamped = null;
      }
      if (clamped !== null) {
        notes.push(
          `[Timeout clamped: requested ${clamped.requested}s -> ${clamped.effective}s ` +
          `(sync cap ${clamped.hardMax}s; use tmux for longer jobs).]`
        );
      }
    }
    const rem = remainingSeconds();
    if (rem !== null && rem <= warnSec) {
      midpointNotified = true;
      notes.push(
        `[Time budget: ~${Math.max(0, rem)}s remaining before step timeout. ` +
        "Wrap up soon and return your final JSON object with all newly confirmed evidence.]"
      );
    } else if (rem !== null && !midpointNotified && midpointSec !== null) {
      const elapsedSec = Math.floor((Date.now() - startedAtMs) / 1000);
      if (elapsedSec >= midpointSec) {
        midpointNotified = true;
        const elapsedMin = Math.round(elapsedSec / 60);
        const leftMin = Math.max(1, Math.round(rem / 60));
        notes.push(
          `[Time check: ~${elapsedMin}m elapsed (~${leftMin}m left). ` +
          "Keep going if making concrete progress on an active lead/exploit; " +
          "if this surface shows no live signal or is already covered, wrap up and return your JSON Fact now.]"
        );
      }
    }
    if (notes.length === 0) return;
    const baseContent = Array.isArray(event?.content) ? event.content : [];
    return {
      content: [
        ...baseContent,
        {
          type: "text",
          text: "\n" + notes.join("\n"),
        },
      ],
    };
  });
}
