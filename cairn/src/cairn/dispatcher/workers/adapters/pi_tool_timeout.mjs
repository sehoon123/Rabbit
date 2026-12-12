// Explicitly loaded by Cairn; sets a sensible default timeout when the model
// omits one, without clamping explicit model-requested timeouts below what
// long-running pentest scans (nmap, ffuf, nuclei, sqlmap, hashcat) need.
export default function registerBashTimeout(pi) {
  const defaultTimeout = 300;
  const configuredDefault = Number(process.env.CAIRN_BASH_TIMEOUT_SECONDS ?? defaultTimeout);
  const fallback = Number.isFinite(configuredDefault) && configuredDefault > 0
    ? configuredDefault
    : defaultTimeout;
  const configuredMax = Number(process.env.CAIRN_BASH_TIMEOUT_MAX_SECONDS);
  const hardMax = Number.isFinite(configuredMax) && configuredMax > 0 ? configuredMax : null;

  pi.on("tool_call", async (event) => {
    if (event.toolName !== "bash") return;
    if (!event?.input || typeof event.input !== "object") return;
    const requested = event.input.timeout;
    let effective = typeof requested === "number" && Number.isFinite(requested) && requested > 0
      ? requested
      : fallback;
    if (hardMax !== null) {
      effective = Math.min(effective, hardMax);
    }
    event.input.timeout = effective;
  });
}
