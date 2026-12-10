export function formatSessionDuration(totalSeconds) {
  if (totalSeconds === null || totalSeconds === undefined || !Number.isFinite(Number(totalSeconds))) return "—";
  const seconds = Math.max(0, Math.floor(Number(totalSeconds)));
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const remainder = seconds % 60;
  if (hours) return `${hours}h ${minutes}m`;
  if (minutes) return `${minutes}m ${remainder}s`;
  return `${remainder}s`;
}

export function formatSessionClock(timestamp) {
  if (!timestamp) return "--:--:--";
  const parsed = new Date(timestamp);
  if (Number.isNaN(parsed.getTime())) return "--:--:--";
  return new Intl.DateTimeFormat(undefined, {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  }).format(parsed);
}

export function sessionPhaseView(session, localAgeSeconds = 0) {
  if (session?.stalled) return { label: "STALLED", tone: "stalled" };
  if (session?.phase === "tool_running") return { label: "RUNNING", tone: "running" };
  if (session?.phase === "thinking") return { label: "THINKING", tone: "thinking" };
  return { label: "IDLE", tone: "idle" };
}

export function buildWorkerSessionRows(events = []) {
  const resultByCall = new Map();
  for (const event of events) {
    if ((event.kind === "tool_result" || event.kind === "error") && event.toolCallId) {
      resultByCall.set(event.toolCallId, event);
    }
  }

  const rows = [];
  for (const event of events) {
    if ((event.kind === "tool_result" || event.kind === "error") && event.toolCallId && resultByCall.has(event.toolCallId)) {
      const hasCall = events.some((candidate) => candidate.kind === "tool_call" && candidate.toolCallId === event.toolCallId);
      if (hasCall) continue;
    }

    if (event.kind === "tool_call") {
      const result = resultByCall.get(event.toolCallId) || null;
      const previous = rows.at(-1);
      if (previous?.kind === "tool_pair" && previous.command === event.command) {
        previous.count += 1;
        previous.latestTimestamp = result?.timestamp || event.timestamp;
        previous.call = event;
        previous.result = result;
        previous.id = event.id;
        continue;
      }
      rows.push({
        id: event.id,
        kind: "tool_pair",
        timestamp: event.timestamp,
        latestTimestamp: result?.timestamp || event.timestamp,
        command: event.command,
        count: 1,
        call: event,
        result,
      });
      continue;
    }

    rows.push({ ...event, count: 1 });
  }
  return rows;
}

export function progressDelta(previous, current) {
  if (!previous || !current) return null;
  if (previous.total !== current.total || current.done < previous.done) {
    return { status: "reset", delta: current.done - previous.done };
  }
  const delta = current.done - previous.done;
  return { status: delta > 0 ? "advancing" : "unchanged", delta };
}
