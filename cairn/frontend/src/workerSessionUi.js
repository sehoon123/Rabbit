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

export function formatSessionBytes(bytes) {
  if (bytes === null || bytes === undefined || !Number.isFinite(Number(bytes)) || Number(bytes) < 0) return null;
  const value = Number(bytes);
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / (1024 * 1024)).toFixed(2)} MB`;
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

const TERMINAL_EXECUTION_STATUSES = new Set(["succeeded", "failed", "expired", "cancelled"]);

export function isSessionActive(session, initialStatus = null) {
  if (session && typeof session.is_active === "boolean") {
    return session.is_active;
  }
  if (session?.execution_status && TERMINAL_EXECUTION_STATUSES.has(session.execution_status)) {
    return false;
  }
  if (!session && initialStatus && TERMINAL_EXECUTION_STATUSES.has(initialStatus)) {
    return false;
  }
  return true;
}

export function sessionPhaseView(session, localAgeSeconds = 0) {
  if (session?.stalled) return { label: "STALLED", tone: "stalled" };
  if (session?.phase === "starting") return { label: "STARTING", tone: "thinking" };
  if (session?.phase === "tool_running") return { label: "RUNNING", tone: "running" };
  if (session?.phase === "thinking") return { label: "THINKING", tone: "thinking" };
  if (session?.phase === "completed") return { label: "COMPLETED", tone: "idle" };
  if (session?.phase === "failed") return { label: "FAILED", tone: "error" };
  if (session?.phase === "expired") return { label: "EXPIRED", tone: "stalled" };
  if (session?.phase === "cancelled") return { label: "CANCELLED", tone: "muted" };
  return { label: "IDLE", tone: "idle" };
}

export function formatToolArguments(argumentsValue) {
  if (argumentsValue === null || argumentsValue === undefined) return "";
  if (typeof argumentsValue === "string") return argumentsValue;
  if (typeof argumentsValue === "object" && !Array.isArray(argumentsValue)) {
    const keys = Object.keys(argumentsValue);
    if (keys.length === 1 && keys[0] === "command" && typeof argumentsValue.command === "string") {
      return argumentsValue.command;
    }
    try {
      return JSON.stringify(argumentsValue, null, 2);
    } catch {
      return String(argumentsValue);
    }
  }
  return String(argumentsValue);
}

export function sessionEndpointUrl({
  projectId = null,
  executionId = null,
  workerName = null,
  stepId = null,
  executionKind = null,
  limit = 500,
} = {}) {
  if (projectId && executionId) {
    const params = new URLSearchParams();
    if (limit) params.set("limit", String(limit));
    return `/api/projects/${encodeURIComponent(projectId)}/executions/${encodeURIComponent(executionId)}/session?${params.toString()}`;
  }
  const params = new URLSearchParams();
  if (limit) params.set("limit", String(limit));
  if (projectId) params.set("project_id", projectId);
  if (stepId) params.set("step_id", stepId);
  if (executionKind) params.set("kind", executionKind);
  const query = params.toString();
  return `/api/workers/${encodeURIComponent(workerName || "")}/session${query ? `?${query}` : ""}`;
}

export function sessionRawJsonlUrl({ projectId = null, executionId = null, download = false } = {}) {
  if (!projectId || !executionId) return null;
  const suffix = download ? "?download=1" : "";
  return `/api/projects/${encodeURIComponent(projectId)}/executions/${encodeURIComponent(executionId)}/session.jsonl${suffix}`;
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
