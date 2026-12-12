function clientMessageError(messageKey, messageParams = {}, cause) {
  const error = new Error(cause?.message, { cause });
  error.messageKey = messageKey;
  error.messageParams = messageParams;
  return error;
}

function formatErrorDetail(detail) {
  if (typeof detail === "string") return detail.trim();
  if (Array.isArray(detail)) {
    return detail
      .map((entry) => {
        if (typeof entry === "string") return entry;
        if (entry && typeof entry === "object") {
          const loc = Array.isArray(entry.loc) ? entry.loc.join(".") : "";
          const msg = entry.msg || entry.message || "";
          if (loc && msg) return `${loc}: ${msg}`;
          if (msg) return String(msg);
        }
        return JSON.stringify(entry);
      })
      .filter(Boolean)
      .join("; ");
  }
  if (detail && typeof detail === "object") {
    if (typeof detail.message === "string" && detail.message.trim()) {
      return detail.message.trim();
    }
    const keys = Object.keys(detail);
    return keys.length ? JSON.stringify(detail) : "";
  }
  return "";
}

function parseContentDispositionFilename(disposition, fallbackName) {
  if (!disposition) return fallbackName;
  const extMatch = disposition.match(/filename\*\s*=\s*(?:UTF-8''|utf-8'')?"?([^";\r\n]+)"?/i);
  if (extMatch && extMatch[1]) {
    try {
      return decodeURIComponent(extMatch[1].trim());
    } catch {
      return extMatch[1].trim();
    }
  }
  const plainMatch = disposition.match(/filename\s*=\s*"([^"\r\n]+)"|filename\s*=\s*([^;\r\n]+)/i);
  const raw = plainMatch ? (plainMatch[1] || plainMatch[2] || "").trim() : "";
  if (!raw) return fallbackName;
  try {
    return decodeURIComponent(raw);
  } catch {
    return raw;
  }
}

export async function apiRequest(path, options = {}) {
  const { timeoutMs } = options;
  if (timeoutMs == null) return fetchPayload(path, options);

  let signal, timer;
  if (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function") {
    signal = AbortSignal.timeout(timeoutMs);
  } else {
    const controller = new AbortController();
    signal = controller.signal;
    timer = setTimeout(() => controller.abort(), timeoutMs);
  }
  try {
    return await fetchPayload(path, options, signal);
  } catch (error) {
    if (signal.aborted) throw clientMessageError("api.readTimedOut", {}, error);
    throw error;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

async function fetchPayload(path, { method = "GET", body, headers = {}, receiptBacked = false }, signal) {
  const response = await fetch(path, {
    method,
    credentials: "same-origin",
    signal,
    headers: {
      ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
      ...headers,
    },
    body: body !== undefined ? JSON.stringify(body) : undefined,
  });

  if (response.status === 204) {
    return null;
  }

  const contentType = response.headers.get("content-type") || "";
  const mediaType = contentType.split(";", 1)[0].trim().toLowerCase();
  let payload;
  if (mediaType === "application/json" || mediaType.endsWith("+json")) {
    try {
      payload = await response.json();
    } catch (readError) {
      if (signal?.aborted) throw readError;
      if (response.ok) {
        const error = clientMessageError(
          receiptBacked ? "api.incompleteReceipt" : "api.incompleteUncertain",
        );
        error.status = response.status;
        error.uncertain = true;
        throw error;
      }
      payload = null;
    }
  } else {
    payload = await response.text().catch((error) => {
      if (signal?.aborted) throw error;
      return "";
    });
  }

  if (!response.ok) {
    const detail = payload?.detail ?? payload?.message ?? payload;
    const message = formatErrorDetail(detail);
    const error = new Error(message || `HTTP ${response.status}`);
    error.status = response.status;
    error.payload = payload;
    throw error;
  }

  return payload;
}

export async function downloadFromApi(path, fallbackName = "rabbit-export.md") {
  const response = await fetch(path, { credentials: "same-origin" });
  if (!response.ok) {
    const text = await response.text().catch(() => "");
    let message = "";
    if (text) {
      try {
        const parsed = JSON.parse(text);
        message = formatErrorDetail(parsed?.detail ?? parsed?.message ?? parsed);
      } catch {
        message = text.trim();
      }
    }
    if (message) {
      const error = new Error(message);
      error.status = response.status;
      throw error;
    }
    const error = clientMessageError("api.downloadFailed", { status: response.status });
    error.status = response.status;
    throw error;
  }
  const blob = await response.blob();
  const disposition = response.headers.get("content-disposition") || "";
  const filename = parseContentDispositionFilename(disposition, fallbackName);
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
