function clientMessageError(messageKey, messageParams = {}) {
  const error = new Error();
  error.messageKey = messageKey;
  error.messageParams = messageParams;
  return error;
}

export async function apiRequest(path, options = {}) {
  const {
    method = "GET",
    body,
    headers = {},
    receiptBacked = false,
    timeoutMs = null,
  } = options;
  const signal = timeoutMs === null ? undefined : AbortSignal.timeout(timeoutMs);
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
    } catch {
      signal?.throwIfAborted();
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
    payload = await response.text().catch(() => {
      signal?.throwIfAborted();
      return "";
    });
  }

  if (!response.ok) {
    const detail = payload?.detail ?? payload?.message ?? payload;
    const message =
      typeof detail === "string"
        ? detail
        : detail?.message || JSON.stringify(detail || {});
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
    if (text) throw new Error(text);
    const error = clientMessageError("api.downloadFailed", { status: response.status });
    error.status = response.status;
    throw error;
  }
  const blob = await response.blob();
  const disposition = response.headers.get("content-disposition") || "";
  const match = disposition.match(/filename\*?=(?:UTF-8'')?"?([^";]+)"?/i);
  const filename = match ? decodeURIComponent(match[1]) : fallbackName;
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}
