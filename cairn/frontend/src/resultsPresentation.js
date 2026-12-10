export function findingType(description) {
  const lower = String(description || "").toLowerCase();
  if (lower.includes("injection") || lower.includes("sqli")) return "injection";
  if (lower.includes("credential") || lower.includes("password") || lower.includes("carlos")) return "credential";
  if (lower.includes("xxe") || lower.includes("ssrf")) return "xxe";
  if (lower.includes("admin") || lower.includes("jwt")) return "privilege";
  if (lower.includes("fingerprint") || lower.includes("\uc9c0\ubb38")) return "recon";
  return "observation";
}

export function findingText(description) {
  const text = String(description || "");
  const body = text.slice(80);
  return {
    title: text.slice(0, 80),
    body,
    preview: body.slice(0, 150),
    canExpand: body.length > 150,
  };
}
