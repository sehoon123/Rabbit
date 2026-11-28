const sentinel = process.env.TEST_SENTINEL ?? "offline-provider-sentinel";
const mode = process.env.TEST_OFFLINE_PROVIDER_MODE ?? "error";

if (process.env.TEST_TERMINAL_WRITE_FAILURE === "1") {
  const write = process.stdout.write.bind(process.stdout);
  process.stdout.write = (chunk, encoding, callback) => {
    let record;
    try { record = JSON.parse(Buffer.from(chunk).toString("utf8")); } catch { record = null; }
    if (record?.type === "terminal") {
      const done = typeof encoding === "function" ? encoding : callback;
      const error = new Error("terminal EPIPE");
      error.code = "EPIPE";
      done?.(error);
      return true;
    }
    return write(chunk, encoding, callback);
  };
}

const event = (type, value) => `event: ${type}\ndata: ${JSON.stringify(value)}\n\n`;

globalThis.fetch = async (_input, init) => {
  if (mode !== "success") {
    return new Response(
      JSON.stringify({ type: "error", error: { type: "offline_test", message: sentinel } }),
      { status: 500, headers: { "content-type": "application/json" } },
    );
  }

  const request = JSON.parse(init.body);
  const body = [
    event("message_start", { type: "message_start", message: {
      id: "offline-message", type: "message", role: "assistant", model: request.model,
      content: [], stop_reason: null, stop_sequence: null,
      usage: { input_tokens: 4, output_tokens: 0 },
    } }),
    event("content_block_start", { type: "content_block_start", index: 0, content_block: {
      type: "tool_use", id: "offline-finish", name: "finish_step", input: {},
    } }),
    event("content_block_delta", { type: "content_block_delta", index: 0, delta: {
      type: "input_json_delta", partial_json: '{"outcome_fact_id":"fact-1"}',
    } }),
    event("content_block_stop", { type: "content_block_stop", index: 0 }),
    event("message_delta", { type: "message_delta", delta: { stop_reason: "tool_use", stop_sequence: null },
      usage: { output_tokens: 2 } }),
    event("message_stop", { type: "message_stop" }),
  ].join("");
  return new Response(body, { status: 200, headers: { "content-type": "text/event-stream" } });
};

setTimeout(() => console.log(sentinel), 25);
