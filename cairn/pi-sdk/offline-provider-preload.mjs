const sentinel = process.env.TEST_SENTINEL ?? "offline-provider-sentinel";

globalThis.fetch = async () => new Response(
  JSON.stringify({ type: "error", error: { type: "offline_test", message: sentinel } }),
  { status: 500, headers: { "content-type": "application/json" } },
);

setTimeout(() => console.log(sentinel), 25);
