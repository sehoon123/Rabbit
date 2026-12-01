# Rabbit Pi SDK adapter boundary

This private Node package is the offline-tested Pi 1.6.0 sidecar boundary. Rabbit's local Python Execute path can launch it when an Execute-only Pi worker explicitly selects `pi_execute_backend: sdk`; the existing Pi CLI path remains the default, and Decide requires a separate Pi CLI worker/profile. Only a successful Python `finish_step` result defines domain success.

## Install and test

Node 22.19.0 or newer is required. The dependency and lock boundary are local to this directory; do not install or modify global Pi packages.

```sh
npm ci --ignore-scripts --no-audit --no-fund --offline
npm test
rm -rf node_modules
```

The suite contains 38 Node tests, including production subprocess, test-only local wire-shape, real-SDK no-redirect, teardown cleanup, real Pi-loop scripted-provider, and offline Commandcode model-loading coverage. `adapter.mjs` accepts no argv values. It reads bounded UTF-8 JSONL on stdin and writes protocol JSONL only on stdout.

The Python launcher constructs the allowlisted child environment before spawning Node; in-process scrubbing is defense in depth and cannot undo bootstrap behavior such as `NODE_OPTIONS`. Before sending `start`, the launcher verifies the exact `hello` protocol version, Pi package/version, and registry digest expected by its own build. It rejects any mismatch rather than negotiating or continuing.

Before the executable dynamically imports Pi, it captures a private protocol writer, disables ambient console/stdout/stderr writes, and replaces the process environment with this allowlist:

- `PI_API_KEY`
- Credential-free custom provider data: `PI_SDK_PROVIDER_CONFIG_JSON`
- OS/runtime: `PATH`, `HOME`, `TMPDIR`, `TMP`, `TEMP`, `LANG`, `LC_ALL`, `TZ`
- TLS: `SSL_CERT_FILE`, `SSL_CERT_DIR`, `NODE_EXTRA_CA_CERTS`
- proxy: upper- and lower-case `HTTP_PROXY`, `HTTPS_PROXY`, and `NO_PROXY`

Provider log and ambient credential variables are absent. Raw SDK and provider diagnostics are suppressed and never copied to stderr. `PI_API_KEY` is the only credential input. The Python launcher builds `PI_SDK_PROVIDER_CONFIG_JSON` from validated routing fields and excludes the key. The adapter writes that document to a mode `0600` file in its private temporary directory, loads it with `ModelRuntime`, and attempts to remove the directory during normal or caught-error finalization even if synchronous session teardown fails. A bounded-shutdown timeout, direct `process.exit()`, uncatchable process kill, or host crash can leave that temporary directory behind; no forced-exit cleanup guarantee is claimed.

## Protocol v1

The first record is `start`; later records are `tool_result` or `cancel`. Every object rejects unknown, missing, and duplicate JSON members. Complete LF-delimited lines are applied independently of pipe chunking, so a later bad line does not undo an earlier accepted line.

`start.budget_ms` is a relative integer execution budget from 1 through 3,600,000 milliseconds. The local timer starts as soon as the start record is accepted, before SDK loading or session setup. The Python dispatcher remains authoritative for its own absolute monotonic deadline. The 32 MiB total input cap is a transport cap, not an execution/result budget; a future Python bridge must choose budgets that fit both JSON/base64 framing and Python's result limits.

`request_id` is child-local transport correlation only and restarts in each child. It is not a durable recovery or write-commit identifier. Provider tool IDs are replaced at the boundary with bounded SHA-256-derived IDs. A future Python bridge must map those IDs to its bounded stable call-ID/recovery scheme and must not infer that a write did not commit from EOF or a missing response.

Successful results are accepted only when they match Python `ToolResult` semantics:

- `capture_local_observation`: a keyed Artifact with canonical ID plus exact returned bytes whose decoded length and SHA-256 match metadata, with no Fact or Step and `terminate: false`.
- `publish_observation`: matching Artifact metadata (including Python-canonicalized media type and a non-null registration key) and a Fact, with no Step, bytes, or terminate flag.
- `publish_artifact_observation`: only the linked Fact, with no Artifact, Step, or bytes and `terminate: false`.
- `finish_step`: a Step whose outcome Fact matches the requested ID and `terminate: true`, with no unrelated fields.
- `read_artifact`: the requested Artifact with a null registration key and canonical base64 whose decoded length and SHA-256 match metadata, including zero bytes.
- refusals/uncertain results may carry only the partial Artifact metadata Python can produce for publish/read, never unrelated refs, bytes, or termination.

A validated finish is latched. Later managed calls are fenced locally with terminating results, earlier sequential sibling results are also marked terminating, and Pi ends the batch without another provider turn. This adapter terminal `domain_finished` is distinct from lifecycle `agent_settled`; neither is a substitute for the durable Python/domain decision.

The adapter emits exactly one terminal record with an allowlisted outcome and `exit_code`. `domain_finished` and ordinary `session_ended` use zero; cancellation, deadline, provider error, protocol/input/output failure, and unexpected EOF use nonzero. A zero process exit requires the terminal record itself to be written and flushed. Assistant `message_end` supplies authoritative usage and an allowlisted stop category; provider text is never forwarded.

Protocol stdout is sensitive: `tool_call.arguments` contains raw model-provided data and may contain evidence or secrets. Launchers must not log, mirror, or attach it to ordinary diagnostics without an explicit redaction boundary.

Output is bounded per frame, globally, and while queued. Writes honor backpressure. Forced cancellation, deadline, protocol, provider, and output failures abort queued ordinary frames; ordinary session completion instead closes new admission and drains every accepted event in order before its terminal. Teardown/event drain and terminal delivery each receive a separate finite grace period, so hung teardown does not consume the opportunity to report the original outcome. Oversize output, a closed/broken pipe, or terminal drain timeout terminates the adapter rather than becoming a model-visible retry. Finalization pauses stdin, removes listeners, bounds session teardown and writer destruction, and flushes protocol output before executable exit, including when the parent keeps stdin open.

Protocol v1 is an exact wire contract. Any incompatible change to framing, fields, validation, ordering, or terminal semantics requires a protocol version bump and corresponding launcher handshake update.

## Registry parity

`registry.json` and `test/fixtures/start.json` are generated from Python's `DEFAULT_TOOL_REGISTRY`; they are not separate schema authorities. Regenerate and verify them after an intentional registry change:

```sh
cd cairn
uv run python pi-sdk/generate_start_fixture.py
uv run pytest -q tests/cairn_y_core/test_pi_sdk_node_boundary.py
cd pi-sdk && npm test
```

The adapter compares every received tool schema and the registry digest with that generated, non-secret boundary before creating a Pi session. The generated files must be reviewed and committed with the Python registry change.

## Provider and model boundary

Protocol v1 accepts either a built-in Pi 1.6.0 provider and model or the explicit `PI_SDK_CUSTOM_PROVIDER: commandcode-v1` profile. All custom route fields, the provider/model, and `PI_API_KEY` must be declared in that SDK worker's own `env`; route inheritance from `common_env` is rejected. Only `PI_API_KEY` may use an environment placeholder. Provider/model/route/header/limit metadata must be literal so a credential cannot be expanded into `models.json`.

The Commandcode profile fixes the isolated provider name `PI_PROVIDER: rabbit-commandcode`, `PI_BASE_URL: https://api.commandcode.ai/provider/v1`, `PI_PROVIDER_API: openai-completions`, bearer auth, and the sole header `x-cmd-zdr: 1`. The Rabbit-prefixed provider name cannot select a Pi built-in catalog route. Normal parsing accepts only the fixed HTTPS endpoint. Numeric loopback HTTP (`127.0.0.1` or `[::1]`, never a hostname) is reachable solely through an explicit in-process test option that the production executable and dispatcher YAML never select. URL credentials, raw or parsed query strings/fragments, redirects, cross-origin/path requests, unknown model fields, alternate headers, and provider-name collisions are rejected. Requests are pinned to the configured origin and exact `/chat/completions` path with redirect following disabled, so a 3xx response cannot replay the API key or body to another origin.

A custom model uses fixed compatibility settings for Commandcode: no `store`, no developer role, no reasoning-effort field, and `max_tokens` rather than `max_completion_tokens`. `PI_MODEL_CONTEXT_WINDOW` defaults to 128,000. `PI_MODEL_MAX_TOKENS` defaults to 16,384 and cannot exceed the context window. These limits are custom-profile fields; built-in SDK workers do not opt into custom routing by setting them alone. The provider name, model ID, route, limits, and headers must match at both the Python and Node boundaries. The adapter never falls back to another provider or model.

Worker startup checks verify Node, the pinned Pi package, and the generated registry metadata. They make no provider request. A startup pass does not prove that the endpoint accepts the key or model.

## Current Python boundary and deliberate limits

The Python bridge owns strict JSONL decoding, stable Rabbit call IDs, the existing `ToolDispatcher`, a persistent dispatcher-owned recovery store, relative child budget, cancellation/deadline, and bounded TERM→KILL/reap. It passes no Cairn client, internal token, database path, or ambient credential environment to Node. Protocol stdout and raw stderr are not logged.

This unit does not implement `cleanup_confirmed`, cleanup lifecycle recovery, Windows Job Objects, SDK session restart, Docker SDK execution, or a performance claim. `reaped` and drained-pipe observations may be recorded in the local `ProcessResult`, but `processes_remaining` stays unknown and no cleanup certainty is produced. A clean adapter exit means only that the sidecar protocol or session ended. Only a successful Python `finish_step` result establishes Rabbit domain completion.
