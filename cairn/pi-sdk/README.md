# Rabbit Pi SDK adapter boundary

This private Node package is the offline-tested Pi 1.6.0 sidecar boundary. It does not connect Rabbit's Python Execute path yet and it does not define domain success. The existing Pi CLI path remains the runtime baseline.

## Install and test

Node 22.19.0 or newer is required. The dependency and lock boundary are local to this directory; do not install or modify global Pi packages.

```sh
npm ci --ignore-scripts --no-audit --no-fund --offline
npm test
rm -rf node_modules
```

`adapter.mjs` accepts no argv values. It reads bounded UTF-8 JSONL on stdin, writes protocol JSONL only on stdout, and limits diagnostics to stderr. `PI_API_KEY` is the sole credential input. No provider call is made by the tests.

## Registry parity

`registry.json` and `test/fixtures/start.json` are generated from Python's `DEFAULT_TOOL_REGISTRY`; they are not separate schema authorities. Regenerate and verify them after an intentional registry change:

```sh
cd cairn
uv run python pi-sdk/generate_start_fixture.py
uv run pytest -q tests/cairn_y_core/test_pi_sdk_node_boundary.py
cd pi-sdk && npm test
```

The adapter compares every received tool schema and the registry digest with that generated, non-secret boundary before creating a Pi session. The generated files must be reviewed and committed with the Python registry change.

## Deliberate limits

This unit contains no Python process bridge, provider smoke, evaluator, cleanup supervision, Windows integration, server/domain schema change, or performance claim. A clean adapter exit means only that the sidecar protocol/session ended; only a successful Python `finish_step` result can later establish Rabbit domain completion.
