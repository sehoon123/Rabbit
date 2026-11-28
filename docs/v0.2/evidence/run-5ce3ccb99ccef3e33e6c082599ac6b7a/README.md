# Actual-provider structural smoke evidence

This directory contains the public, redacted files from one authorized Rabbit structural smoke run.

## Run identity

- Run: `run-5ce3ccb99ccef3e33e6c082599ac6b7a`
- Source: `278f0cb6fc6493fc81ac073a4ab058def1d03c06`
- Provider/model: `openai/gpt-daybreak-blue-latest`
- Integration: Python bridge → pinned Node Pi SDK 1.6.0
- Provider sessions: exactly one; no automatic retry

## Declared observational caps

- Wall: 120,000 ms
- Input: 20,000 tokens
- Output: 4,000 tokens
- Cost: 250,000 µUSD ($0.25)
- Managed calls: 2
- Managed bytes: 1
- Concurrency: 1

These are observational caps, not provider-side hard stops. Hidden or already in-flight attempts may not be represented. `provider_usage_all_attempts` is therefore `false`.

## Verified result

The provider session made exactly two managed calls:

1. `publish_observation` stored one 1-byte managed Artifact and execution-owned Fact `f001`.
2. `finish_step` finished Step `s001` with that same Fact.

The next immutable Decision horizon was:

- finish K/P/E: `1/2/5`
- next Decision K/P/E: `1/2/6`

The independent credential-free evaluator returned:

- verdict: `accepted`
- solved: `true` for this exact structural objective only
- reason: `evidence_match`
- linkage verified: `true`
- recorded pre-evaluator elapsed time: 5,903 ms

Observed provider usage:

- input: 1,156 tokens
- cache input: 0 tokens
- output: 73 tokens
- SDK-calculated cost: 6,084 µUSD ($0.006084)
- provider retries observed: 0

A second evaluator subprocess evaluated the same frozen files without another provider call and produced byte-identical `result.json`.

Fresh scratch-state postconditions were one Artifact, one execution-owned Fact, one finished Step, one succeeded Execute, one next claimed Decision, two charged tool calls, one charged Artifact byte, zero charged result bytes, and three confirmed tool stages. `cleanup_confirmed` remained false/unknown.

## Files

- `manifest.json`: pre-provider source, bundle, model, and budget commitments.
- `trace.json`: redacted managed-call and Artifact→Fact→Step→Decision linkage.
- `pins.json`: retained manifest, trace, and private evidence-bundle digests.
- `result.json`: deterministic evaluator verdict.
- `summary.json`: redacted lifecycle and emitted-usage summary.

Private evidence bytes, immutable snapshot bytes, SQLite databases, workspace paths, internal tokens, OAuth bearer, raw prompt, model prose, and raw tool arguments are not included.

This run is not a benchmark, semantic task score, solve-rate measurement, cleanup proof, all-attempt accounting proof, provider reliability claim, or TSecBench result.
