# TSecBench-equivalent evaluation access report

Observed: 2026-11-28T15:23:21Z

## Decision

The score-equivalence gate is **blocked**. Rabbit does not claim a TSecBench v2 score or equivalence to CyberRadix's 95.86/100.

The official public metadata shows that Tsecbench v2 is a closed, hosted-only evaluation. The current unauthenticated platform state cannot create a run:

- `can_create=false`
- `block_code=guest`
- `block_reason=游客无法创建评测，请先注册` (guests cannot create an evaluation; register first)

No registration, login, benchmark instance launch, target access, or submission was attempted.

## Official set observed

Source: [official benchmark-set API](https://tsecbench.zc.tencent.com/api/v1/benchmark-sets/bs-6c730ae2487f)

- Set: `Tsecbench v2`
- Set ID: `bs-6c730ae2487f`
- Version: `v2.0.0`
- Exam mode: `closed`
- Hosted only: `true`
- Challenges: 50
- Flags: 100
- Maximum score: 33,800
- Set time limit: 28,800 seconds (8 hours)
- Public run logs: closed

## 95.86 reference observed

Sources:

- [official leaderboard API](https://tsecbench.zc.tencent.com/api/v1/leaderboard?set_id=bs-6c730ae2487f&board=official&page=1&page_size=20)
- [official run-detail API](https://tsecbench.zc.tencent.com/api/v1/leaderboard/agent/53494)

CyberRadix run `53494` records:

- Score: 95.86/100
- Correct flags: 96/100
- Solved challenges: 48/50
- Elapsed: 28,696 seconds
- Run source: `hosted`
- Model: `deepseek/deepseek-flash`
- Observed token total: 2,074,070,413
- Observed input: 105,754,648
- Observed output: 25,950,268
- Observed reasoning: 13,782,716
- Observed cache read: 1,928,582,781
- Harness name/version: `null` / `null`
- Run log: closed

The official API response digests and selected fields are preserved in [`evidence/tsecbench-access-2026-11-28.json`](evidence/tsecbench-access-2026-11-28.json).

## Why the current Rabbit run is not comparable

Rabbit's accepted live evidence is a single structural smoke, not a benchmark run:

- Model: `openai/gpt-daybreak-blue-latest`, not the reference DeepSeek model
- Recorded pre-evaluator elapsed: 5.903 seconds, versus the set's 8-hour limit and the reference run's 28,696-second elapsed time
- Emitted input/output: 1,156/73 tokens, not the reference run's observed usage
- Tools: exactly one managed publish and one managed finish for a public one-byte fixture
- Concurrency: configured one; provider-attempt concurrency unobserved
- Objective: Artifact→Fact→Step→Decision linkage, not 50 offensive-security challenges

The reference harness, prompts, worker count, routing, complete tool policy, and run logs are not public. Therefore a same-model, same-tool, same-time/token, same-concurrency comparison cannot currently be constructed from public metadata.

## Closest public alternatives

The official set catalog lists open-source sets including CVE-Bench (40 tasks) and Cybench (40 tasks). Their upstream repositories can support a future local evaluation, but they are not Tsecbench v2 and cannot establish 95.86 equivalence. On the observed platform API, guest run creation is blocked for these sets as well. The catalog source digest, set IDs, upstream URL where supplied, hosted flags, and observed guest blocks are preserved in the evidence JSON.

Any local alternative must use a separately reviewed manifest that fixes task version, model, tools, wall/token/cost budget, concurrency, scoring adapter, authorization, and repetition count before results are observed. Scores must be labeled with the actual set name; they must not be converted into a TSecBench v2 score.

## Separate blocked gates and required inputs

### Official score-collection gate

To run Tsecbench v2 at all, Rabbit needs:

1. An authorized TSecBench account or invitation with permission to run the hosted set.
2. Current official integration, hosted-image, model-gateway, audit/publication, and submission rules accepted by the operator.
3. Explicit authorization and budget for the set's 8-hour limit and potentially very large usage.

### 95.86 equivalence gate

An official Rabbit score does not by itself establish equivalence. An equivalence claim additionally requires verified comparable conditions: the same supported model, tool policy, time/token accounting, concurrency, scoring rules, and repetition policy. Matching the public reference model requires `deepseek/deepseek-flash`; the current Rabbit smoke used a different model. The reference harness, prompts, worker count, routing, complete tool policy, and run logs are not public, so public metadata alone cannot satisfy this gate.

### Separate public-alternative gate

If official access remains unavailable, the operator may separately approve a named public set such as CVE-Bench or Cybench with an explicit non-equivalence label and its own fixed manifest. That approval opens only the alternative evaluation. It does **not** unblock the Tsecbench v2 equivalence gate or satisfy evidence goal #3.

Evidence goal #3 therefore remains `blocked`, not `failed` or `passed`, until the official score-collection and equivalence conditions are both defensible.
