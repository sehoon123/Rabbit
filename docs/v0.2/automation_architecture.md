# Rabbit automation architecture

This is the implementation contract for evidence-measured Rabbit automation. Labels distinguish support from design:

- **[PUBLIC]** directly supported by the supplied public Cairn/Cairn_Y/CyberRadix research; it does not disclose private implementation details.
- **[REPO]** observed in Rabbit at source revision `07dc6afc8247e8035d953fd12d4026023dcc6d6c`.
- **[HYPOTHESIS]** a possible performance improvement that remains feature-flagged until measured.
- **[ASSUMPTION]** a chosen contract that must be validated during implementation.

## Usage (caller's view)

Callers use three domain interfaces. They do not coordinate SQLite revisions, mutation endpoints, Pi wire events, tool replay, or evaluator credentials.

### Run a measured objective

```python
manifest = OfflineRunManifest.load(path)
objective = objective_registry.open(manifest.objective, manifest.seed)

result = ExperimentRunner(
    automation=RabbitAutomation.from_manifest(manifest),
    recorder=RunRecorder(output_dir),
).run(manifest, objective)

assert result.manifest_digest == manifest.digest
# `solved` comes only from objective.evaluate/finalize.
```

The runner provisions a fresh authorized fixture, creates the Rabbit Project, enforces the declared wall budget, obtains an external verdict, tears the fixture down, and writes a redacted result. The generic solver never sees the expected flag/proof or adapter credentials.

### Decide from one immutable snapshot

Proposed replacement shape for the orchestration in `dispatcher/tasks/decide.py`:

```python
claim = automation.claim_decision(project_id, actor_id, claim_key)
if claim is None:
    return "no_work"

plan = decision_runner.run(
    claim.input,
    backend=session_backends.for_mode(run_profile.pi_integration),
    context_mode=run_profile.context_mode,
)
return automation.apply_plan(claim.identity, plan, commit_key)
```

`claim.input` is persisted and immutable. `apply_plan` is one bounded transaction and acknowledges only the knowledge revision in that input. The caller cannot refresh the snapshot during the session or issue a prefix of Step/Goal mutations. Once the dispatcher durably journals an exact PlanDelta/key, Server capacity, invalid stored history, or prospective projection failures quarantine that same body/key for attention; only genuinely invalid model references/graph changes or actual stale authority enter the release path.

### Execute and publish evidence

Proposed replacement shape for the model/process portion of `dispatcher/tasks/execute.py`:

```python
claim = automation.claim_step(project_id, step_id, actor_id, claim_key)
outcome = execution_runner.run(
    claim.input,
    backend=session_backends.for_mode(run_profile.pi_integration),
    tools=tool_dispatcher.for_execution(claim.identity),
)
return automation.finish_step(claim.identity, outcome, commit_key)
```

An Execute may call `publish_observation` zero or more times while running. Its finish references exactly one existing Fact produced by that execution **or** atomically creates one final Fact. It never duplicates a live result merely to close the Step.

## Problem

**[REPO]** Rabbit already has canonical FastAPI/SQLite Fact/Goal/Step/Finding state, K/P/E revision columns, execution fencing, receipts, events, artifacts, a Python dispatcher, and useful per-Step recovery. The score-critical loop is still difficult to measure and loosely revisioned: Decide reads Project detail and export separately, applies mutations through sequential HTTP calls, and the scheduler relies on process-local checkpoints; Execute parses one terminal response; the model receives the full graph; Pi is a terminal CLI subprocess; and cap-based concurrency has no dependency or target-resource model. **[PUBLIC]** The target principles are externalized state, one short serial Decide over a clean snapshot, parallel Execute activities, intermediate observations, and controller state as truth. The design must add those properties without moving scheduling or durable state into Pi, without a rewrite, and without attributing public CyberRadix results to undisclosed prompts, routing, worker counts, or code.

## Shape

### Recommended architecture

```text
ExperimentRunner ── ObjectiveAdapter / external evaluator
       │
       ▼
FastAPI AutomationState ── SQLite graph, K/P/E, receipts, evidence
       ▲
       │ domain commands
Python Dispatcher ── admission policy ── DecisionRunner
       │
       └── ExecutionRunner ── SessionBackend(managed_cli | sdk)
                       ▲                 │ normalized events only
                       │                 ▼
                 ToolDispatcher ◄── optional one-session Node sidecar
```

The load-bearing loop is:

1. The Server atomically persists one immutable Decision input and identity.
2. Decide returns one bounded `PlanDelta`; the Server validates and applies all or none.
3. Apply acknowledges the input knowledge revision, never the current revision.
4. Independent ready Steps execute in parallel under explicit dependency/resource constraints.
5. Execute may commit live evidence-linked Facts and then one terminal Fact reference/creation.
6. New Facts schedule a later Decide from an unconsumed revision; they do not mutate an in-flight input.
7. An objective adapter, not model prose or Rabbit Project status, decides benchmark success.

### Core types

The sketches are transport-neutral domain types. HTTP bodies, SQLite rows, Pi JSONL, and SDK messages stay private to adapters.

```python
@dataclass(frozen=True, slots=True)
class Revision:
    knowledge: int
    planning: int
    event: int

@dataclass(frozen=True, slots=True)
class SnapshotRef:
    project_id: str
    project_epoch: int
    revision: Revision
    sha256: str

@dataclass(frozen=True, slots=True)
class DecisionInput:
    identity: "DecisionIdentity"
    snapshot: SnapshotRef
    graph: "ProjectGraph"

@dataclass(frozen=True, slots=True)
class StepProposal:
    client_key: str
    goal_id: str
    source_fact_ids: tuple[str, ...]
    after_step_ids: tuple[str, ...]
    resources: tuple["ResourceRequest", ...]
    description: str
    stop_condition: str
    priority: int

@dataclass(frozen=True, slots=True)
class PlanDelta:
    basis: SnapshotRef
    new_steps: tuple[StepProposal, ...] = ()
    step_updates: tuple["StepUpdate", ...] = ()
    subgoal_changes: tuple["SubgoalChange", ...] = ()
    completion: "GoalCompletion | None" = None
```

Boundary validation limits operation and text sizes, requires all referenced Facts/Goals/Steps in the snapshot, rejects cyclic same-delta dependencies and unknown resource keys, and prevents updates to claimed/terminal Steps. Completion is exclusive with graph mutations. A no-op is accepted only when useful work remains or the typed result records a bounded terminal limitation; silent empty-frontier stalls are rejected.

```python
@dataclass(frozen=True, slots=True)
class ObservationDraft:
    observation_key: str
    kind: Literal["observation", "inference", "negative_result"]
    description: str
    source_fact_ids: tuple[str, ...]
    artifact_ids: tuple[str, ...]
    invocation_id: str | None = None

@dataclass(frozen=True, slots=True)
class FinalOutcome:
    status: Literal["answered", "blocked"]
    summary: str
    primary_fact_id: str | None
    final_fact: ObservationDraft | None
    findings: tuple["FindingDraft", ...] = ()
```

Exactly one of `primary_fact_id` and `final_fact` is present. A referenced Fact must belong to the finishing execution. On the current strict publish path, inference requires at least one source Fact, while observation and negative-result Facts require at least one Artifact; there is no trusted-evaluator bypass yet. The live endpoint's `execution_error` kind also requires an Artifact, a deliberately stricter rule until a separate trusted controller/evaluator path exists. Infrastructure failure remains controller state rather than a model-authored domain Fact. Findings remain separate outputs linked to committed Facts/artifacts.

```python
class AutomationState(Protocol):
    def claim_decision(
        self, project_id: str, actor_id: str, key: str
    ) -> DecisionInput | None: ...

    def apply_plan(
        self, identity: "DecisionIdentity", delta: PlanDelta, key: str
    ) -> "PlanCommit": ...

    def claim_step(
        self, project_id: str, step_id: str, actor_id: str, key: str
    ) -> "ExecutionInput": ...

    def publish_observation(
        self, identity: "ExecutionIdentity", draft: ObservationDraft, key: str
    ) -> "FactCommit": ...

    def finish_step(
        self, identity: "ExecutionIdentity", outcome: FinalOutcome, key: str
    ) -> "StepCommit": ...
```

Each call owns one complete domain transaction. Routers adapt authentication/serialization only; callers never assemble revision headers or sequence CRUD operations.

### A1 evidence-condition authority boundary

Rabbit records operator-declared applicability conditions separately from immutable Facts. A session operator can bind a Fact to a Server-minted project scope generation, advance the scope generation, or append an explicit retraction. Each accepted command is receipt-backed, advances K/P/E once, and fences a Decision that still uses the old planning revision. Its immutable origin event commits result K/P/E and historical transition references so replay verifies receipt metadata, exact predecessor rows, and their event-time direction without consulting current revisions or heads. The additive schema uses `WITHOUT ROWID` child history, declared-key/explicit-rowid event victim guards, and an actual-rowid `AFTER INSERT` rejection for evidence at the ambiguous `-1` sentinel to reject replacement even with recursive triggers off. Unrelated explicit `-1` rows, auto evidence insertion while `-1` is occupied, unrelated mutation, and whole-Project cascade remain valid. SQL owns TEXT storage classes and matching character/byte bounds; evidence replay BLOB-casts and strictly decodes matched receipt/historical TEXT plus numeric-affinity fields before shared access. A SQL type filter keeps unrelated malformed events outside typed GET, while event query failures themselves propagate rather than becoming receipt corruption. A route-local raw prevalidator protects the synchronous typed FastAPI endpoint, preserving resolvable OpenAPI components and threadpool SQLite execution while narrowing disconnect handling to the prior generic 400. It does not change Fact prose/provenance, Step/Goal/execution state, Project status, Execute authority, or target access.

This authority and its current-use projection are Rabbit-original design proposals, not claims about private Cairn/CyberRadix implementation or performance. Server assembles an additive, versioned advisory `EvidenceView` in the same SQLite transaction as ProjectDetail. It compares exact scope generations, reverse-traverses only explicit Fact sources into inference Facts, and marks only connected open Steps; it never changes Fact truth, Decision basis, PlanDelta authority, Execute fences or scheduling state. Fresh Decision snapshots contain the same projection as fresh Project GET and bind it through the existing canonical bytes/SHA. Stored snapshots are replayed verbatim without a live refresh. Execute conclude uses `include_evidence=false`, preserving its evidence-free read.

### A2 operator evidence relations

N2a adds append-only operator relations on the same evidence endpoint: symmetric `conflict_candidate`, symmetric `confirm_conflict`, and directional `supersedes`. Typed immutable relation events are the projection authority/source, while receipts are replay records; v4 adds no relation child table. The Server derives the session actor and authority, canonicalizes conflict pairs before hashing, resolves Fact/Artifact support in the write transaction, enforces unique candidates/confirmations, predecessor direction, one outgoing replacement and acyclic supersession, and advances K/P/E once for one event/receipt. Internal service POST remains denied and PlanDelta has no relation field.

A bounded event-sequence projection emits the draft `rabbit:evidence-current-use:v2` only when relations exist. In addition to current heads, assessments, Step reviews, and typed relations, v2 requires `condition_history` (`[]` for relation-only Projects). Each strict extra-forbidden transition exposes only: bind `{command,event_seq,fact_id,condition_ref,creates_scope,expected_assertion_event_seq}`, advance `{command,event_seq,condition_ref}`, or retract `{command,event_seq,fact_id,expected_assertion_event_seq}`. It deliberately excludes historical reasons, labels, actors, times, hashes, commitments, revisions, and raw payload. A linear reducer requires increasing E, known Facts, one creation per scope, contiguous generations, version existence before ordinary bind, exact assertion CAS, changing binds, and a prior live bind for retract; binding an existing older version remains valid. Parser output comparison covers exact heads and every Fact condition reason/ref/audit E/type, and every relation E must be disjoint from all transitions, including transitions no longer visible in summaries. Relation reduction, review propagation, and ProjectDetail graph membership remain unchanged.

The shared loader retains the 1,024 relation-row cap and complete uncapped six-type commitment/prefix scan. Condition witness admission separately caps 4,096 transitions and 1 MiB of RFC 8785 bytes for the array, without truncation, before review paths are expanded; existing output/review/path and 8 MiB snapshot caps still apply. Condition-only v1 bytes and no-evidence omission remain unchanged. Fresh relation writes and fresh condition writes on already relation-aware Projects stage the event/children, then preflight the prospective canonical snapshot before receipt/commit, so any projection failure rolls back event, child, receipt, and K/P/E. Receipt replay remains before fresh validation. Frozen snapshots retain the witness in canonical bytes/SHA and recovery replays those bytes, while model-facing Decide YAML omits only `condition_history`; current-use summaries and relations remain, and Execute retains its evidence-free read. Fresh apply continues comparing complete live/frozen relation views. This draft redesign has no supported old-v2 compatibility path. Rollout requires confirmation that supported deployments contain no old-v2 snapshots or recovery records. The redesigned six-file offline suite's exact run is **395 passed**, and the read-only old-v2 inventory suite is **34 passed** on supported POSIX. GPT-6.2 Sol accepted this N2a scope with no remaining findings. Actual deployment inventory and native unsupported-platform execution remain rollout evidence, not code-acceptance evidence.

## Snapshot and revision invariants

- One logical Decide identity exists for `(project, epoch, input K, input P, snapshot digest)`, and at most one Decide is active for a Project.
- Recovery reuses that identity and stored bytes. Only one accepted plan receipt exists.
- Plan apply verifies its exact stored basis and applies all mutations or none.
- A Fact arriving while Decide runs advances current K but not the stored input. Successful apply acknowledges only input K, leaving `current K > acknowledged K` and another Decide due.
- PlanDelta writes advance P but do not create knowledge or self-trigger Decide.
- Step close advances P and schedules reconsideration even when it references an already-published Fact; closing the last frontier can itself matter.
- Facts and evidence artifacts are immutable. Evidence bytes/hashes are artifacts; Fact prose is not evidence storage.

These K/P semantics are **[ASSUMPTION]**, not a claim about private Cairn implementations.

### Dependencies and resources

`source_fact_ids` are epistemic prerequisites. `after_step_ids` express ordering only and never imply a future result is true. Resource requests use non-secret aliases such as `instance:fixture-17`, `account:player`, `host:web`, and `lane:destructive`.

A Step is ready only when it is open, all sources exist, all predecessors are terminal with a Fact, no Decision barrier is pending, budgets permit it, a healthy worker/slot exists, and its resources fit. Shared reads may coexist up to declared capacity; exclusive access conflicts with every access to the same key. The objective adapter injects mandatory instance/account constraints. Tools may require stricter resources but may not widen scope dynamically.

The first policy is deterministic greedy packing by priority, unblock count, ready time, and ID. Existing global/project/worker caps remain hard ceilings. The Dispatcher selects; the Server atomically rechecks dependencies and resources while claiming. Uncertain effects quarantine exclusive resources until reconciliation. **[HYPOTHESIS]** Resource-aware packing improves throughput and reduces contention; it is not a default-performance claim.

### Sessions and managed tools

```python
class SessionBackend(Protocol):
    def run(
        self, request: "AgentRunRequest", tools: "AgentToolPort",
        sink: "SessionEventSink",
    ) -> "PlanDelta | FinalOutcome": ...

@dataclass(frozen=True, slots=True)
class ToolSpec:
    name: str
    version: str
    capability: str
    side_effect: Literal[
        "read_only", "workspace_write", "external_idempotent",
        "external_non_idempotent", "destructive"
    ]
    replay: Literal["safe", "same_invocation_key", "never_auto"]
    timeout_seconds: int
    max_output_bytes: int
    input_schema: dict[str, object]

class ToolDispatcher:
    def invoke(
        self, identity: "ExecutionIdentity", call: "ToolCall"
    ) -> "ToolResult": ...
```

One registry derives model schemas, prompt summaries, validation, and digests. Initial managed profiles contain controller tools (`publish_observation`, `lookup_context`, `submit_candidate`, bounded artifact read) and safe local/read-only fixture actions. They do not auto-import remote MCP catalogs or expose unrestricted target writes.

The Python ToolDispatcher validates schema, execution fence, authorized scope, budget, resource coverage, timeout, output bound, and replay policy; records start before effect; stores evidence as artifacts; and returns a bounded typed observation. A Node sidecar may own one Pi session and normalized event stream only. It never owns SQLite, scheduling, judging, resources, credentials, or world-tool execution.

### Context

The canonical graph remains complete. `full_graph` is the baseline. **[HYPOTHESIS]** `context_v1` reduces token use or duplicate work without reducing externally judged outcomes. It deterministically includes the objective/focus, source Facts, direct ancestry/results, dependency results, open sibling summaries, hints, recent adjacent evidence, and lazy artifact handles under a byte/entity budget. Omitted counts and included IDs are recorded. Explicit lookup is pinned to the Decision snapshot; misses and returned bytes are telemetry. No vector database is introduced before deterministic selection is measured.

### Objective and benchmark boundary

```python
class ObjectiveAdapter(Protocol):
    def open(self, case_id: str, seed: int, run_id: str) -> "ObjectiveLease": ...
    def evaluate(
        self, lease: "ObjectiveLease", candidate: "Candidate", key: str
    ) -> "ExternalVerdict": ...
    def finalize(
        self, lease: "ObjectiveLease", evidence: "RunEvidence"
    ) -> "ExternalVerdict": ...
    def close(self, lease: "ObjectiveLease") -> None: ...
```

Adapters own fixture/challenge lifecycle, login/session protocol, evaluator secrets, candidate submission, and milestone judgment. Core automation sees a secret-free Objective and normalized verdict. Rabbit completion never overrides a rejected oracle.

A resolved manifest fixes source revision/schema, case/fixture digest, seed/repetition, prompt and model-visible context digests, provider/model, Pi integration, tool-schema digest, context mode, scheduler policy, concurrency, live-observation mode, and wall/token/tool/cost budgets. Secrets, expected flags, credentials, user databases, target data, and private transcripts are forbidden.

The GPT-6.2 Sol `accepted` production-adjacent local boundary is deliberately narrower than the future adapter sketch: `cairn.objective_evaluator` supports only `exact-evidence-v1`. A canonical pre-run manifest is checked against a caller-designated clean Git worktree, including nonignored untracked files, and binds the public workload plus resolved prompt/tool/session bundles. A redacted trace records exact per-call charged bytes and one terminal successful Artifact→Fact publish/finish chain. Successful reads identify an Artifact; selected-Artifact reads are charged at its verified length, while other Artifact read lengths and failed reservations remain trusted recorder assertions that require recovery/receipt reconciliation before an actual-provider gate opens. The trusted recorder supplies host `ToolResult` identities, actual finish response K/P/E headers, and the next `DecisionIdentity`; the evaluator checks finish→Decision epoch/K/P equality, exact E+1 adjacency, the snapshot digest/project, and byte-exact RFC 8785 `ProjectDetail` projection. Decision execution ID/generation and header authenticity remain trusted-recorder inputs, not evaluator-verified signatures. A credential-free isolated Python process opens the fixed private files through owner/mode-checked directory descriptors, derives tool budgets even when provider telemetry is `null`, and writes one deterministic canonical result only through an inherited descriptor. Result-name existence before a successful API return is not a commit acknowledgment; only the successful caller command return is the acknowledgment, so an interrupted or partial publication is not accepted and requires a fresh output/run. Accepted exact evidence with incomplete provider budget observation is not proof of all-attempt accounting. Rabbit status and prose are ignored. This is an offline structural exact-evidence smoke, not a score, solve-rate, provider, latency, or benchmark-platform result. The S0 test-local prose oracle remains a separate legacy regression and has not migrated.

The opt-in module `cairn.actual_provider_smoke` is the narrow actual-provider caller for this boundary. It authorizes only the source-reviewed `openai` + `gpt-daybreak-blue-latest` combination, a fixed one-byte `R` objective, two managed calls and concurrency one; creates its manifest before credential, DB, Node, or model work; accepts one bearer from `pi auth print-bearer-token` only when LF-framed EOF and root exit zero are both observed strictly before the monotonic deadline; and runs one Python bridge session against a fresh private FastAPI/SQLite capsule without entering the production lifespan or starting the report agent. The pinned static path is Pi's in-memory `setRuntimeApiKey` overlay through the built-in OpenAI API-key resolver and OpenAI Responses ChatGPT-bearer handling; this is not a general OAuth or provider compatibility claim. The credential command may refresh and persist Pi auth state even though Rabbit does not read that store directly. The recorder enforces the exact publish/finish calls before effects and is accepted only after a read-only single-snapshot recovery audit and strict Server Artifact/Fact/Step/Decision reconciliation. Provider-turn usage is aggregated without zero-filling, known lower bounds are gated before evaluation, and all-attempt usage and observed provider concurrency remain unknown. Pins, staged evaluator bytes, result, and summary are create-only and leakage-scanned before accepted-result publication. GPT-6.2 Sol accepted this runner for the offline-tested scope with no P0/P1/P2 findings. One authorized `openai/gpt-daybreak-blue-latest` invocation at source `278f0cb` then produced an accepted redacted publish→finish→next-Decision trace and byte-identical evaluator rerun; this remains one structural smoke rather than a benchmark, all-attempt accounting, cleanup proof, or provider reliability result. Explicit numeric caps remain required and observational rather than provider-side hard stops; no process-tree cleanup is claimed.

Raw results retain:

- external verdict, solve and weighted milestone outcomes;
- monotonic time to first externally valid result and total elapsed time;
- provider input/cache/output usage and cost when available, otherwise `null`;
- tool calls/failures/timeouts/retries when observable, otherwise `null`;
- exact duplicate action/hypothesis proxies and external duplicate effects;
- context bytes/tokens/lookups/misses;
- Fact-to-Decide latency, queue wait, slot utilization, contention, and recovery outcome.

Timeouts and unsolved samples remain in denominators and are explicitly censored. UTC timestamps support audit; monotonic offsets define durations. P50/P95 require repeated samples and report sample count; one offline scripted sample is never called a solve-rate or latency baseline.

### CLI baseline, SDK integration, and experiments

The raw current CLI path remains B0/fallback. The next integration is one local Execute-only `sdk_sidecar` while Python remains authoritative. CLI↔SDK results are a bundle comparison unless resolved prompt, model-visible context, tool schema, model, and budgets all match; generated run IDs, execution identities, lease timestamps, and transport envelopes are excluded from parity. A managed CLI bridge is not a prerequisite and remains `not_run` unless later evidence justifies it.

| Experiment | Changed dimension | Required controls |
|---|---|---|
| B0 | none; pinned current CLI/full graph/terminal/cap reference | fixed case, seed, model, prompt, tools, budgets |
| C0 | Rabbit versus one native Pi session | same model-visible objective/context/tools/budgets; bundle comparison only |
| B1 | raw CLI baseline versus SDK bundle | same model/case/budgets; report every prompt/context/tool mismatch instead of calling it transport-only |
| B2 | full graph versus `context_v1` | integration/tools/scheduler/budgets fixed |
| B3 | concurrency 1/2/4/8, then scheduler policy | one axis per registered comparison |
| B4 | terminal-only versus live observation | integration/context/scheduler/tools fixed |
| B5 | current versus managed replay policy | same deterministic failure schedule |

## Module map and ownership

| Module | Owns | Must not own |
|---|---|---|
| `server/automation.py` | snapshot claim, PlanDelta apply, live/final Fact transactions, receipts | prompts, worker selection, Pi sessions |
| `server/db.py` | additive canonical storage/indexes | scheduling policy |
| thin automation router/client | authenticated transport adaptation | duplicate transition rules |
| `dispatcher/scheduler/admission.py` | deterministic readiness/ranking policy | authoritative leases or graph writes |
| `dispatcher/context.py` | full/context views and lookup telemetry | canonical state |
| `dispatcher/tasks/decide.py` | one Decision activity | mutation choreography |
| `dispatcher/tasks/execute.py` | one execution/recovery activity | DB or evaluator credentials |
| `dispatcher/sessions.py` | CLI/SDK implementations of one contract | scheduling and judging |
| `dispatcher/tools.py` | one registry, effect execution, replay, artifact capture | planning and target lifecycle |
| `cairn/objective_evaluator.py` | one offline exact-evidence manifest/trace/private-bundle contract, fixed-file verification, descriptor-only subprocess result | provider/target lifecycle, DB/API access, generic evaluator registry, model-visible oracle |
| future `dispatcher/objectives/` | target lifecycle and external judgment | graph mutation authority |
| future `benchmark/` | repeated manifests, isolation, raw comparisons | production scheduling truth |
| optional Node sidecar | one Pi SDK session | DB, scheduler, evaluator, world effects |
| React/report projection | state consumption | orchestration authority |

FastAPI/SQLite is the sole writer of domain state. The Python Dispatcher owns scheduling and attempt lifecycle. ToolDispatcher owns managed effects. Objective adapters own target/evaluator protocol. The benchmark runner owns manifests and sample lifecycle. Interfaces are deep because each hides transaction, replay, transport, and validation complexity behind a complete domain operation; only genuine policy—objective, budgets, context, integration, and concurrency—remains exposed.

## End-to-end sequence

1. The benchmark runner resolves and persists a redacted manifest before provisioning.
2. The objective adapter opens a fresh authorized fixture and returns a secret-free Objective, milestone catalog, and resource aliases.
3. Rabbit creates the existing Project/origin/root Goal.
4. Server claims one immutable Decision snapshot and identity.
5. ContextBuilder derives full graph or a deterministic view from those stored bytes.
6. A clean short-lived Decide session returns one bounded PlanDelta and exits.
7. Server validates and atomically applies the plan, acknowledging only input K.
8. Dispatcher packs and claims independent dependency/resource-safe Steps.
9. Each Execute gets its own immutable initial input. Managed tool effects go through ToolDispatcher and artifact storage.
10. Execute may publish an evidence-linked live Fact. K advances while the Step remains active.
11. A later short Decide consumes a new snapshot; no running session is implicitly mutated.
12. Execute finishes by referencing one owned live Fact or creating one final Fact, then releases or quarantines resources.
13. Candidate submission goes through the objective adapter. The normalized external verdict is controller evidence.
14. Goal/Project completion may follow, but the benchmark result still comes only from the adapter verdict.
15. Runner finalizes and closes the objective in `finally`, then writes redacted manifest/result/events.

## Recovery and idempotency

| Boundary | Stable identity | Recovery rule |
|---|---|---|
| Decision claim | project/epoch/input revisions/snapshot digest + key | replay the stored identity and bytes; never refresh in place |
| Plan apply | Decision identity + key + body digest | receipt replay; conflict rejects the entire delta |
| Step claim | existing execution tuple + key | preserve current fencing and durable pre-send checkpoint |
| Tool call | execution + invocation ID + arguments digest | follow `safe`/`same_invocation_key`/`never_auto`; never infer success from silence |
| Live Fact | execution + observation key | replay one Fact ID and one K increment |
| Step finish | execution + key | replay the exact primary/final Fact outcome; never duplicate a live Fact |
| Candidate | adapter effect key | query/replay only as supported; unknown acceptance stays unknown |
| Resource release | terminal execution + effect certainty | quarantine uncertain exclusive effects |

A provider/process failure before a managed effect starts may be retried. After a durable start, registry policy controls recovery. Sidecar loss is reconstructed only from Python journals and Server receipts; transport is not switched after an uncertain action. Existing Step recovery remains the base rather than introducing a second recovery engine.

## Implementation sequence

### S0 — tiny offline false-solve measurement

Add one test-only, safe, scripted Decide → Execute → Decide sample around the existing mock chain. Use fresh temporary databases, a strict redacted manifest/result pair, fixed seed, explicit mock backend/profile, a digest of the complete public workload definition, source revision, unique sample IDs, wall cap, external verdict, weighted milestone, timeout, monotonic elapsed/first-valid timing, and `null` unavailable provider/cost/tool usage. The wall cap is one monotonic deadline and its serialized cutoff semantics are `between_dispatch_rounds`: each future wait is bounded by the remaining sample budget, but S0 observes rather than hard-cancels the dispatched process. A Project first observed `completed` at or after the deadline is therefore a strict `timeout=true`, external `censored`, unsolved result with no milestone or first-valid time. Elapsed measurement stops at the observed cutoff or round result before dispatcher, TestClient, and report cleanup. Run an accepted and a rejected oracle case that both reach Rabbit `completed`; expected proof remains test-oracle data and is excluded from the fixture digest and public artifacts. This is an offline scripted sample, not a CTF solve-rate or production-latency benchmark. It adds no production schema, scheduler, API, provider, or network path.

### S1 — PR-03 immutable Decision snapshot and atomic PlanDelta

Wire existing revision/execution snapshot/receipt foundations into one claim/apply transaction. Replace local Decide authority and sequential mutations while retaining the current CLI and full graph. Prove that knowledge arriving during Decide is absent from its input and remains pending after apply. This is the first production automation change.

### S2 — controlled live Fact and ToolDispatcher foundation

The additive migration v2 foundation is GPT-6.2 accepted with notes for the documented offline single-migrator procedure: the ordered migration registry adds only the canonical `fact_sources(project_id, fact_id, source_fact_id)` relation, same-project Fact foreign keys, self-reference rejection, and reverse-source index. Existing Facts receive no inferred provenance rows.

The S2a Server/client foundation is implemented with the first GPT-6.2 review findings fixed; acceptance remains pending. An exact execution may publish receipt-backed live Facts and finish by referencing one Fact produced by that same execution; compatibility conclude still atomically creates one final Fact and copies the Step's source relations. Publishing advances K/E but not P, while finishing advances P/E but not K. Publish/finish keys are scoped to the execution. Replay loads its committed event directly by `(project_id, event_seq)`, binds request, receipt, row, event, canonical command time and historical lease, and never depends on the caller's renewable lease timestamp. Fact responses and ProjectDetail expose deterministic producer/source/artifact provenance. Relation audit metadata retains exact counts and full-list digests but samples only fixed-size per-ID SHA-256 values; all relations remain persisted. Strict publish requires sources for inference and Artifact evidence for observation, negative-result, and—deliberately more strictly—execution-error Facts; no trusted evaluator bypass exists. Artifacts owned by no execution or by the publishing execution may be referenced; artifacts from another execution are rejected. The protocol client validates immutable execution identity separately from returned lease time and rejects contradictory typed successes before one same-key retry.

The final S2b managed Artifact HTTP boundary findings are fixed and locally verified; no further review or acceptance loop is claimed. Exact active Execute identities can register canonical-base64 evidence up to 8 MiB through an 11,201,196-byte pre-parse request ceiling with execution-scoped receipts, an immutable exact-BLOB Artifact row, and one I-JSON-bounded `artifact.registered` E-only event in the same transaction; K/P do not change and the scheduling-relevant event allowlist is unchanged. The async route bounds and parses the raw body, maps decoder recursion/Unicode/value failures to bounded 422 responses, and offloads the synchronous write transaction to a threadpool. Receipt replay binds the request, stored event sequence, historical lease, response metadata, and persisted bytes/hash, but is allowed only while the execution is active and unexpired/unrevoked or normally succeeded and unrevoked. Media types use strict quoted-string parsing. Provenance remains an optional future wire shape, while fresh registration rejects every provenance claim until a separately reviewed authority path exists. Authenticated project readers can retrieve strict metadata or exact attachment-only bytes; the client requires exact statuses/framing, rejects and closes redirects in a Requests response hook before redirect-body consumption, and validates headers before a bounded streamed read. The existing screenshot product API remains separate and no manual/trusted registration bypass was added. That S2b foundation by itself added no ToolDispatcher, CLI bridge, SDK, context/resource admission, security/target access, or migration v3, and it established no performance gain.

Historically, the three-tool controlled Python ToolDispatcher core was GPT-6.2 Sol accepted with notes. The current host-observation candidate extends it to an additive five-tool registry: the original `publish_observation`, `finish_step`, and bounded `read_artifact`, plus `capture_local_observation` and `publish_artifact_observation`. It provides an execution-scoped immutable context, transactionally scope-validated synchronous SQLite recovery for hashed-call exact input bindings, durable call/byte/stage state and cheap fresh-call preflight, hashed process-safe whole-invocation locking, redirect-disabled final-send-guarded managed writes and GETs, stopped exact-write uncertainty recovery, receipt-backed Artifact→Fact composition, exact existing-Fact finish, bounded Server-shaped Fact IDs, and header-to-hash interruptible verified all-or-refusal Artifact reads. A stopped caller releases the invocation lock and returns no bytes promptly; an already-started daemon transport may remain only until its socket timeout while asynchronous close is attempted. Evidence bytes remain host-owned and registrations deliberately send `provenance=None`; future `tool_invocation` provenance requires separate authority. The CLI bridge, shell, remote HTTP/MCP discovery, target/security work, and Server schema migration remain absent. This implementation makes no performance claim. The historical acceptance does not accept this candidate; native Windows locking remains `not_run`.

The host-observation candidate keeps raw source bytes host-owned: SDK Execute may snapshot only the fixed private local-project `task-input.json` resource (64 KiB maximum), and the public resource identifier is the literal ASCII `task-input`. POSIX uses private-current-UID, symlink-free descriptor traversal and race-checked reads. Native Windows and other platforms without those primitives are absence-only: fixed-input absence keeps the legacy workflow, while present or indeterminate input fails closed rather than using a weaker reader. Capture durably binds the exact validated registration Artifact ID to its resource-scoped call, and publication durably binds the exact validated Fact ID; a resource-backed finish accepts only that publication Fact. Resource metadata/length/SHA bind recovery without storing raw bytes in the scope hash, while the no-resource encoding and legacy finish remain compatible. No arbitrary file/URL authority is exposed. The trial runner, provider calls, Decide integration, and grader are still pending.

Two intentional deviations from the earlier architecture remain explicit: capture takes the opaque `resource_id` argument instead of selecting an implicit resource, and successful `publish_artifact_observation` returns only its Fact (not an Artifact-plus-Fact pair) while retaining the existing configurable Fact kind. These are candidate contract choices, not architecture parity claims.

Historically, the self-contained Node boundary under `cairn/pi-sdk` was GPT-6.2 Sol accepted and offline contract-tested against Pi 1.6.0. It uses bounded byte/LF UTF-8 JSONL, an exact generated copy of Python's five-tool schemas and registry digest, strict one-start and request/result correlation, credential-free stdout/start frames, and dependency-injected session tests. Its explicit session configuration disables model-network refresh, persistent model/session/settings, discovered resources, built-ins, MCP, codemode, extensions, skills, and context files; all five custom tools are sequential. It emits normalized lifecycle/usage only and keeps Python finish, Pi settlement, and process exit distinct. The existing CLI remains the baseline. The earlier Node `31 passed`, Python focused `48 passed`, and full Python `835 passed + known failure 1` counts are historical evidence for that boundary, not current evidence for this candidate. Current final candidate evidence is Node `31 passed` and focused Python `179 passed`. The full Python `1039 passed, 1 failed` run is prior-tip evidence, not a current final full run; its sole failure was the pre-existing fenced-parser expectation in `test_parse_json_output_prefers_final_fenced_payload_over_prose_object`. These counts are verification evidence only; no transport parity or broader acceptance is inferred from them.

The local Execute-only Python bridge is GPT-6.2 Sol `accepted-with-notes`, and the subsequent confirmed-finish marker lifecycle unit is `accepted` with no P0/P1/P2 findings in final closure. Explicit `pi_execute_backend: sdk` retains Python-owned worker identity, scheduling, heartbeat/cancel/deadline, ToolDispatcher, stable recovery keys, Server writes, and runtime-event recovery. Node receives no DB, internal token, scheduler, or arbitrary routing authority. Exact active tool lifecycle ID/name admits one managed request; uncertain writes, confirmed finish, and host stop close further effect admission. Domain finish, validated terminal/EOF, observed process exit, `agent_settled`, runtime observation, and physical cleanup remain separate facts. A durable finish record follows a strict running/pending/done/attention phase machine and is never Execute-ready in any marked phase. The active/stopped/completed scheduler's event-only prepass validates current Step.to, Fact producer, and instance; delivery is independent of current worker presence, model, provider, or backend because historical worker fields remain journal evidence rather than an event gate. Conversion alone synthesizes one stable-key `lost` runtime event before send; marker and event response-loss crashes retry only their respective durable state, a definitive fresh Project 404 stops in attention, and recovery never reruns SDK/model/tools/conclude/release/claim. Unobserved synthetic return codes no longer produce physical-exit reasons. The independent local `exact-evidence-v1` evaluator was first accepted through the offline real FastAPI/temp-SQLite Artifact→Fact→finish→next-Decision chain and a separate descriptor-only process. A later single bounded provider/evaluator-on-provider smoke is accepted; repeated or broader provider evaluation, benchmark repetition, cleanup supervision, and Windows remain `not_run`. No runtime-settled, cleanup, provider-reliability, solve-rate, or performance claim follows. Context/resource changes follow actual provider trace evidence rather than preceding the first provider run. “Benchmark-first” means S0's minimal regression plus this structural exact-evidence smoke, not a benchmark platform, DB table, C0 launcher, or provider integration.

## Synthesis decision

Candidate A is the base because its Server-owned snapshot, atomic PlanDelta, consumed-K rule, narrow session input, and reuse of existing Rabbit R1 storage fit the current code with the smallest production surface. Candidate B contributes the exact terminal Fact invariant: finish references one existing Fact owned by the execution or creates one final Fact. The existing CLI remains the regression baseline; the later branch review supersedes managed-CLI-first implementation with one bounded SDK Execute path. Candidate C contributes the explicit `not_run` outcome when transport parity cannot be established.

The synthesis rejects B's long-lived `legacy_http | atomic_v1` production planner switch, broad claim/graph-bearing session API, and extra acknowledged-P/snapshot-platform requirements. It rejects C's universal run capsule and latest-state implicit context source. It originally rejected an SDK-first live slice before snapshot consumption and ToolDispatcher were correct. Those prerequisites are now implemented, so the reviewed next milestone is one bounded SDK Execute path plus an independent local evaluator, not a benchmark platform. The cross-judge favored this combination because it corrects the highest-leverage revision seam, preserves one owner per state/effect, and allows valid transport experiments without widening S0.

**[PUBLIC]** Public CyberRadix material supports the external-state/serial-Decide/parallel-Execute/intermediate-observation principles and a strong public result. It does not establish this K/P scheme, these tool/resource contracts, private prompts, implementation identity, or score parity. **[HYPOTHESIS]** Context selection, resource-aware parallelism, live observations, managed tools, and SDK integration must each earn adoption through isolated measurement.

## Tradeoffs accepted

- We accept persisted immutable input bytes in exchange for exact replay and defensible consumed-revision semantics.
- We accept one short Decision barrier in exchange for a single coherent planning writer; already-running Execute activities continue.
- We accept deterministic graph/lexical context selection in exchange for no vector database and observable misses.
- We accept conservative resource quarantine after uncertain effects in exchange for minimizing duplicate external actions.
- We keep the existing CLI unchanged as a baseline and accept one explicit SDK Execute adapter; any comparison with mismatched prompt/context/tools is labeled a bundle comparison.
- We accept local scripted fixtures first in exchange for safe, repeatable external judging; they do not establish real-target performance.
- We accept fixed, simple greedy admission in exchange for inspectable scheduling behavior before adaptive policies are measured.

## Alternatives considered

- **Event-sourced rewrite with a distributed queue:** rejected because offsets, replay, projections, migration, and operations would become caller-visible complexity while SQLite transactions and receipts already provide the needed authority.
- **Long-lived multi-planner/shared-chat swarm:** rejected because it adds planning writers, transcript-dependent truth, merge policy, and unrepeatable routing; parallel Execute sessions provide useful concurrency without that surface.
- **Pi/Node as scheduler, DB client, and tool host:** rejected because session failure would become state/scheduling failure and transport experiments would change orchestration and effects simultaneously.
- **Direct model access to Rabbit CRUD, competition endpoints, and remote MCP:** rejected because prompts would own credentials, idempotency, replay, and evidence rules; the implementation is short but the caller interface is shallow and unsafe.
- **SDK before snapshot/tool authority:** rejected. Snapshot consumption and ToolDispatcher authority are now established; the approved next slice is therefore a bounded SDK adapter while CLI stays unchanged.

## Implementation reconciliation

S0 is intentionally test-only and does not implement the proposed production benchmark modules. Its manifest/result types may live beside the existing mock end-to-end test because the acceptance question is only whether Rabbit completion can produce a false solve under an independent oracle. S0 remains WIP and does not establish a performance gain.

S1/PR-03 Unit A is implemented; GPT-6.2 review findings and the final historical status/release-lease binding gaps are fixed, while final acceptance remains pending. The Server owns a receipt-backed automated Decision claim, deterministic immutable RFC 8785 `ProjectDetail` bytes and digest, execution/epoch/generation lease identity, exact snapshot retrieval, and identity-fenced heartbeat/release. Shared graph arrays have total SQL order while preserving their primary sort semantics. The claim records `decision.claimed` atomically and commits the canonical request hash, submission-key SHA-256, original lease, worker/trigger and input K/P/E/snapshot hash; replay validates that event plus one receipt envelope/body/metadata contract. Historical claim/heartbeat lease validation does not compare against the mutable live lease; release replay must match the terminal execution's stored lease. Every successful historical command body remains bound to an active-status ProjectMeta from its original transaction. Final Goal and compatibility completion terminalize active automated Decisions in the status/epoch transaction and clear only the matching display identity. Existing `/decide/*` and `/reason/*` routes remain compatibility leases and reject overlap with an active automated Decision. Existing schema and migration checksum are unchanged.

The Unit B prerequisite's GPT-6.2 findings are fixed and the Sol rereview accepted the retained planning-writer contract. Every retained Step/intent/Goal/completion/reopen planning route now records one authenticated, bounded planning event and advances P exactly once when semantic state changes in its existing transaction; no-op patches do neither. Variable ID audit metadata keeps the exact count and the first 32 IDs in sorted order while graph relations retain every requested source. Reopen additionally advances K once. Model-visible `creator`/`worker` fields remain display data, not event authority. Existing Execute conclude remains the authority for its own single K/P/E `step.finished` transition. Project summaries expose current K/P/E, acknowledged K/E, generation, and a Server-computed `decision_event_pending` projection; there is no acknowledged P field. Pending is true for unacknowledged K or for an unacknowledged scheduling-relevant event. The current exact E-only relevant event types are `goal.created`, `goal.updated`, `step.finished`, `decision.released`, `decision.expired`, and `decision.continue_required`. Goal create and semantic description/priority updates therefore wake a Decision after a consumed limitation; a Goal PATCH no-op does not. PlanDelta mutates Goals directly and emits no operator Goal events, so Decision output cannot self-trigger through this policy. Raw E inequality remains forbidden because `fact.published` is represented by K, while claimed/applied/incomplete/cancelled, other planning CRUD, Artifact events, heartbeat/runtime telemetry, and replay are not scheduling triggers.

Execute release and materialized expiry remain non-triggering `execution.*` events and keep their Steps quarantined. `ProjectSummary.reconciliation_required_count` exposes the exact number of quarantined Steps independently of `decision_event_pending`; a sorted first-64 `reconciliation_required_step_ids` sample identifies them, and `unclaimed_step_count` excludes them. A count-only legacy response may omit the sample and is accepted as incomplete, while an explicit inconsistent, unsorted, duplicate, or arithmetically impossible sample remains invalid. The ordinary ProjectDetail body is unchanged; strict scheduling-only headers return the reconciliation sample, unclaimed count, and current Decision trigger from the same GET transaction that materializes expiry and builds the detail. Fresh admission rereads successful views after runtime prepasses so a concurrent operator Goal change still gives Decision priority. Headerless or malformed rolling-version metadata blocks only authority-free claims for that Project; established recovery remains available. Generic project log resets preserve reconciliation/metadata warning ownership, and dedicated passes clear them on count zero, Project deletion, or a valid read. The slice never clears quarantine, claims a replacement from uncertain state, creates a synthetic Fact, or replays an uncertain effect. It changes no canonical ProjectDetail/Decision snapshot, receipt, DDL, migration, checksum, provider, model, SDK, cleanup, or ToolDispatcher contract. Network-denied focused planning/automation/scheduler/server/release/expiry/runtime-event/client validation is `259 passed`; full `cairn/tests` is `833 passed` plus the preserved parser/oracle known failure `1 failed`, `0 skipped`; changed Python compile/diff/clean checks pass. GPT-6.2 Sol final closure review accepted this bounded slice.

The separate Decision A Server contract now permits one explicit `retry_safe` reconciliation only after an exact cancelled/expired historical Execute has cleanup confirmed. A project-scoped receipt binds the historical tuple, expected stopped Project epoch and strict note; replay validates the original `step.reconciled` event/response/meta after later resume or claim. Fresh success clears only the matching Step quarantine, advances its generation once and advances E once. It cannot commit a late result, alter Fact/Finding or K/P, claim work, resume a Project, infer cleanup, or run automatically. The normal scheduler and cleanup recovery have no caller to this method. This is macOS Server contract evidence only; cleanup production and native Windows remain `not_run`.

S1/PR-03 Unit C is WIP; final convergence findings are fixed and locally verified without claiming another review or accepted release. Exact Decision state samples one transaction clock for expiry/current and both production and in-process clients share strict project/execution/owner/epoch/generation validation; terminal retirement additionally requires `current=false`. After bounded unresolved or nonterminal/noncurrent reads, an `authority_pending` journal prohibits model execution and claim/apply/release replay while exact-state rechecks continue indefinitely at a capped interval for active or inactive Projects. Generic corrupt/worker-drift attention remains non-rechecked. Strict release outcome is separate from bounded diagnostics: invalid plans enter the original Decide worker backoff once across uncertain release retries, while stale plans never back off and continue only after release terminalization. Existing ordering/barriers, immutable PlanDelta basis preservation, and the current Pi CLI/full graph remain unchanged. Unit A final acceptance remains pending, and Unit B is accepted with notes.

Decision cleanup remains deliberately unknown. Success, release and expiry do not set `cleanup_confirmed`; stop/resume with a terminal Decision remains blocked until trusted supervisor/operator cleanup evidence exists. Unit C adds no cleanup workaround or new lifecycle owner.

S1/PR-03 Unit B is implemented and the GPT-6.2 Sol rereview accepted it with notes. The internal-host-only `POST /projects/{project_id}/decisions/{execution_id}/apply` accepts one strict, bounded `PlanDeltaRequest` and commits one receipt-backed `PlanCommit`. Description bounds are 16 KiB of UTF-8 bytes; canonicalized priority and request/result revision fields use the RFC 8785/I-JSON safe integer range. It validates every Fact/Goal/Step reference against Unit A's exact stored snapshot and input digest/K/P/E, then fences the write on the current strict active Project, execution owner/epoch/generation/display lease, unexpired lease, and input P. Snapshot IDs remain reference authority, while apply checks current Step quarantine state under the write lock; quarantined Steps do not satisfy `work_remains` or suppress continuation. Current K/E may advance while Decide runs and do not reject apply. Every accepted result acknowledges exactly the stored input K and stored input E; newer knowledge and relevant events remain pending. Mutations and completion advance P exactly once, while `work_remains` and typed `terminal_limitation` do not. Every accepted result records one at-most-16-KiB `decision.applied` or `decision.incomplete`; completion with active Goals and no executable frontier additionally records `decision.continue_required`.

A typed `terminal_limitation` is the Decision's accepted review of its immutable stored input. It terminalizes the execution as `succeeded/incomplete`, acknowledges that input K/E, leaves P unchanged, and is not itself a scheduling-relevant event. Unit C must treat this as durable backoff/attention rather than immediately spinning another Decision from the same unchanged basis. `work_remains` is accepted only when a useful open Step already exists. Empty ordinary mutations/no-ops and removal of the final useful frontier are rejected.

Unit B directly applies all graph mutations with existing scoped counters and relation tables in one `BEGIN IMMEDIATE`; it does not call operator routers and does not change DDL or the migration checksum. Under that lock it predicts/asserts terminal event sequence(s), constructs the final PlanCommit before insert, and commits request hash, submission-key SHA-256 and full canonical response digest in the terminal event. Created-map samples contain only client-key SHA-256 plus server ID and exact total count; full maps remain in the digest-bound receipt. Replay exact-type-validates receipt metadata/body/events before comparisons or headers and verifies those independent commitments without comparing historical ProjectMeta to live state. The Unit is `accepted_with_notes`: identity headers parse/store through signed-64-bit, while apply canonicalization requires I-JSON safe integers and returns 422 outside that range. This acceptance establishes transaction/replay behavior, not a performance gain.

Unit B does not implement Dispatcher scheduler eligibility or switching, SDK, target access, context/resources, cleanup, security changes, or migration changes. The separately implemented S2a foundation adds live Fact and existing-Fact finish commands without changing Unit B's Decision transition. Any accepted change to Fact ownership, consumed-K/E, parity digests, relevant-event eligibility, or external-verdict authority must update this document before the next slice. Local transport/storage naming that preserves those contracts is not an architectural deviation.

The controlled ToolDispatcher core slice is `accepted_with_notes`. Its exact transport-neutral registry is the only managed-tool schema/prompt-summary list, while the deep dispatcher and required local SQLite recovery authority own validation, deterministic execution/call/stage keys, restart-safe exact tool/input bindings, persistent budgets, bounded retries, composite replay, and bounded typed outcomes. It exports domain-facing recovery and tool types rather than Server wire models. Artifact provenance remains `None` because no tool-invocation authority exists. The Node SDK adapter consumes a generated copy of that registry, and the separately reviewed Python Execute bridge invokes the same ToolDispatcher without widening it. Provider, shell, remote HTTP/MCP, target/security surface, Server schema migration, and performance claims remain outside these slices.

## N2b1 pure DecisionContext builder

N2b1 adds only the dispatcher-local, pure `rabbit:decision-context:full-v1` projection whose inputs are exact frozen snapshot bytes, `DecisionIdentity`, expected Project ID, and expected Project creation time. It retains the complete graph and accepted evidence projection, keeps API hints as a separate typed root field, omits the v2 validation-only `condition_history`, and provides deterministic RFC 8785 bytes plus a YAML presentation that omits root hint records while retaining their IDs in `index.included.hints`. This slice has no runtime caller: it does not change Decision recovery, scheduler/task wiring, prompts, Server authority, provider/network behavior, or N2b2b context-pin verification. Its focused suite is **25 passed**, and GPT-6.2 Sol accepted the pure builder with no remaining findings.

## N2b2a Decision recovery v2 schema

N2b2a implements strict read/save validation for explicit Decision recovery journal versions 1 and 2. Valid explicit-v1 checkpoints retain their legacy snapshot and PlanDelta rules and reject the new context fields. Missing, invalid, and unsupported save-input versions are intentionally rejected rather than being stamped v1; unknown stored versions remain unreadable in place. V2 adds only the atomic `context_policy="rabbit:decision-context:full-v1"` and lowercase 64-hex `context_sha256` pair. For v2, pinned running/commit/authority-from-running and PlanDelta quarantine states require that pair plus an exact-digest, strict snapshot whose Project ID, creation time, and epoch match the journal identity; snapshot-pending remains unpinned, and release/done/other quarantine states may remain unpinned or retain a valid pin. `save()` preserves the validated explicit version. Its recovery/worker/scheduler suite was **183 passed**, and GPT-6.2 Sol accepted N2b2a with no remaining findings.

## N2b2b atomic DecisionContext runtime wiring

New Decision journals are now v2. The scheduler first fsyncs exact snapshot JSON in an unpinned `snapshot_pending` checkpoint, then builds and hashes canonical DecisionContext bytes and fsyncs the policy/digest pair together with `running`; only that durable pin permits executor submission. Checkpointed snapshots are rebuilt without another snapshot GET. Existing v2 running records rebuild and compare before submission and again in the task before driver/container/health/package/session work; mismatch preserves bytes and the original pair in `needs_attention`. Existing v1 claim/snapshot records can cross the snapshot checkpoint into v2, while an authority-current v1 running record is released under the same keys as `snapshot_rejected/legacy_context_unpinned` and never reprompted. V1 receipt, authority, quarantine, and terminal writes remain v1 and never fabricate a pin.

Default Decide stages only witness-redacted `decision-context.yaml`, prepends the frozen API hints as operator guidance, and derives valid Fact IDs/open Steps only from the frozen context. The mock group remains one raw JSON document and stages no YAML. Each attempt creates a fresh mode-0700 host package outside the recovery root and the local backend's effective workspace root. It holds exact `snapshot.json` and canonical `decision-context.json` as mode-0600 fsynced files, fsyncs the directory, puts no package path in the prompt or worker argv, does not mount the package, and removes it on normal exit. Local workers run under the dispatcher's UID, so owner modes are not a worker-invisibility or sandbox guarantee. Older dispatchers cannot consume new v2 journals in place; rollback requires restoring a matching binary and checkpoint backup rather than an in-place downgrade. The final N2b2b context/recovery/scheduler/worker/config/mock/evidence/local focused suite is **562 passed**. GPT-6.2 Sol accepted this runtime/prompt wiring with no remaining findings.

## N2c3a Server atomic producer and mixed-origin reader (`accepted`)

Additive migrations v5–v7 and their statements/source/checksums remain unchanged. Additive v8 `rabbit:events-by-execution:v8` (one statement, checksum `bc652afee206a98f7392dc9b8ba90b472ac58e7aeb4b4b6fc220c2eba252a5e3`) adds only the general partial index `events(project_id,execution_id,event_seq) WHERE execution_id IS NOT NULL`. It has no preflight, backfill, table, event or revision changes, and v1–v7 remain byte/source/checksum exact. The Server reader now has strict versioned parent-manifest and child-envelope commitment DTOs plus an origin-specific public event union. Operator GET bytes and operator relation audits retain their existing field sets. A model child requires its execution ID, internal service actor, `actor_kind=model`, `authority=model_proposal`, frozen basis, project epoch/Decision generation, parent E, model source and apply request/key digests. `ConflictCandidateView` alone accepts the compact model audit; confirmation and supersession remain operator-only, and compact output omits receipt commitments and raw child payload.

The bounded verifier starts from JSON-safe marked terminal-parent and separate model-child indexed queries, leaving the v4 operator three-tag query unchanged, then merges verified relations by E. The terminal lookup carries the exact v6 partial-index predicate plus `LIMIT n+1` and uses the index without forcing. Event, execution and terminal storage projections use bounded SQL `CASE` sentinels so corrupt oversized raw fields are not returned to Python. Verification checks exact parent type/Project/execution/actor/time/outcome, execution ownership and generation, canonical snapshot bytes/SHA and input basis, frozen relation fence, frozen authorization plus live same-Project endpoints/support for every committed sibling, parent/child request-key commitments, consecutive exact siblings and canonical envelope SHA-256, and the existing 1,024 relation cap. From the prior evidence anchor to basis, K/P growth remains bounded by E slots; from basis to parent, K may grow by at most `parent.E-basis.E-1`, P has the exact apply effect, and children advance E only. One batch contributes one apply-key commitment. Parent markers make a missing sole child relation-aware and invalid. Prefix reads verify the requested batch but do not inspect later parents, preserving earlier valid audit when a later batch is corrupt.

The existing reducer consumes operator and model candidates in one canonical sequence, preserving duplicate candidate/confirmation/supersession rules and allowing a later operator confirmation to cite a model child E. Model candidates create `needs_review` roots and existing inference/open-Step advisory propagation. They do not change K/P, acknowledge revisions, or add a scheduling trigger. DecisionContext inherits the typed model audit from frozen ProjectDetail without policy or pin-version change.

N2c3a adds the Server producer while preserving v1–v7 byte/source/checksum identity. Additive v8 `rabbit:events-by-execution:v8` (one statement, checksum `bc652afee206a98f7392dc9b8ba90b472ac58e7aeb4b4b6fc220c2eba252a5e3`) adds only the general non-null-execution partial index `events(project_id,execution_id,event_seq)`, with no preflight, backfill, event, revision or table. A strict `PlanDeltaRequest` sidecar carries at most eight canonical proposals and iff-present model provenance; proposals count against the 64-operation bound, absent/empty normalizes to omission, and candidate-free canonical request bytes/hash remain exact. Raw apply JSON is bounded at 1 MiB and recursively rejects duplicate members before typed FastAPI validation; unsupported non-JSON media types are rejected before stream consumption. Model provenance requires null for `mock`, while non-null IDs use a 128-byte ASCII conservative identifier grammar that excludes whitespace/control, credentials and endpoint syntax. A strict optional `PlanCommit` result list has exact canonical pair coverage and authoritative status/E while candidate-free response bytes remain exact.

Fresh apply validates every endpoint/support against both the frozen snapshot and current same-Project storage before pure frozen-history classification. Confirmation wins, redundant pairs retain the original E and create no row, and only new pairs consume the 1,024 relation cap. Existing graph/CAS/P behavior and frozen K/E acknowledgements are unchanged. One transaction stages graph and terminal execution, writes terminal parent first, consecutive canonical children next and continuation last, then runs prospective snapshot/projection preflight before the receipt. Children are E-only and outside the relevant-event allowlist. A manifest is present only when children are new; all-redundant and candidate-free parents are unmarked.

Receipt-first replay receives the normalized body and uses an explicit historical verifier mode. Every proposal-bearing replay verifies the complete operator/model relation prefix and evidence commitments through parent-1, compares exact full views to the frozen snapshot, then classifies dispositions. It binds strict receipt/body/metadata/results, delta-derived completion/result kind, PlanCommit-bound manifest K/P, parent payload/manifest, exact child origin/order/digests, continuation placement and response hash without current Project ceiling/lease/epoch/graph/live-reference dependence. The v7 exact execution/model-tag query uses `LIMIT 9` and compares the complete E set even for a zero manifest, while unrelated execution/later rows are not decoded. Receipt-found execution/snapshot and stored JSON/model corruption map to `INVALID_APPLY_RECEIPT`. On a receipt miss, any exact-execution terminal or continuation is rejected before graph staging. Replay and receipt-miss loaders retain the normal indexed TEXT queries and additionally use the v8 index for bounded plain-column typed probes over all seven non-all-TEXT Project/execution/type storage combinations; terminal or continuation BLOB/mixed aliases are invalid even beside a valid terminal, with no CAST predicate. Different executions remain isolated. The bounded apply media boundary uses a deterministic single-pass parser, accepts the documented missing/JSON/structured-JSON forms, and rejects unsupported or duplicate supplied media fields before reading the body. Model source IDs exclude endpoint and recognized credential syntax at every provider/model segment. The final focused Server suite is **1,110 passed**, and GPT-6.2 Sol accepted N2c3a with no remaining findings. Dispatcher parser/checkpoint/client/prompt/mock/recovery, UI/provider/network remain absent, so production rollout is blocked pending N2c3b. N3 owns v9.

## Execute test records (V12)

The Execute conclude command reports optional `test_result` and `test` metadata. V12 uses nullable columns on `facts`: one test record per Fact, owned by the same transaction, with no backfill or extra graph read. Legacy Facts omit these fields on the wire, preserving old snapshot and receipt bytes. Condition Fact IDs describe observed scope; they do not bind or update evidence conditions.

Selected Decide packages reserve up to 4 KiB of the existing retrieval budget for test-result summaries. Negative results are ranked evidence, not mandatory failures. This can change `selected-v1` package bytes for an existing snapshot, so drain pinned in-flight Decide journals before upgrading. A mismatched resumed pin is quarantined fail-closed; never rewrite the stored pin to force a resume.

## Open questions and risks

- Can CLI and SDK ever match prompt/context/tool digests closely enough for a transport-only comparison, or must results remain a bundle comparison?
- Which providers expose trustworthy cache/input/output usage and cost fields, and which must remain `null`?
- Which objective resource aliases are sufficient for real instance/account/host contention without leaking credentials?
- What snapshot/artifact retention bound preserves replay value without making SQLite growth dominate longer suites?
- Does deterministic `context_v1` omit decisive evidence often enough to reduce external outcomes despite lower context size?
- Can rapid live Facts cause excessive Decision churn, or is poll-time coalescing sufficient under measured Fact-to-Decide latency?
- Which safe fixture set and repetition count justify any P50/P95 or solve-rate statement beyond S0?
- What additional authorization review is required before any remote write/destructive tool profile is enabled?

## Next implementation step

Proceed only to the separately approved next slice. The S2 migration v2 foundation is accepted with notes, the S2a live Fact/existing-Fact finish Server/client foundation has two GPT-6.2 wire/replay review finding rounds fixed while acceptance remains pending, and the final S2b managed Artifact HTTP boundary findings are fixed and locally verified without claiming another review/acceptance loop. The controlled Python ToolDispatcher core and Python Execute bridge are `accepted_with_notes`; the existing CLI baseline is unchanged and the Node SDK boundary is accepted. Missing runtime-event recovery from the durable confirmed-finish marker is accepted and replays no model, tool, release, or compatibility-conclude authority. The local `exact-evidence-v1` evaluator is accepted for the offline structural scope, and one bounded provider smoke/evaluator-on-provider trace is accepted. Repeated provider runs, cleanup, and Windows remain `not_run`; Tsecbench v2 official score collection is `blocked` on authorized hosted access, current rules, and budget; a 95.86 equivalence claim is separately blocked on verified matching model/tool/time-token/concurrency/scoring/repetition conditions, as recorded in `benchmark_access_report.md`. No broader provider/target coverage, runtime-settled, cleanup, performance, solve-rate, provider-reliability, or transport-parity claim follows from the offline suites and single structural smoke. Unit C remains WIP, its final convergence findings are fixed and locally verified, and this document does not claim an additional review loop or accepted release. Unit A still has a separate final acceptance gate, trusted cleanup evidence remains a blocker, and no performance gain is claimed.
