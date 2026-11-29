from __future__ import annotations

import json
import random

from cairn.dispatcher.config import WorkerConfig, resolve_mock_behavior
from cairn.dispatcher.workers.base import DriverResult, SeedSessionDriver
from cairn.dispatcher.workers.health import HealthResult

_SCRIPT = """
import json,random,sys,time

try:
    cfg=json.loads(sys.argv[1])
    prompt=json.loads(sys.argv[2])
    phase=prompt["phase"]
    phase_cfg=cfg[phase]
except Exception as exc:
    print(f"mock setup failed: {exc}", file=sys.stderr)
    raise SystemExit(1)
delay=phase_cfg["delay"]
time.sleep(random.uniform(delay["min"],delay["max"]))

weights=dict(phase_cfg["outcomes"])
if phase=="decide":
    # DecisionContext does not expose authoritative reconciliation eligibility.
    # Structural open Steps may all be quarantined, so usefulness is unknown and
    # noop must fail closed rather than relying on open_steps.
    weights.pop("noop",None)
    if not prompt.get("fact_ids"):
        weights.pop("complete",None)
        weights.pop("steps",None)
    if not prompt.get("active_goal_ids"):
        weights.pop("complete",None)
    if len(prompt.get("fact_ids") or []) < 2:
        weights.pop("conflict_candidate",None)
def _rule_matches(rule, prompt):
    fact_ids = prompt.get("fact_ids") or []
    open_steps = prompt.get("open_steps") or []
    if "fact_ids_gte" in rule and len(fact_ids) < rule["fact_ids_gte"]:
        return False
    if "fact_ids_lte" in rule and len(fact_ids) > rule["fact_ids_lte"]:
        return False
    if "open_steps_empty" in rule and (len(open_steps) == 0) != rule["open_steps_empty"]:
        return False
    return True

rules = phase_cfg.get("rules") or []
forced = None
for rule in rules:
    if _rule_matches(rule, prompt):
        forced = rule["force"]
        break

if forced is not None:
    if phase=="decide" and forced not in {"command_fail","invalid_json","rejected"}:
        fact_ids = prompt.get("fact_ids") or []
        open_steps = prompt.get("open_steps") or []
        active_goal_ids = prompt.get("active_goal_ids") or []
        legal = not (
            (forced=="noop")
            or (forced=="complete" and (not fact_ids or not active_goal_ids))
            or (forced=="steps" and not fact_ids)
            or (forced=="conflict_candidate" and len(fact_ids) < 2)
        )
        if not legal:
            print(f"mock decide forced outcome is illegal for prompt context: {forced}", file=sys.stderr)
            raise SystemExit(2)
    outcome = forced
else:
    choices=[(name,weight) for name,weight in weights.items() if weight>0]
    if not choices:
        print(f"mock {phase} has no legal outcomes for prompt context", file=sys.stderr)
        raise SystemExit(2)
    pick=random.uniform(0,sum(weight for _,weight in choices))
    total=0
    outcome=choices[-1][0]
    for name,weight in choices:
        total+=weight
        if pick<=total:
            outcome=name
            break

if phase=="healthcheck":
    raise SystemExit(0 if outcome=="ok" else 1)
if outcome=="command_fail":
    print(f"mock {phase} command failed", file=sys.stderr)
    raise SystemExit(1)
if outcome=="invalid_json":
    print("{invalid json")
    raise SystemExit(0)
if outcome=="invalid_payload":
    # Valid JSON with an envelope that is invalid for every task phase.
    print(json.dumps({"accepted":"not-a-boolean"}, ensure_ascii=False))
    raise SystemExit(0)

# ── Decide phase ───────────────────────────────────────────────────────
if phase=="decide":
    fact_ids=prompt.get("fact_ids") or []
    active_goal_ids=sorted(prompt.get("active_goal_ids") or [])
    max_s=prompt.get("max_steps",3)
    # Keep the mock replay deterministic and use the newest graph evidence.
    # This makes the canonical Decide -> Step -> Execute -> Fact -> Goal chain
    # explicit instead of occasionally completing from the original seed Fact.
    from_ids=[fact_ids[-1]] if fact_ids else []
    if outcome=="complete":
        print(json.dumps({"accepted":True,"data":{"complete":{"goal_id":active_goal_ids[0],"from":from_ids,"description":f"mock complete from {from_ids[0] if from_ids else 'none'}"}}}, ensure_ascii=False))
    elif outcome=="steps":
        count=random.randint(1,max(1,max_s))
        steps=[]
        for idx in range(count):
            fi=[fact_ids[-1]] if fact_ids else []
            steps.append({"from":fi,"description":f"mock step {idx+1} from {fi[0] if fi else 'none'}"})
        print(json.dumps({"accepted":True,"data":{"steps":steps}}, ensure_ascii=False))
    elif outcome=="noop":
        print(json.dumps({"accepted":True,"data":{}}, ensure_ascii=False))
    elif outcome=="conflict_candidate":
        pair=sorted(fact_ids)[:2]
        candidate={"fact_ids":pair,"evidence_ref":{"kind":"fact","fact_id":pair[0]},"reason":"mock frozen facts may conflict"}
        data={"conflict_candidates":[candidate]}
        data["steps"]=[{"from":[fact_ids[-1]],"description":f"mock step 1 from {fact_ids[-1]}"}]
        print(json.dumps({"accepted":True,"data":data}, ensure_ascii=False))
    elif outcome=="rejected":
        print(json.dumps({"accepted":False,"reason":"mock_rejected"}, ensure_ascii=False))
    else:
        print(f"mock decide has unsupported outcome: {outcome}", file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(0)

# ── Execute / Execute Conclude ───────────────────────────────────────
if outcome=="fact_with_finding":
    label = prompt.get("step_id") or phase
    print(json.dumps({"accepted":True,"data":{"description":f"mock fact for {label}","finding":{"title":"mock vuln","severity":"high","description":"mock finding"}}}, ensure_ascii=False))
elif outcome=="fact":
    label = prompt.get("step_id") or phase
    print(json.dumps({"accepted":True,"data":{"description":f"mock fact for {label}"}} , ensure_ascii=False))
elif outcome=="rejected":
    print(json.dumps({"accepted":False,"reason":"mock_rejected"}, ensure_ascii=False))
else:
    print(json.dumps({"accepted":True,"data":{}}, ensure_ascii=False))
""".strip()


class MockDriver(SeedSessionDriver):
    type_name = "mock"

    def local_binary(self, worker: WorkerConfig | None = None) -> str | None:
        return "python3"

    @staticmethod
    def _argv(worker: WorkerConfig, prompt: str) -> list[str]:
        behavior = resolve_mock_behavior(worker.name, worker.env)
        return ["python3", "-c", _SCRIPT, json.dumps(behavior, ensure_ascii=False), prompt]

    def check_health(self, worker: WorkerConfig, *, timeout: float) -> HealthResult:
        outcomes = resolve_mock_behavior(worker.name, worker.env)["healthcheck"]["outcomes"]
        ok = random.random() < outcomes.get("ok", 0.0)
        return HealthResult(ok=ok, status=200 if ok else 503, detail="" if ok else "mock healthcheck fail")

    def describe_health(self, worker: WorkerConfig) -> str:
        return "mock in-process healthcheck"

    def build_execute(self, worker: WorkerConfig, prompt: str, session: str | None) -> DriverResult:
        return DriverResult(argv=self._argv(worker, prompt), session=session)

    def build_conclude(self, worker: WorkerConfig, prompt: str, session: str) -> list[str]:
        return self._argv(worker, prompt)
