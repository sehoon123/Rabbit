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
    fact_count = prompt.get("fact_count", len(prompt.get("fact_ids") or []))
    open_steps = prompt.get("open_steps") or []
    if "fact_ids_gte" in rule and fact_count < rule["fact_ids_gte"]:
        return False
    if "fact_ids_lte" in rule and fact_count > rule["fact_ids_lte"]:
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
def _has_matching_visible_attempt(open_steps, source_ids):
    expected=set(source_ids)
    return any(
        set(item.get("from") or item.get("from_") or []) == expected
        for item in open_steps
        if isinstance(item,dict)
    )

def _experiment_description(source_id, index, pair=None, matching_prior=False):
    prior=(
        "일치하는 보이는 open Step 존재; 입증된 차이 없음"
        if matching_prior else "일치하는 보이는 이전 시도 없음"
    )
    if pair is None:
        question=f"Fact {source_id}에서 한 번의 독립 mock 실행으로 재현 가능한 결과를 얻는가?"
        explanations=(
            "H1 — 출처가 재현 가능한 객관적 결과를 만든다; "
            "H2 — 출처는 확인된 차단 요인만 만들거나 재현되지 않는다"
        )
        observation=f"Fact {source_id}를 사용한 첫 mock 실행의 objective_result 또는 confirmed_blocker"
        support="objective_result가 반환되면 H1을 지지함"
        refute="confirmed_blocker가 반환되면 H1을 반박하고 H2를 지지함"
    else:
        question=f"Fact {pair[0]}과 Fact {pair[1]}의 차이가 동일 조건에서 실제 모순으로 재현되는가?"
        explanations="H1 — 조건 차이로 생긴 겉보기 상충이다; H2 — 동일 조건에서도 실제 모순이다"
        observation=f"동일 조건에서 Fact {pair[0]}과 Fact {pair[1]}을 비교한 한 번의 재현 결과"
        support="서로 양립 불가능한 두 결과가 함께 재현되면 H2를 지지함"
        refute="결과가 수렴하거나 하나만 재현되면 H2를 반박하고 H1을 지지함"
    return (
        f"질문: {question}; 가능한 설명: {explanations}; 식별 관찰: {observation}; "
        f"지지: {support}; 반박: {refute}; 미결정: 실행이 결과 없이 끝나면 어느 설명도 판별하지 못함; "
        f"중단 조건: 첫 objective_result 또는 confirmed_blocker; 이전 시도와의 차이: {prior}; "
        f"mock 시도 번호: {index}"
    )

if phase=="decide":
    fact_ids=prompt.get("fact_ids") or []
    open_steps=prompt.get("open_steps") or []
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
            source_id=fi[0] if fi else "none"
            steps.append({"from":fi,"description":_experiment_description(
                source_id,idx+1,matching_prior=_has_matching_visible_attempt(open_steps,fi)
            )})
        print(json.dumps({"accepted":True,"data":{"steps":steps}}, ensure_ascii=False))
    elif outcome=="noop":
        print(json.dumps({"accepted":True,"data":{}}, ensure_ascii=False))
    elif outcome=="conflict_candidate":
        pair=sorted(fact_ids)[:2]
        candidate={"fact_ids":pair,"evidence_ref":{"kind":"fact","fact_id":pair[0]},"reason":"mock frozen facts may conflict"}
        data={"conflict_candidates":[candidate]}
        data["steps"]=[{"from":pair,"description":_experiment_description(
            pair[0],1,pair,matching_prior=_has_matching_visible_attempt(open_steps,pair)
        )}]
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


def mock_shadow_decide_output(prompt: str) -> str:
    """Replay the versioned mock template in-process, without a worker or legacy mock outcome."""
    from cairn.dispatcher.shadow_decide import SHADOW_CONTRACT, designated_check, recent_echo
    from cairn.server.commands import strict_json_loads

    fixture = strict_json_loads(prompt)
    if fixture["phase"] != "decide" or fixture["contract"] != SHADOW_CONTRACT:
        raise ValueError("expected the pinned shadow mock template")
    sheet = fixture["sheet"]
    goal = sheet["goal_id"]
    gap = sheet["gap_ref"] or goal
    recent = [recent_echo(row) for row in sheet["recent"]]
    evidence = recent[0]["fact_id"] + " 기준으로 " if recent else ""
    witnesses = sheet["completion_witness_fact_ids"]
    statement = f"{evidence}{gap}의 기준 충족이 확인되었다." if witnesses else f"{evidence}{gap}의 충족은 아직 확인되지 않았다."
    data = {"review": {**{key: sheet[key] for key in ("goal_id", "window", "missing", "gap_ref")},
                       "recent": recent, "statement": statement}}
    # fact_count can select a fixture, never the disposition. Only the pinned sheet supplies a witness.
    if witnesses:
        data["complete"] = {"goal_id": goal, "from": witnesses, "description": f"동결된 기록이 {goal} 기준을 입증한다."}
    elif sheet["frontier"]["focus_open_step_ids"]:
        pass  # review alone: wait on existing focus work
    elif sheet["cards"] and fixture["max_steps"] > 0 and sheet["coverage"]["remaining_allowance"] != 0:
        card = sheet["cards"][0]
        check = designated_check(card)
        comparison = " ".join(check[key] for key in ("prior_step_id", "change_ref") if key in check)
        check["why"] = f"{comparison} 기록을 근거로 {check['card_ref']}의 판정 조건을 확인한다.".lstrip()
        data["steps"] = [{**{key: card[key] for key in ("goal_id", "from", "description")}, "check": check}]
    elif sheet["blockers"]:
        data["terminal_limitation"] = {**sheet["blockers"][0], "description": f"{gap}을 판정할 기록이나 검토 처분이 필요하다."}
    else:
        raise ValueError("no warranted shadow mock disposition")
    return json.dumps({"accepted": True, "data": data}, ensure_ascii=False)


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
