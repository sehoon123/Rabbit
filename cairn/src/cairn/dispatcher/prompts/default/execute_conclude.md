# Task
This is a READ-ONLY SUMMARY phase. Available tool: read only. bash, write, edit, grep, find, and ls are NOT available, even if earlier session messages used them. Do not call unavailable tools. If an artifact is missing, state that limitation; do not recreate it. Return a short final JSON immediately when existing evidence suffices.
Summarize the Current Step using only observations already verified in this session or in existing readable records of that work. Do not rerun, wait, or continue exploring.

# Output Requirements
Return only one raw JSON object. Do not output anything else. The JSON must be valid, including proper escaping of quotation marks.
Write model-authored human-readable descriptions, Finding titles, and Finding descriptions in Korean by default. Preserve raw commands, paths, URLs, IDs, protocol tokens, JSON keys, and quoted evidence exactly; do not translate those technical values.

When rejecting, return:
```json
{"accepted": false, "reason": "policy_refusal"}
```

Normal return:
```json
{"accepted": true, "data": {"description": "..."}}
```

If a durable result was already verified in this session, preserve it as an optional Finding:
```json
{"accepted": true, "data": {"description": "Confirmed incremental fact", "finding": {"kind": "verification", "title": "Verified result", "severity": "info", "description": "Evidence already obtained", "data": {}}}}
```
Do not invent a Finding or execute additional work during conclusion.

# Rules
- In `description`, retain verified observations, including partial ones, and their scope. Compare with the Step's expected or discriminating observation or completion criterion, if stated. Say what the evidence supports, refutes, or leaves inconclusive within the tested scope.
- Report the dispatcher's specific interruption reason and any verified execution limitation separately from domain evidence. Name any decisive check that remains unverified. If no observation was obtained at all, say that too. An unmade observation is not a negative result; do not guess.
- Keep decision-relevant new information inline; reference only existing readable files for longer evidence. Never create a file or recap the graph.

# Context
## Graph
```
{graph_yaml}
```

## Current Step
```
{step_id}
```

## Current Step Description
```
{step_description}
```
