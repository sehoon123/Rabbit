# Task
READ-ONLY SUMMARY. Available tool: read only. Do not call any other tool, even if used earlier in this session. If an artifact is missing, state that limitation; do not recreate it. Return a short final JSON immediately when existing evidence suffices.
Summarize the Current Step using only observations already verified in this session or in existing readable records of that work. Do not rerun, wait, or continue exploring.

# Output Requirements
Return only one raw JSON object. Do not output anything else. The JSON must be valid, including proper escaping of quotation marks.
Write model-authored human-readable descriptions, Finding titles, and Finding descriptions in Korean by default. Preserve raw commands, paths, URLs, IDs, protocol tokens, JSON keys, and quoted evidence exactly; do not translate those technical values.

When rejecting, return:
```json
{"accepted": false, "reason": "policy_refusal"}
```

For a Step that was not a check, return `description` as usual:
```json
{"accepted": true, "data": {"description": "..."}}
```

For a check, also include `test_result` and `test` inside `data`:
```json
{"accepted": true, "data": {"description": "The complete fixture had zero READY rows.", "test_result": "not_observed", "test": {"key": "fixture-ready-rows", "question": "Does this fixture have READY rows?", "method": "Read every row in the fixture", "condition_fact_ids": ["f001"]}}}
```
- `test.key`: a stable lowercase ASCII slug (letters, digits, and single hyphen separators; at most 64 characters). Use the key named in the Step if present and reuse it for the same bounded check. Do not encode the Step ID, condition, or outcome in it.
- `test.question`: what was checked. `test.method`: optional, how and where the input was applied. Each is at most 512 UTF-8 bytes; omit `method` if unknown.
- `test.condition_fact_ids`: up to eight distinct existing Fact IDs for conditions that actually affected the result (128 UTF-8 bytes each). Don't invent IDs; use `[]` if none are known and describe any unrecorded conditions in `description`.
- `supported`: the observation supports the hypothesis, not independently verified evidence. Name any remaining evidence gaps.
- `not_observed`: the expected phenomenon was not observed within the tested scope and stated conditions. It does not establish that no vulnerability exists, or say what would happen under other conditions.
- `inconclusive`: the check did not answer the question; name the missing evidence.
- `execution_error`: a broken execution premise prevented a valid result; name it (such as session expiry, tool failure, or environment). Never report an execution error as a valid negative result.

If a durable result was already verified in this session, preserve it as an optional Finding:
```json
{"accepted": true, "data": {"description": "...", "finding": {"kind": "verification", "title": "...", "severity": "info", "description": "...", "data": {"endpoint": "https://example.test/search", "vulnerability_class": "xss", "input_point": "q"}}}}
```
Do not invent a Finding or execute additional work during conclusion.

# Rules
- In `description`, retain verified observations, including partial ones, and their scope. Compare with the Step's expected or discriminating observation or completion criterion, if stated. Say what the evidence supports, refutes, or leaves inconclusive within the tested scope.
- Report the dispatcher's specific interruption reason and any verified execution limitation separately from domain evidence. Name any decisive check that remains unverified. If no observation was obtained at all, say that too. An unmade observation is not a negative result; do not guess.
- During exploration, maintain the assigned workspace note (`{step_evidence_path}`): confirmed observations, conditions, evidence file locations, what remains unconfirmed, and next questions. Here, only read the existing note if useful; do not edit it, act on follow-ups, or report unconfirmed content as Facts.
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
