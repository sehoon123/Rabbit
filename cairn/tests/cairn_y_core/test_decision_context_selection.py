from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re

import pytest

from cairn.context_capacity import (
    FINDING_COHORT_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
)
from cairn.dispatcher.config import LocalConfig
from cairn.dispatcher import decision_context_selection
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICY, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    DECISION_ANNEX_FILENAME,
    DECISION_CONTEXT_FILENAME,
    DECISION_FACT_ORIGINALS_INDEX_FILENAME,
    DECISION_INDEX_FILENAME,
    DECISION_TEST_HISTORY_INDEX_FILENAME,
    GROUPED_HISTORY_DECISION_CONTEXT_POLICY,
    LEGACY_SELECTED_DECISION_CONTEXT_POLICY,
    MAX_DECISION_CONTEXT_UTF8_BYTES,
    MAX_DECISION_FACT_ORIGINAL_FILES,
    MAX_DECISION_FACT_ORIGINAL_FILE_UTF8_BYTES,
    MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES,
    MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES,
    MAX_DECISION_INCONCLUSIVE_TESTS_UTF8_BYTES,
    MAX_DECISION_PACKAGE_UTF8_BYTES,
    MAX_DECISION_RETRIEVAL_UTF8_BYTES,
    MAX_DECISION_STEP_EVIDENCE_REFS_UTF8_BYTES,
    MAX_DECISION_TEST_HISTORY_INITIAL_KEYS,
    MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY,
    MAX_DECISION_TEST_HISTORY_INITIAL_UTF8_BYTES,
    MAX_DECISION_TEST_HISTORY_LOOKUP_RECORDS,
    MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES,
    MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES,
    SELECTED_DECISION_CONTEXT_POLICY,
    _MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES,
    DecisionContextBudgetError,
    build_selected_decision_context,
)
from cairn.dispatcher.prompting import load_prompt
from cairn.dispatcher.runtime.cancellation import TaskCancellation
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.runtime.local_backend import LocalBackend
from cairn.dispatcher.runtime.process import ProcessResult
from cairn.dispatcher.runtime.step_recovery import worker_identity
from cairn.dispatcher.tasks import decide
from cairn.server.models import AdvanceConditionTransition, BindConditionTransition, EvidenceViewV2, Fact, Finding, ProjectDetail

from conftest import FakeClient, FakeDriver, FakeLease, make_config, make_decision_identity, make_project, make_step


_FACT_TEXT = "가" * 333 + "!"
_CREATED_AT = "2026-01-01T00:00:00Z"


def _scaled_project(count: int) -> ProjectDetail:
    project = make_project()
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    project.facts[1:] = [
        Fact(id=f"fact-{index:04d}", description=_FACT_TEXT,
             created_at=(start + timedelta(seconds=index)).strftime("%Y-%m-%dT%H:%M:%SZ"))
        for index in range(count)
    ]
    project.facts[2].source_fact_ids = ["fact-0000"]
    project.goals[0].from_ = ["fact-0001"]
    return project


def _pin(project: ProjectDetail, *, policy: str = SELECTED_DECISION_CONTEXT_POLICY):
    snapshot = project.model_dump_json(by_alias=True).encode("utf-8")
    identity = replace(make_decision_identity(), snapshot_sha256=hashlib.sha256(snapshot).hexdigest())
    pin = derive_decision_context_pin(
        snapshot, identity, project_id=project.project.id,
        project_created_at=project.project.created_at, policy=policy,
    )
    return snapshot, identity, pin


def _assert_read_budget(files: dict[str, bytes]) -> None:
    expected = {DECISION_CONTEXT_FILENAME, DECISION_ANNEX_FILENAME, DECISION_INDEX_FILENAME}
    assert len(files[DECISION_CONTEXT_FILENAME]) <= MAX_DECISION_CONTEXT_UTF8_BYTES
    assert len(files[DECISION_ANNEX_FILENAME]) + len(files[DECISION_INDEX_FILENAME]) <= MAX_DECISION_RETRIEVAL_UTF8_BYTES
    assert sum(map(len, files.values())) <= MAX_DECISION_PACKAGE_UTF8_BYTES
    index = json.loads(files[DECISION_INDEX_FILENAME])
    if "fact_originals" in index:
        assert index["fact_originals"] == DECISION_FACT_ORIGINALS_INDEX_FILENAME
        manifest = files[DECISION_FACT_ORIGINALS_INDEX_FILENAME]
        assert len(manifest) <= MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES
        originals = [row["original_file"] for line in manifest.splitlines() if (row := json.loads(line))["original_file"]]
        assert len(originals) <= MAX_DECISION_FACT_ORIGINAL_FILES
        assert all(len(files[path]) <= MAX_DECISION_FACT_ORIGINAL_FILE_UTF8_BYTES for path in originals)
        assert sum(len(files[path]) for path in originals) <= MAX_DECISION_FACT_ORIGINALS_UTF8_BYTES
        expected.update([index["fact_originals"], *originals])
    if "test_history" in index:
        assert index["test_history"] == DECISION_TEST_HISTORY_INDEX_FILENAME
        assert len(files[DECISION_TEST_HISTORY_INDEX_FILENAME]) <= MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES
        expected.add(DECISION_TEST_HISTORY_INDEX_FILENAME)
    assert set(files) == expected


def _history_key(files: dict[str, bytes], key: str) -> dict:
    node = json.loads(files[DECISION_TEST_HISTORY_INDEX_FILENAME])
    while "ranges" in node:
        [entry] = [row for row in node["ranges"] if row["first_key"] <= key <= row["last_key"]]
        assert len(files[entry["file"]]) <= MAX_DECISION_TEST_HISTORY_MANIFEST_UTF8_BYTES
        node = json.loads(files[entry["file"]])
    return node["keys"][key]


def _read_history(files: dict[str, bytes], key: str, cursor: dict | None) -> tuple[list, set[str]]:
    rows: list = []
    visited: set[str] = set()
    while cursor is not None:
        file = cursor["file"]
        assert file not in visited
        visited.add(file)
        assert len(files[file]) <= MAX_DECISION_TEST_HISTORY_LOOKUP_UTF8_BYTES
        groups = json.loads(files[file])["groups"]
        assert sum(len(group["records"]) for group in groups.values()) <= MAX_DECISION_TEST_HISTORY_LOOKUP_RECORDS
        group = groups[key]
        offset = cursor["record_offset"]
        assert 0 <= offset < len(group["records"])
        rows.extend(group["records"][offset:])
        cursor = group["next_cursor"]
        assert group["more_available"] is (cursor is not None)
    return rows, visited


@pytest.mark.parametrize("count", [100, 1_000, 3_000])
def test_selected_context_byte_budgets_at_scale(count: int) -> None:
    assert len(_FACT_TEXT.encode("utf-8")) == 1_000
    project = _scaled_project(count)
    truncated_fact = project.facts[2]
    truncated_fact.description += " Final fixture condition: review status READY."
    _, _, pin = _pin(project)
    package = pin.model_package()
    assert build_selected_decision_context(pin.frozen).files() == package.files()
    _, _, repeated = _pin(project)
    assert repeated.matches(pin.policy, pin.sha256)
    assert json.loads(pin.canonical_bytes) == {name: content.decode() for name, content in package.files()}
    _assert_read_budget(dict(package.files()))
    print(
        f"{count:,} synthetic Facts (1,000-byte baseline, one truncated selection): "
        f"context={len(package.context):,}, annex={len(package.annex):,}, index={len(package.index):,}, "
        f"total={len(package.context) + len(package.annex) + len(package.index):,} bytes"
    )

    selected = json.loads(package.context)
    annex = json.loads(package.annex)
    index = json.loads(package.index)
    selected_ids = {row["id"] for row in selected["facts"]}
    annex_ids = {row["id"] for row in annex["facts"]}
    assert selected_ids & annex_ids == {truncated_fact.id}
    assert len(selected_ids) == len(selected["facts"])
    assert len(annex_ids) == len(annex["facts"])
    assert {"origin", "fact-0000", "fact-0001", f"fact-{count - 1:04d}"} <= selected_ids
    reread, *unselected = annex["facts"]
    assert reread["id"] == truncated_fact.id
    assert reread["description"] == truncated_fact.description
    assert reread["reread_of_selected"] is True
    assert "description_truncated" not in reread
    assert unselected and all(row["description"] == _FACT_TEXT for row in unselected)
    assert index["annex_facts"][0]["reread_of_selected"] is True
    assert [row["fact_id"] for row in index["annex_facts"]] == [row["id"] for row in annex["facts"]]
    assert index["excluded"]["facts_by_kind"] == {"observation": count + 1 - len(selected_ids | annex_ids)}
    assert "fact-0017" not in package.index.decode("utf-8")
    assert "Unstaged text and records are unavailable; omission is not absence." in index["advisory"]


def test_failed_step_is_required_decision_context_with_breaker_reason() -> None:
    project = make_project()
    failed = make_step("s-failed").model_copy(update={
        "worker": None,
        "goal_id": project.goals[0].id,
        "concluded_at": "2026-01-01T00:00:03Z",
        "outcome": "failed",
        "failure_reason": "provider_error",
        "failure_count": 3,
    })
    project.steps.append(failed)

    _, _, pin = _pin(project)
    selected = json.loads(pin.model_package().context)

    assert selected["failed_steps"] == [{
        "id": "s-failed",
        "goal_id": project.goals[0].id,
        "consecutive_failure_count": 3,
        "failure_reason": "provider_error",
        "description": "investigate",
    }]
    assert all(step["id"] != "s-failed" for step in selected["open_steps"])


def test_negative_results_at_scale_do_not_grow_mandatory_context() -> None:
    project = _scaled_project(3_001)
    for fact in project.facts[1:-1]:
        fact.kind = "negative_result"
    failure = project.facts[-1]
    failure.kind = "execution_error"
    failure.description = "The fixture reader failed."

    _, _, pin = _pin(project)
    package = pin.model_package()
    _assert_read_budget(dict(package.files()))
    context = json.loads(package.context)
    assert context["unresolved_failures"] == [{
        "fact_id": failure.id, "kind": "execution_error", "description": failure.description,
        "condition_reason": "condition_unrecorded",
    }]
    # A negative at the active Goal's premise is still relevant, not suppressed.
    assert context["facts"][2]["id"] == "fact-0001"
    assert context["facts"][2]["kind"] == "negative_result"
    assert json.loads(package.index)["excluded"]["facts_by_kind"]["negative_result"] > 0


def test_test_history_initial_prefers_matching_conditions_over_more_recent_results() -> None:
    project = _scaled_project(300)
    project.goals[0].from_ = ["origin", "fact-0001"]
    question = "가" * 150
    for fact in project.facts[4:201]:
        fact.kind = "negative_result"
        fact.test_key = "fixture-ready"
        fact.test_question = question
        fact.test_result = "not_observed"
        fact.test_condition_fact_ids = ["origin", "fact-0000"]
    relevant = project.facts[4]
    relevant.test_condition_fact_ids = ["fact-0001", "origin"]

    _, _, pin = _pin(project)
    package = pin.model_package()
    _assert_read_budget(dict(package.files()))
    group = json.loads(package.context)["test_history_initial"]["fixture-ready"]
    assert group["records"][0] == [relevant.id, "not_observed", question, None, ["fact-0001", "origin"], False]
    assert group["more_available"] is True
    files = dict(package.staged_files())
    remainder, _ = _read_history(files, "fixture-ready", group["next_cursor"])
    assert len({row[0] for row in group["records"] + remainder}) == 197


def test_truncated_selected_fact_takes_annex_budget_before_unselected_facts() -> None:
    project = _scaled_project(100)
    _, _, baseline = _pin(project)
    assert json.loads(baseline.model_package().annex)["facts"]  # Unselected Facts could otherwise fit.

    fact = project.facts[2]
    fact.description = "x" * 15_000
    _, _, pin = _pin(project)
    package = pin.model_package()
    _assert_read_budget(dict(package.files()))
    [reread] = json.loads(package.annex)["facts"]
    assert reread["id"] == fact.id
    assert reread["reread_of_selected"] is True
    assert reread["description"] == fact.description
    assert "description_truncated" not in reread


@pytest.mark.parametrize(("description", "competing_fact"), [
    ("가" * 6_000, False),
    ('\x00"\\가' * 2_200, True),
], ids=["oversized-utf8", "escaped-text-in-remaining-budget"])
def test_oversized_annex_fact_stages_largest_prefix_with_original_and_omitted_lengths(
    description: str, competing_fact: bool,
) -> None:
    project = make_project()
    fact = project.facts[1]
    fact.description = description
    if competing_fact:
        project.facts.append(Fact(id="f002", description="x" * 9_000))
        project.goals[0].from_ = ["f002"]
    _, _, pin = _pin(project)
    package = pin.model_package()
    _assert_read_budget(dict(package.files()))
    rows = json.loads(package.annex)["facts"]
    assert [row["id"] for row in rows] == (["f002", fact.id] if competing_fact else [fact.id])
    partial = rows[-1]
    prefix = partial["description"]
    original_bytes = len(description.encode("utf-8"))
    assert description.startswith(prefix)
    assert 1_024 < len(prefix.encode("utf-8")) < original_bytes
    assert partial["reread_of_selected"] is True
    assert partial["description_truncated"] is True
    assert partial["description_original_utf8_bytes"] == original_bytes
    assert partial["description_omitted_utf8_bytes"] == original_bytes - len(prefix.encode("utf-8"))

    def size(row: dict) -> int:
        return len(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    next_prefix = description[:len(prefix) + 1]
    extended = {**partial, "description": next_prefix,
                "description_omitted_utf8_bytes": original_bytes - len(next_prefix.encode("utf-8"))}
    remaining = MAX_DECISION_RETRIEVAL_UTF8_BYTES - len(package.annex) - len(package.index)
    limit = min(_MAX_PARTIAL_ANNEX_FACT_ROW_UTF8_BYTES, size(partial) + remaining)
    assert size(partial) <= limit < size(extended)


def test_selected_context_stages_prioritized_oversized_fact_originals() -> None:
    project = _scaled_project(100)
    priority, too_large, next_fit, no_room = (
        project.facts[2], project.facts[-1], project.facts[-2], project.facts[-3]
    )
    for fact, size in zip((priority, too_large, next_fit, no_room), (29_000, 35_000, 29_000, 29_000)):
        fact.description = "x" * size + f"\nFinal observation for {fact.id}: 가"

    _, _, pin = _pin(project)
    package = pin.model_package()
    files = dict(package.files())
    _assert_read_budget(files)
    index = json.loads(package.index)
    originals = [json.loads(line) for line in files[index["fact_originals"]].splitlines()]
    assert [row["fact_id"] for row in originals] == [priority.id, too_large.id, next_fit.id, no_room.id]
    assert [row["original_file"] is not None for row in originals] == [True, False, True, False]
    visible_sizes = {}
    for component in (package.context, package.annex):
        for row in json.loads(component)["facts"]:
            visible_sizes[row["id"]] = max(visible_sizes.get(row["id"], 0), len(row["description"].encode()))
    for fact, row in zip((priority, too_large, next_fit, no_room), originals, strict=True):
        original = fact.description.encode()
        assert row["description_original_utf8_bytes"] == len(original)
        assert row["description_omitted_utf8_bytes"] == len(original) - visible_sizes.get(fact.id, 0) > 0
        if row["original_file"]:
            assert files[row["original_file"]] == original
    assert b"Final observation for fact-0001" not in package.context + package.annex
    assert package.files() == build_selected_decision_context(pin.frozen).files()


@pytest.mark.parametrize("count", [100, 1_000, 3_000])
def test_test_history_lookup_keeps_decide_package_bounded_and_deterministic_at_scale(count: int) -> None:
    project = _scaled_project(count)
    for index, fact in enumerate(project.facts[1:]):
        fact.test_key = "fixture-ready" if index < count - 1 else "fixture-other"
        fact.test_result = "supported"
        fact.test_question = "Q" * 512
        fact.test_method = "M" * 512
        fact.test_condition_fact_ids = ["origin", "fact-0000"]

    _, _, pin = _pin(project)
    package = pin.model_package()
    files = dict(package.files())
    staged = dict(package.staged_files())
    _assert_read_budget(files)
    initial = json.loads(package.context)["test_history_initial"]
    assert len(initial) <= MAX_DECISION_TEST_HISTORY_INITIAL_KEYS
    initial_ids = {row[0] for group in initial.values() for row in group["records"]}
    assert {row["fact_id"] for row in json.loads(package.index)["test_results"]} == initial_ids
    assert len(json.dumps(initial, ensure_ascii=False, separators=(",", ":")).encode()) <= (
        MAX_DECISION_TEST_HISTORY_INITIAL_UTF8_BYTES
    )
    first = initial["fixture-ready"]
    assert 0 < len(first["records"]) <= MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY
    assert first["more_available"] is True and first["next_cursor"] is not None
    assert first["next_cursor"]["file"] not in files
    remainder, pages = _read_history(staged, "fixture-ready", first["next_cursor"])
    rows = first["records"] + remainder
    assert len(rows) == count - 1
    assert {row[0] for row in rows} == {fact.id for fact in project.facts[1:-1]}
    assert all(row[1:] == ["supported", "Q" * 512, "M" * 512, ["origin", "fact-0000"], False] for row in rows)
    assert first["page_count"] == _history_key(staged, "fixture-ready")["page_count"] == len(pages)
    assert initial["fixture-other"]["more_available"] is False
    assert initial["fixture-other"]["next_cursor"] is None

    manifest_size = len(files[DECISION_TEST_HISTORY_INDEX_FILENAME])
    mandatory_size = sum(map(len, files.values()))
    lookup_size = sum(len(content) for name, content in staged.items() if name not in files)
    print(
        f"{count:,} test records (512-byte questions/methods): base={len(package.context):,}, "
        f"manifest={manifest_size:,}, package={mandatory_size:,}, lookup={lookup_size:,}, "
        f"staged={mandatory_size + lookup_size:,} bytes"
    )
    assert package.staged_files() == build_selected_decision_context(pin.frozen).staged_files()
    assert _pin(project)[2].sha256 == pin.sha256
    assert json.loads(pin.canonical_bytes) == {name: content.decode() for name, content in files.items()}


def test_test_history_manifest_routes_to_keys_outside_initial_selection() -> None:
    project = _scaled_project(3_000)
    for index, fact in enumerate(project.facts[1:]):
        fact.test_key = f"{'fixture-' * 7}{index:08d}"
        fact.test_question = "Is READY recorded?"
        fact.test_condition_fact_ids = ["origin"]

    package = _pin(project)[2].model_package()
    files = dict(package.staged_files())
    _assert_read_budget(dict(package.files()))
    initial = json.loads(package.context)["test_history_initial"]
    assert len(initial) == MAX_DECISION_TEST_HISTORY_INITIAL_KEYS
    manifest = json.loads(files[DECISION_TEST_HISTORY_INDEX_FILENAME])
    assert manifest["columns"] == [
        "fact_id", "test_result", "test_question", "test_method", "test_condition_fact_ids", "superseded",
    ]
    assert "ranges" in manifest
    for fact in [project.facts[3], project.facts[1_500], project.facts[-4]]:
        assert fact.test_key not in initial
        key = _history_key(files, fact.test_key)
        rows, pages = _read_history(files, fact.test_key, key["first_cursor"])
        assert rows == [[fact.id, None, fact.test_question, None, ["origin"], False]]
        assert key["page_count"] == len(pages) == 1


def test_test_history_lookup_paginates_by_serialized_utf8_bytes_before_record_limit() -> None:
    project = _scaled_project(30)
    for fact in project.facts[1:]:
        fact.test_key = "escaped-status"
        fact.test_question = "Q" + "\x01" * 511
        fact.test_method = "M" + "\x01" * 511
        fact.test_condition_fact_ids = ["origin"]

    package = _pin(project)[2].model_package()
    files = dict(package.staged_files())
    first = json.loads(package.context)["test_history_initial"]["escaped-status"]
    assert len(first["records"]) == 1 < MAX_DECISION_TEST_HISTORY_INITIAL_RECORDS_PER_KEY
    key = _history_key(files, "escaped-status")
    rows, pages = _read_history(files, "escaped-status", key["first_cursor"])
    assert len(rows) == 30
    assert key["page_count"] == len(pages) > 2
    assert all(row[2:4] == [project.facts[1].test_question, project.facts[1].test_method] for row in rows)
    assert first["records"] + _read_history(files, "escaped-status", first["next_cursor"])[0] == rows


def test_oversized_annex_fact_retains_text_when_provenance_alone_would_exceed_cap() -> None:
    project = _scaled_project(1_500)
    fact = project.facts[2]
    fact.description = "가" * 6_000
    fact.source_fact_ids = [item.id for item in project.facts[3:]]
    _, _, pin = _pin(project)
    package = pin.model_package()
    _assert_read_budget(dict(package.files()))
    reread = json.loads(package.annex)["facts"][0]
    assert reread["id"] == fact.id
    assert reread["reread_of_selected"] is True
    assert reread["description_truncated"] is True
    assert len(reread["description"].encode("utf-8")) > 1_024
    assert reread["source_fact_ids"] == fact.source_fact_ids[:4]
    assert reread["source_fact_ids_omitted"] == len(fact.source_fact_ids) - 4


def _add_evidence_correction(project: ProjectDetail) -> None:
    corrected, replacement, failure = project.facts[3:6]
    corrected.kind = "negative_result"
    replacement.description = "The reviewed fixture is available after the correction."
    failure.kind = "execution_error"
    failure.description = "Fixture validation remains blocked under the old condition."
    bound_ref = {"scope_id": "ecs_" + "a" * 32, "generation": 1}
    current_ref = {**bound_ref, "generation": 2}
    operator = {"actor_id": "user:test", "actor_kind": "operator", "created_at": _CREATED_AT}
    bound_audit = {**operator, "event_type": "evidence.condition.bound", "event_seq": 1}
    fact_assessments = []
    for fact in sorted(project.facts, key=lambda item: item.id):
        row = {"fact_id": fact.id, "status": "condition_unrecorded", "reason_codes": ["condition_never_bound"]}
        if fact.id == corrected.id:
            row.update(status="superseded", reason_codes=["superseded", "condition_never_bound"],
                       review={"reason_code": "superseded", "root_fact_id": fact.id, "path_fact_ids": [fact.id]})
        elif fact.id == failure.id:
            row.update(status="needs_review", reason_codes=["bound_generation_stale"], bound_ref=bound_ref,
                       current_ref=current_ref, assertion_event=bound_audit,
                       review={"reason_code": "stale_binding", "root_fact_id": fact.id, "path_fact_ids": [fact.id]})
        fact_assessments.append(row)
    project.evidence = EvidenceViewV2.model_validate({
        "policy": "rabbit:evidence-current-use:v2",
        "condition_heads": [{
            "condition_ref": current_ref,
            "scope_label": "Fixture validation scope",
            "version_event": {**operator, "event_type": "evidence.condition.advanced", "event_seq": 2},
        }],
        "condition_history": [
            {"command": "bind", "event_seq": 1, "fact_id": failure.id,
             "condition_ref": bound_ref, "creates_scope": True, "expected_assertion_event_seq": None},
            {"command": "advance", "event_seq": 2, "condition_ref": current_ref},
        ],
        "fact_assessments": fact_assessments,
        "step_reviews": [],
        "relations": [{
            "command": "supersedes", "replaced_fact_id": corrected.id, "replacement_fact_id": replacement.id,
            "evidence_ref": {"kind": "fact", "fact_id": replacement.id},
            "reason": "Operator verified the corrected fixture.",
            "audit": {**operator, "event_type": "evidence.relation.supersedes",
                      "authority": "operator_correction", "event_seq": 3},
        }],
    }, strict=True)


@pytest.mark.parametrize("tip", ["condition-head", "bound-assertion"])
def test_decision_context_budget_inputs_sha256_tracks_material_condition_tip(tip: str) -> None:
    project = _scaled_project(10)
    _add_evidence_correction(project)
    evidence = project.evidence
    assert isinstance(evidence, EvidenceViewV2)
    budget_inputs_sha256 = decision_context_selection.decision_context_budget_inputs_sha256
    initial_key = budget_inputs_sha256(project)
    _, _, before = _pin(project)

    [head] = evidence.condition_heads
    if tip == "condition-head":
        # Advancing an already stale binding leaves every required signal the same.
        current = head.condition_ref.model_copy(update={"generation": 3})
        head.condition_ref = current
        head.version_event = head.version_event.model_copy(update={"event_seq": 4})
        evidence.condition_history.append(AdvanceConditionTransition(command="advance", condition_ref=current, event_seq=4))
        for assessment in evidence.fact_assessments:
            if assessment.bound_ref is not None:
                assessment.current_ref = current
    else:
        # Bind a Fact that is neither mandatory origin nor an error; it emits no new required signal.
        observation = project.facts[-1]
        assertion = next(row.assertion_event for row in evidence.fact_assessments if row.assertion_event is not None)
        assessment = next(row for row in evidence.fact_assessments if row.fact_id == observation.id)
        assessment.bound_ref = assessment.current_ref = head.condition_ref
        assessment.assertion_event = assertion.model_copy(update={"event_seq": 4})
        assessment.reason_codes = ["current_generation_match"]
        assessment.status = "usable"
        evidence.condition_history.append(BindConditionTransition(
            command="bind", event_seq=4, fact_id=observation.id, condition_ref=head.condition_ref,
            creates_scope=False, expected_assertion_event_seq=None,
        ))

    _, _, after = _pin(project)  # Strictly revalidates the modified projection and its history.
    before_context, after_context = (json.loads(pin.model_package().context) for pin in (before, after))
    assert before_context["facts"][0] == after_context["facts"][0]  # Required origin, not optional selections.
    for key in ("top_level_goals", "progress", "open_steps", "unresolved_failures", "evidence"):
        assert before_context[key] == after_context[key]
    assert budget_inputs_sha256(after.frozen.detail) != initial_key


def test_test_history_lookup_preserves_superseded_unkeyed_and_unfinished_records() -> None:
    project = _scaled_project(100)
    _add_evidence_correction(project)
    corrected, unkeyed = project.facts[3:5]
    corrected.test_result = "not_observed"
    unkeyed.test_result = "inconclusive"
    keyed = [corrected, *project.facts[6:]]
    for fact in keyed:
        fact.test_key = "fixture-ready"
        fact.test_question = "Is the recorded READY status present?"
        fact.test_method = "가" * 160
        fact.test_condition_fact_ids = ["origin", "fact-0000"]
    # A recorded identity without an outcome is still historical, not a negative result.
    for fact in keyed[2:]:
        fact.test_result = "inconclusive"
    _, _, pin = _pin(project)
    package = pin.model_package()
    files = dict(package.staged_files())
    _assert_read_budget(dict(package.files()))
    key = _history_key(files, "fixture-ready")
    rows, pages = _read_history(files, "fixture-ready", key["first_cursor"])
    assert len(pages) == key["page_count"] > 1
    by_id = {row[0]: row for row in rows}
    assert len(rows) == len(by_id) == len(keyed)
    assert by_id.keys() == {fact.id for fact in keyed}
    assert by_id[corrected.id] == [corrected.id, "not_observed", corrected.test_question, corrected.test_method,
                                  ["origin", "fact-0000"], True]
    assert by_id[keyed[1].id][1] is None
    unkeyed_rows, _ = _read_history(files, "", _history_key(files, "")["first_cursor"])
    assert unkeyed_rows == [[unkeyed.id, "inconclusive", None, None, None, False]]
    gaps = json.loads(package.context)["inconclusive_tests"]
    assert 0 < len(gaps["rows"]) < gaps["count"] == len(keyed) - 1
    assert len(json.dumps(gaps, ensure_ascii=False, separators=(",", ":")).encode()) <= (
        MAX_DECISION_INCONCLUSIVE_TESTS_UTF8_BYTES
    )


def test_step_evidence_refs_are_bounded_and_offer_pending_steps_without_produced_facts() -> None:
    interrupted = make_step("s100").model_copy(update={
        "worker": None, "goal_id": "g001", "description": "Read\nthe fixture", "created_at": "2026-01-02T00:00:00Z",
    })
    project = make_project(steps=[interrupted, *(
        make_step(f"s{index:03d}").model_copy(update={"abandoned": True, "description": _FACT_TEXT})
        for index in range(100)
    )])
    _, _, pin = _pin(project)
    context = json.loads(pin.model_package().context)
    refs = context["step_evidence"]
    assert 0 < len(refs) < len(project.steps)
    assert refs[0] == {"step_id": interrupted.id, "path": "evidence/s100.md", "summary": "Read the fixture"}
    assert len(json.dumps(refs, ensure_ascii=False, separators=(",", ":")).encode()) <= (
        MAX_DECISION_STEP_EVIDENCE_REFS_UTF8_BYTES
    )


def test_required_fact_originals_index_over_budget_names_failure(monkeypatch) -> None:
    project = make_project()
    project.facts[1].description = "가" * 6_000
    monkeypatch.setattr(decision_context_selection, "MAX_DECISION_FACT_ORIGINALS_INDEX_UTF8_BYTES", 16)
    with pytest.raises(DecisionContextBudgetError, match="required Decide Fact originals index.*UTF-8 byte budget"):
        _pin(project)


def test_decide_prompt_uses_test_history_and_distinguishes_evidence_gaps_from_absence() -> None:
    prompt = load_prompt("default", "decide.md")
    assert "`test_history_initial` for the relevant key and conditions first" in prompt
    assert "Look up more history only if needed" in prompt
    assert "With `more_available`, use `next_cursor.file`" in prompt
    assert "every available `test_history` page" not in prompt
    assert "`test_method` alongside `test_condition_fact_ids`" in prompt
    assert "Verify common conditions and differences first" in prompt
    assert "Never copy a prior result onto a new feature" in prompt
    assert "missing premises in `inconclusive_tests` and `unresolved_failures` first" in prompt
    assert "repeats under unchanged conditions" in prompt
    assert "unexamined features and different questions" in prompt
    assert "Direction-level stagnation is not target-wide absence" in prompt


def test_large_staged_package_preserves_open_steps_constraints_and_frozen_candidate_authority(
    monkeypatch, tmp_path,
) -> None:
    project = _scaled_project(3_000)
    _add_evidence_correction(project)
    project.hints[0].content = "Only use the approved fixture. Do not use production data."
    completed_goal_id = "g-completed"
    project.goals.append(project.goals[0].model_copy(update={"id": completed_goal_id, "status": "completed"}))
    inactive_open = make_step("s-inactive-open").model_copy(update={
        "goal_id": completed_goal_id, "worker": None, "description": _FACT_TEXT,
    })
    runnable = inactive_open.model_copy(update={"id": "s-runnable", "goal_id": "g001"})
    project.steps = [
        make_step("s-closed").model_copy(update={"to": "fact-0001", "concluded_at": _CREATED_AT}),
        make_step("s-abandoned").model_copy(update={"abandoned": True}),
        make_step("s-reconciliation"),
        inactive_open,
        runnable,
    ]
    project.reconciliation_required_step_ids = ["s-reconciliation"]
    for step in project.steps:
        step.from_ = ["fact-0001"]
    project.facts[18].artifact_ids = ["artifact-omitted"]
    project.facts[18].description = "Unstaged historical evidence. " + _FACT_TEXT
    project.facts[2].description = "가" * 6_000 + " Final fixture condition."
    project.facts[2].test_key = "fixture-conditions"
    project.facts[2].test_question = "Were the fixture conditions recorded?"
    project.facts[2].test_result = "supported"
    project.facts[2].test_condition_fact_ids = ["origin"]
    project.facts[2].test_method = "Read the frozen fixture."
    snapshot, identity, pin = _pin(project)
    project.facts[2].test_method = "Live revision method must not be staged."
    config = make_config()
    config.runtime.execution = "local"
    config.container = None
    config.local = LocalConfig(workspace_root=str(tmp_path / "workspace"))
    backend = LocalBackend(config.local)
    client = FakeClient(project)
    driver = FakeDriver()
    worker = config.workers[0]
    store = DecisionRecoveryStore(tmp_path / "recovery")
    record = store.new_record(project.project, worker, "event", worker_identity(worker))
    record.update(asdict(identity), status="running", context_policy=pin.policy, context_sha256=pin.sha256,
                  snapshot_json=snapshot.decode("utf-8"))
    store.save(record)
    package_directories = []

    def run_with_package(*_args, **_kwargs):
        [prompt] = driver.execute_prompts
        assert prompt.count(project.hints[0].content) == 1
        match = re.search(r"^(.+/decision-context\.json)$", prompt, re.MULTILINE)
        assert match is not None
        directory = Path(match.group(1)).parent
        package_directories.append(directory)
        files = {path.name: path.read_bytes() for path in directory.iterdir()}
        assert files == dict(pin.model_package().staged_files())
        _assert_read_budget(dict(pin.model_package().files()))
        key = _history_key(files, "fixture-conditions")
        [record], _ = _read_history(files, "fixture-conditions", key["first_cursor"])
        assert record[3] == "Read the frozen fixture."
        assert all(str(directory / name) in prompt for name in (
            DECISION_CONTEXT_FILENAME, DECISION_ANNEX_FILENAME, DECISION_INDEX_FILENAME,
        ))
        assert DECISION_FACT_ORIGINALS_INDEX_FILENAME in files and DECISION_TEST_HISTORY_INDEX_FILENAME in files
        assert project.hints[0].content.encode() not in b"".join(files.values())
        for omitted in (b"fact-0017", b"fact-0018", b"artifact-omitted", b"Unstaged historical evidence"):
            assert omitted not in b"".join(files.values())

        context = json.loads(files[DECISION_CONTEXT_FILENAME])
        assert context["progress"]["open"] == context["progress"]["pending"] == 1
        assert context["progress"]["working"] == 0
        assert context["progress"]["reconciliation_required"] == 1
        assert [(row["goal_id"], row["status"], row["open"]) for row in context["progress"]["goals"]] == [
            (completed_goal_id, "completed", 0), ("g001", "active", 1),
        ]
        assert [row["id"] for row in context["open_steps"]] == [runnable.id]
        assert context["open_steps"][0]["description_truncated"] is True
        assert context["unresolved_failures"] == [{
            "fact_id": "fact-0004", "kind": "execution_error", "condition_reason": "bound_generation_stale",
            "description": "Fixture validation remains blocked under the old condition.",
        }]
        assert context["evidence"]["relations"][0]["reason"] == "Operator verified the corrected fixture."
        assert context["evidence"]["unresolved_conditions"] == [
            {"fact_id": "fact-0004", "reason_code": "bound_generation_stale"},
        ]
        assert {"fact-0002", "fact-0003", "fact-0004"} <= {row["id"] for row in context["facts"]}
        # No ordinary mutations: an open Step must still authorize the no-op.
        return ProcessResult(0, json.dumps({"accepted": True, "data": {"conflict_candidates": [
            {"fact_ids": ["fact-0017", "origin"], "evidence_ref": {"kind": "fact", "fact_id": "fact-0018"},
             "reason": "Check historical fixture notes."},
            {"fact_ids": ["fact-0018", "origin"], "evidence_ref": {"kind": "artifact", "artifact_id": "artifact-omitted"},
             "reason": "Check the archived fixture."},
        ]}}), "")

    monkeypatch.setattr(decide, "get_driver", lambda *_a, **_k: driver)
    monkeypatch.setattr(decide.HeartbeatLease, "for_decision", lambda *_a, **_k: FakeLease())
    monkeypatch.setattr(decide, "run_worker_process", run_with_package)
    assert decide.run_decide_task(
        config, client, backend, project.project.id, worker, identity,
        record["release_key"], record["commit_key"], TaskCancellation(), store,
    ) == "success"
    [directory] = package_directories
    assert not directory.exists()
    [(_, _, delta, _)] = client.applied_plans
    assert delta.no_op.kind == "work_remains"
    assert [item.fact_ids for item in delta.conflict_candidates] == [
        ["fact-0017", "origin"], ["fact-0018", "origin"],
    ]
    assert delta.candidate_model.driver == "mock"
    assert store.load(project.project.id)["snapshot_json"].encode("utf-8") == snapshot


@pytest.mark.parametrize("component", ["origin", "top-level goals", "global progress overview", "open steps", "unresolved failures"])
def test_required_context_component_over_budget_names_failure(component: str) -> None:
    project = make_project()
    huge = "가" * MAX_DECISION_CONTEXT_UTF8_BYTES
    if component == "origin":
        project.facts[0].description = huge
    elif component == "top-level goals":
        project.goals[0].description = huge
    elif component == "global progress overview":
        project.goals.extend(project.goals[0].model_copy(update={
            "id": f"subgoal-{index}", "parent_goal_id": "g001", "description": _FACT_TEXT,
        }) for index in range(100))
    elif component == "open steps":
        project.steps = [
            make_step(f"step-{index}").model_copy(update={"description": _FACT_TEXT, "worker": None})
            for index in range(100)
        ]
    else:
        project.facts.extend(Fact(id=f"failure-{index}", kind="execution_error", description=_FACT_TEXT)
                             for index in range(200))
    with pytest.raises(DecisionContextBudgetError, match=f"required Decide {component}.*UTF-8 bytes"):
        _pin(project)


def test_legacy_decision_context_pins_preserve_in_flight_journal_bytes() -> None:
    project = make_project()
    _, _, full_v1 = _pin(project, policy=DECISION_CONTEXT_POLICY)
    _, _, selected_v1 = _pin(project, policy=LEGACY_SELECTED_DECISION_CONTEXT_POLICY)
    _, _, current = _pin(project)
    # Digests from e26d17c (full-v1) and 6312aaf (selected-v1 without failures or test records).
    assert full_v1.sha256 == "5573c156c529f1965e84ba95d0b74ffa26c9f35424aa14d199e52873e9198060"
    assert selected_v1.sha256 == "06f9183102541e8a7326edbd37306b4b8cdd71062efa57168825c9c0e078ba78"
    assert not full_v1.matches(current.policy, current.sha256)
    assert not selected_v1.matches(current.policy, current.sha256)
    assert not current.matches(selected_v1.policy, selected_v1.sha256)
    assert full_v1.model_package().files() == selected_v1.model_package().files()
    assert len(selected_v1.model_package().files()) == 3
    assert json.loads(selected_v1.model_package().context)["policy"] == LEGACY_SELECTED_DECISION_CONTEXT_POLICY


def test_selected_v2_reconstructs_pinned_grouped_history_bytes() -> None:
    project = _scaled_project(3)
    fact = project.facts[2]
    fact.test_key = "fixture-ready"
    fact.test_result = "supported"
    fact.test_question = "Was the fixture ready?"
    fact.test_method = "Read the snapshot."
    fact.test_condition_fact_ids = ["origin"]

    _, _, pin = _pin(project, policy=GROUPED_HISTORY_DECISION_CONTEXT_POLICY)
    assert pin.sha256 == "9ad9225738cc2576d375b2d4e05b2e6b4852c27a55534592febcbd607bd180ed"
    files = dict(pin.model_package().staged_files())
    assert json.loads(pin.canonical_bytes) == {name: content.decode() for name, content in files.items()}
    manifest = json.loads(files[DECISION_TEST_HISTORY_INDEX_FILENAME])
    assert manifest["record_count"] == 1 and manifest["pages"][0]["first_key"] == fact.test_key


def test_selected_v3_reconstructs_pinned_on_demand_history_bytes() -> None:
    project = _scaled_project(3)
    fact = project.facts[2]
    fact.test_key = "fixture-ready"
    fact.test_result = "supported"
    fact.test_question = "Was the fixture ready?"
    fact.test_method = "Read the snapshot."
    fact.test_condition_fact_ids = ["origin"]
    project.findings.append(Finding(
        id="finding-ready", title="Fixture is ready", description="A fixture observation",
        fact_id=fact.id, created_at=_CREATED_AT,
    ))

    _, _, pin = _pin(project, policy="rabbit:decision-context:selected-v3")
    # Digest from f5430f7, before selected-v4 added findings to the index.
    assert pin.sha256 == "ac0baa87cecb28c5a791826f7a43e4ef89567fccfe02e6382f08bbac9f308f24"


def _reportable_finding(finding_id: str, fact: Fact, *, problem: str = "known", title: str = "Known issue") -> Finding:
    return Finding(
        id=finding_id, title=title, description="Saved fixture observation",
        kind="security_vulnerability", severity="high", fact_id=fact.id, created_at=fact.created_at or _CREATED_AT,
        data={
            "endpoint": f"https://example.test/{problem}", "vulnerability_class": "fixture-record", "input_point": "status",
        },
    )


def test_finding_cohort_summary_collapses_64_duplicates_before_fitting() -> None:
    project = _scaled_project(65)
    project.findings = [
        _reportable_finding(f"v{index:03d}", fact) for index, fact in enumerate(project.facts[1:-1], start=1)
    ] + [_reportable_finding("v065", project.facts[-1], problem="new", title="New issue")]
    # Host case and explicit default port do not create another strict cohort.
    project.findings[-2].data["endpoint"] = "https://EXAMPLE.test:443/known"
    _, _, old_pin = _pin(project, policy=RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY)
    old_rows = json.loads(old_pin.model_package().index)["finding_summary"]
    assert len(old_rows) == 25
    assert {row["title"] for row in old_rows} == {"Known issue"}

    _, _, pin = _pin(project)
    index = json.loads(pin.model_package().index)
    assert index["finding_summary"] == [
        {
            "finding_id": "v001", "title": "Known issue", "severity": "high", "endpoint": "https://example.test/known",
            "vulnerability_class": "fixture-record", "fact_id": "fact-0000", "occurrence_count": 64,
            "latest_finding_id": "v064", "latest_fact_id": "fact-0063",
        },
        {
            "finding_id": "v065", "title": "New issue", "severity": "high", "endpoint": "https://example.test/new",
            "vulnerability_class": "fixture-record", "fact_id": "fact-0064", "occurrence_count": 1,
            "latest_finding_id": "v065", "latest_fact_id": "fact-0064",
        },
    ]
    assert index["excluded"]["findings"] == len(project.findings) == 65
    assert pin.frozen.detail.findings == project.findings


def test_selected_v8_finding_summary_renders_the_cohort_endpoint_instead_of_the_raw_url() -> None:
    project = _scaled_project(3)
    for fact in project.facts[1:]:
        finding = _reportable_finding(f"finding-{fact.id}", fact)
        finding.data["url"] = f"https://example.test/evidence/{fact.id}"
        project.findings.append(finding)
    first, _, singleton = project.findings
    del singleton.data["endpoint"]

    _, _, pin = _pin(project, policy=FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY)
    rows = json.loads(pin.model_package().index)["finding_summary"]
    assert {row["finding_id"]: (row["endpoint"], row["occurrence_count"]) for row in rows} == {
        first.id: ("https://example.test/known", 2), singleton.id: ("", 1),
    }

    _, _, raw_pin = _pin(project, policy=RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY)
    raw = json.loads(raw_pin.model_package().index)["finding_summary"]
    assert [row["endpoint"] for row in raw] == [finding.data["url"] for finding in project.findings]


def test_finding_cohort_summary_prioritizes_goal_cohorts_then_recent_changes_then_id() -> None:
    project = _scaled_project(15)
    project.facts[2].source_fact_ids = []  # Only the repeat is a Goal premise.
    producer = make_step().model_copy(update={
        "from_": ["origin"], "goal_id": project.goals[0].id, "worker": None,
        "to": project.facts[3].id, "concluded_at": project.facts[3].created_at,
    })
    project.steps = [producer]
    project.facts[3].producer_step_id = producer.id
    project.findings = [
        _reportable_finding(finding_id, fact, problem=problem)
        for fact, (finding_id, problem) in zip(project.facts[1:], [
            ("z-premise", "premise"), ("d-premise-repeat", "premise"), ("y-producer", "producer"),
            ("b-old", "b"), ("a-old", "a"), ("r-repeat", "repeat"), ("c-old", "c"),
            *((f"n{index}", f"new-{index}") for index in range(7)), ("q-recent-repeat", "repeat"),
        ], strict=True)
    ]
    _, _, pin = _pin(project)
    rows = json.loads(pin.model_package().index)["finding_summary"]
    assert [row["finding_id"] for row in rows] == [
        "y-producer", "z-premise", "r-repeat", *(f"n{i}" for i in reversed(range(7))), "a-old", "b-old", "c-old",
    ]
    assert rows[1]["latest_finding_id"] == "d-premise-repeat"
    assert rows[2]["latest_finding_id"] == "q-recent-repeat"

    project.findings.reverse()
    _, _, reversed_pin = _pin(project)
    assert json.loads(reversed_pin.model_package().index)["finding_summary"] == rows


@pytest.mark.parametrize("changes", [
    {"data": {"url": "https://example.test/known", "vulnerability_class": "fixture-record", "input_point": "status"}},
    {"data": {"endpoint": "https://example.test/known", "vulnerability_class": "fixture-record",
              "input_point": [], "permission_condition": "reader"}},
    {"kind": "finding"},
    {"severity": "info"},
    {"fact_id": None},
], ids=["unverified-endpoint", "malformed-discriminator", "non-vulnerability", "non-reportable-severity", "no-fact"])
def test_selected_v7_finding_summary_keeps_unverifiable_or_nonreportable_findings_as_singletons(changes) -> None:
    project = _scaled_project(3)
    project.findings = [
        _reportable_finding("v001", project.facts[1]),
        _reportable_finding("v002", project.facts[2]).model_copy(update=changes),
        _reportable_finding("v003", project.facts[3]).model_copy(update=changes),
    ]
    _, _, pin = _pin(project, policy=FINDING_COHORT_DECISION_CONTEXT_POLICY)
    rows = json.loads(pin.model_package().index)["finding_summary"]
    assert {row["finding_id"]: (row["occurrence_count"], row["latest_finding_id"], row["latest_fact_id"]) for row in rows} == {
        finding.id: (1, finding.id, finding.fact_id) for finding in project.findings
    }


@pytest.mark.parametrize("bound", ["entries", "utf8"])
def test_finding_cohort_summary_bounds_count_and_serialized_utf8(monkeypatch, bound) -> None:
    project = _scaled_project(40)
    if bound == "entries":
        # Isolate the entry cap; the normal byte cap fits fewer of these rows.
        monkeypatch.setattr(decision_context_selection, "MAX_FINDING_SUMMARY_UTF8_BYTES", 12_000)
    title = "Known issue" if bound == "entries" else '한🙂"\\\n' * 20
    project.findings = [
        _reportable_finding(f"v{index:03d}", fact, problem=f"record-{index:03d}", title=title)
        for index, fact in enumerate(project.facts[1:])
    ]
    _, _, pin = _pin(project)
    rows = json.loads(pin.model_package().index)["finding_summary"]
    assert 0 < len(rows) <= decision_context_selection.MAX_FINDING_SUMMARY_ENTRIES == 32
    if bound == "entries":
        assert len(rows) == 32
    else:
        def utf8_size(value):
            return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())

        assert utf8_size(rows) <= decision_context_selection.MAX_FINDING_SUMMARY_UTF8_BYTES == 4096
        assert 4096 < utf8_size([*rows, rows[-1]])  # Another equally sized row cannot enter the array.


def test_mock_inline_decide_keeps_frozen_fact_count_without_shipping_all_ids() -> None:
    project = _scaled_project(3_000)
    _, _, pin = _pin(project)
    prompt = decide._mock_decide_prompt(load_prompt("mock", "decide.md"), pin.model_package(), pin.frozen, 3)
    assert len(prompt.encode("utf-8")) <= MAX_DECISION_CONTEXT_UTF8_BYTES
    value = json.loads(prompt)
    assert value["fact_count"] == 3_001
    assert "fact-0017" not in value["fact_ids"]
    assert value["fact_ids"][-1] == "fact-2999"
