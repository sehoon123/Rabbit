from dataclasses import asdict, replace
import hashlib
import json
from types import SimpleNamespace

import pytest
import rfc8785

from cairn.context_capacity import (
    FINDING_COHORT_DECISION_CONTEXT_POLICY,
    FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY,
    FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
    REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
)
from cairn.decision_review import DECISION_REVIEW_PROMPT, DECISION_REVIEW_SNAPSHOT_MEMBER, load_shadow_decision_snapshot
from cairn.dispatcher.decision_context import DECISION_CONTEXT_POLICIES, DECISION_CONTEXT_POLICY, derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import (
    DECISION_REVIEW_FILENAME, DECISION_TEST_HISTORY_INDEX_FILENAME, GROUPED_HISTORY_DECISION_CONTEXT_POLICY,
    LEGACY_SELECTED_DECISION_CONTEXT_POLICY, MAX_DECISION_CONTEXT_UTF8_BYTES, MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES,
    ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY, SELECTED_DECISION_CAPABILITIES, SELECTED_DECISION_CONTEXT_POLICY,
    DecisionContextBudgetError, decision_context_budget_inputs_sha256,
)
from cairn.dispatcher.protocol.client import DecisionIdentity
from cairn.dispatcher.runtime.decision_recovery import DecisionRecoveryStore
from cairn.dispatcher.scheduler.loop import DispatcherLoop
from cairn.server import automation, db
from cairn.server.campaign_service import build_campaign_synthesis
from cairn.server.finding_projection import sync_project_findings
from cairn.server.models import Finding

from conftest import make_config, make_decision_identity, make_project, make_step
from test_decision_automation import _claim, _create_project, _snapshot, client
from test_decision_context_selection import _CREATED_AT, _reportable_finding, _scaled_project
from test_decision_review_sheet import (
    CONTRACT_BYTES, PROMPT_BYTES, make_review_authority, make_review_fixture, oversized_witness_fixture, review_basis,
    review_identity, review_pin, review_resources, shadow_snapshot,
)


def _sha(content):
    return hashlib.sha256(content).hexdigest()


# Captured on dd500d2 (v6 on d8b54af); each staged digest covers every staged filename and content digest.
@pytest.mark.parametrize("policy,empty_sha,empty_stage_sha,history_sha,history_stage_sha", [
    (DECISION_CONTEXT_POLICY,
     "5573c156c529f1965e84ba95d0b74ffa26c9f35424aa14d199e52873e9198060", "496be340fc930c266b82cc2e00183a9ea2ec9e8febdfac9de179a3e6ae8e4a85",
     "77cffdc846f0997bf50e357be7d92dd2036816405abbf78e406ccb7cd001e900", "3c82826f14003b7ea7fe46002d48489565163ecbb24c3a1abd272dc054b457df"),
    (LEGACY_SELECTED_DECISION_CONTEXT_POLICY,
     "06f9183102541e8a7326edbd37306b4b8cdd71062efa57168825c9c0e078ba78", "496be340fc930c266b82cc2e00183a9ea2ec9e8febdfac9de179a3e6ae8e4a85",
     "3202db402cb3cb2663c244b65f5ea62af32121272a08e9d82fe247f529a2b3ce", "3c82826f14003b7ea7fe46002d48489565163ecbb24c3a1abd272dc054b457df"),
    (GROUPED_HISTORY_DECISION_CONTEXT_POLICY,
     "97104219ac1eb8656f971640e951b6a7c9b2fcbac3adb406ec65cfa8cfb06ab3", "4f6457c022845313c4daca77a3df52dd0e7c812b5c6caa1e7449ca17bdc124da",
     "503d72f9b825b846882817f35bc70859e84799dc31b9c180b14c18a3af378fa9", "4674faeb7fee7659acc0f739084f34012374b7a26e8529c39c20204c33d03420"),
    (ONDEMAND_HISTORY_DECISION_CONTEXT_POLICY,
     "a7b924c610b3f09edacb5adca6d6c33c6510470ea5f9739c832360061bd83e55", "bcb67ef2ee373daf741f222fda8d62e09ca8f35392d6f02f7709ac1c8fe34e1c",
     "ac0baa87cecb28c5a791826f7a43e4ef89567fccfe02e6382f08bbac9f308f24", "cec416b6e76fba49a7cf3e18f468e452122144b7b08937c5b0be32b42d81f6ff"),
    (FINDING_SUMMARY_DECISION_CONTEXT_POLICY,
     "92163f0d85998adfe86746ce30e9d5f17f47e973bfea1a2e4ef5d2c80ea707ca", "4b8f31e765838ed258245a82351a9d9d40c5c6821c41bd80484ba9aafaddc80f",
     "7bc21cc7df025b04f746f08816ba7ac6df7c18bf505e0ae3496544747ef82f91", "d487f9bd41be076018686989a81564b7c37f156173c9b62f17a0be613005a772"),
    (RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
     "2045ce16ad73ba7a272e33f803ca4c0e8a2c86b5d1e7fd38ea5b0f41f5e3c115", "cb9c7f9c194288b6bb7c156d15365f879da7cd7dc27703d7ee6b83c87cb19761",
     "180fa705dc02bb85900f01b8b4389e32c1b1d75076c935d8feb443cc40a72158", "515b228c1a58510740efc8c09c4f38570fc6750a50a47c87d02c30eb142c245f"),
])
def test_historical_decision_context_pin_and_staged_file_goldens(policy, empty_sha, empty_stage_sha, history_sha, history_stage_sha):
    def assert_golden(project, digest, staged_digest):
        snapshot = project.model_dump_json(by_alias=True).encode("utf-8")
        identity = replace(make_decision_identity(), snapshot_sha256=_sha(snapshot))
        pin = derive_decision_context_pin(
            snapshot, identity, project_id=project.project.id, project_created_at=project.project.created_at, policy=policy,
        )
        files = {name: _sha(content) for name, content in pin.model_package().staged_files()}
        assert pin.sha256 == digest and _sha(rfc8785.dumps(files)) == staged_digest
        assert DECISION_REVIEW_FILENAME not in files

    assert_golden(make_project(), empty_sha, empty_stage_sha)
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
    assert_golden(project, history_sha, history_stage_sha)


def test_selected_decision_context_capabilities_do_not_depend_on_live_default():
    assert {
        policy: (caps.reuse_evidence, caps.history, caps.finding_summary, caps.review_sheet,
                 caps.runnable_frontier, caps.finding_endpoint_only)
        for policy, caps in SELECTED_DECISION_CAPABILITIES.items()
    } == {
        "rabbit:decision-context:selected-v1": (False, "none", "none", False, False, False),
        "rabbit:decision-context:selected-v2": (True, "grouped", "none", False, False, False),
        "rabbit:decision-context:selected-v3": (True, "lookup", "none", False, False, False),
        "rabbit:decision-context:selected-v4": (True, "lookup", "raw", False, False, False),
        "rabbit:decision-context:selected-v5": (True, "lookup", "raw", True, False, False),
        "rabbit:decision-context:selected-v6": (True, "lookup", "raw", False, True, False),
        "rabbit:decision-context:selected-v7": (True, "lookup", "cohorts", False, True, False),
        "rabbit:decision-context:selected-v8": (True, "lookup", "cohorts", False, True, True),
    }
    assert SELECTED_DECISION_CONTEXT_POLICY == "rabbit:decision-context:selected-v8"
    assert DECISION_CONTEXT_POLICIES == set(SELECTED_DECISION_CAPABILITIES) - {
        REVIEW_SHEET_DECISION_CONTEXT_POLICY,
    } | {DECISION_CONTEXT_POLICY}


def test_selected_v6_runnable_frontier_pin_and_staged_file_goldens():
    project = make_project()
    project.goals.append(project.goals[0].model_copy(update={"id": "g002", "status": "completed"}))
    project.steps = [
        make_step("s-waiting").model_copy(update={"goal_id": "g001", "worker": None}),
        make_step("s-working").model_copy(update={"goal_id": "g001"}),
        make_step("s-quarantined").model_copy(update={"goal_id": "g001", "worker": None}),
        make_step("s-retired").model_copy(update={"goal_id": "g002", "worker": None}),
        make_step("s-dangling").model_copy(update={"goal_id": "does-not-exist", "worker": None}),
        make_step("s-unassigned").model_copy(update={"worker": None}),
    ]
    project.reconciliation_required_step_ids = ["s-quarantined"]
    snapshot = project.model_dump_json(by_alias=True).encode("utf-8")
    identity = replace(make_decision_identity(), snapshot_sha256=_sha(snapshot))
    pin = derive_decision_context_pin(
        snapshot, identity, project_id=project.project.id, project_created_at=project.project.created_at,
        policy=RUNNABLE_FRONTIER_DECISION_CONTEXT_POLICY,
    )
    assert [step.id for step in pin.frozen.open_steps] == ["s-unassigned", "s-waiting"]
    assert [step.id for step in pin.frozen.in_progress_steps] == ["s-working"]
    package = pin.model_package()
    context = json.loads(package.context)
    assert [row["id"] for row in context["open_steps"]] == ["s-unassigned", "s-waiting"]
    assert (context["progress"]["pending"], context["progress"]["working"], context["progress"]["reconciliation_required"]) == (2, 1, 1)
    files = {name: _sha(content) for name, content in package.staged_files()}
    assert pin.sha256 == "3247829158b73cf7435bf1cc06eac14fae3c0801d6697dd537a8b840eee65b18"
    assert _sha(rfc8785.dumps(files)) == "b66befe4b9a3d77853fd774c4db17830e60e122cff7f1cf791e4fe3062e9fad6"


@pytest.mark.parametrize("policy,endpoint_paths,pin_sha,staged_sha", [
    # The divergent URL/endpoint v7 bytes are from the pre-M-wave tree at 34b2c01.
    (FINDING_COHORT_DECISION_CONTEXT_POLICY, ("observations/v002", "observations/v003"),
     "34f436c0e7698300b4f22a429e47899503512d1c6c3b1139f9503c0a36f42301",
     "b02bcf25bca8a8dd8fbd28101dbdba7838df1ab28d13580beddf72be0e8cd793"),
    (FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY, ("known", "new"),
     "3eb03041746552ff774c022aa9112c9b8188f6514f017ac5fb4cc3a23fe9e754",
     "d592060e6fd3c48d0546b2fc3ee5605795737c176e33dd3fd97f75f29d16b788"),
], ids=["v7-url-first", "v8-endpoint-only"])
def test_finding_cohort_pin_and_staged_file_goldens(policy, endpoint_paths, pin_sha, staged_sha):
    project = _scaled_project(3)
    fact = project.facts[2]
    fact.test_key = "fixture-ready"
    fact.test_result = "supported"
    fact.test_question = "Was the fixture ready?"
    fact.test_method = "Read the snapshot."
    fact.test_condition_fact_ids = ["origin"]
    project.findings = [
        _reportable_finding("v002", project.facts[1]),
        _reportable_finding("v001", fact),
        _reportable_finding("v003", project.facts[3], problem="new", title="New issue"),
    ]
    for finding in project.findings:
        finding.data["url"] = f"https://example.test/observations/{finding.id}"
    snapshot = project.model_dump_json(by_alias=True).encode("utf-8")
    identity = replace(make_decision_identity(), snapshot_sha256=_sha(snapshot))
    pin = derive_decision_context_pin(
        snapshot, identity, project_id=project.project.id, project_created_at=project.project.created_at,
        policy=policy,
    )
    package = pin.model_package()
    rows = json.loads(package.index)["finding_summary"]
    assert [(row["finding_id"], row["occurrence_count"], row["latest_fact_id"]) for row in rows] == [
        ("v002", 2, "fact-0001"), ("v003", 1, "fact-0002"),
    ]
    assert [row["endpoint"] for row in rows] == [f"https://example.test/{path}" for path in endpoint_paths]
    files = {name: _sha(content) for name, content in package.staged_files()}
    assert pin.sha256 == pin_sha
    assert _sha(rfc8785.dumps(files)) == staged_sha


def test_selected_v5_hash_covers_rfc8785_file_map_and_ordered_history_manifest():
    project, authority = make_review_fixture()
    pin = review_pin(project, authority)
    package = pin.model_package()
    files = dict(package.files())
    contents = {name: value.decode("utf-8") for name, value in files.items()}
    assert pin.canonical_bytes == rfc8785.dumps(contents)
    assert pin.sha256 == _sha(pin.canonical_bytes)
    assert pin.sha256 == "d679b0cbcb3e7f810698d87051b2334ba5c63f57356197a538743764a5c1292d"
    assert _sha(files[DECISION_REVIEW_FILENAME]) == "e77eabca7c972e701fa31e0043a1e0514268331a15fd22871cc7ba30c24f8a35"
    contents[DECISION_REVIEW_FILENAME] += " "
    assert _sha(rfc8785.dumps(contents)) != pin.sha256
    manifest = json.loads(files[DECISION_TEST_HISTORY_INDEX_FILENAME])
    lookup = package.test_history_lookup_files
    assert lookup and all(name not in files for name, _ in lookup)
    assert manifest["lookup_files_sha256"] == _sha(b"".join(
        name.encode("ascii") + b"\0" + hashlib.sha256(data).digest() for name, data in lookup
    ))
    name, original = lookup[0]
    with pytest.raises(ValueError, match="lookup files do not match"):
        replace(package, test_history_lookup_files=((name, original + b" "), *lookup[1:]))


def test_selected_v5_initial_history_prose_is_2k_and_large_history_stays_paged():
    project, authority = make_review_fixture()
    target = project.facts[-1]
    project.facts.extend(target.model_copy(update={
        "id": f"history{i:03d}", "test_key": f"record-{i % 4}", "test_question": "가" * 160,
        "test_method": "읽" * 160, "test_result": "supported", "test_condition_fact_ids": [],
    }) for i in range(40))
    package = review_pin(project, authority).model_package()
    initial = json.loads(package.context)["test_history_initial"]
    assert len(rfc8785.dumps(initial)) <= MAX_DECISION_REVIEW_HISTORY_INITIAL_UTF8_BYTES == 2_048
    assert len(package.test_history_lookup_files) >= 3
    assert len(package.context) <= MAX_DECISION_CONTEXT_UTF8_BYTES == 32_768


def _pending_record(store, project, identity, resource_pin):
    return store.new_record(project.project, make_config().workers[0], "offline-review", "not-a-live-worker") | {
        **asdict(identity), "status": "snapshot_pending", "shadow_review_pin": resource_pin.model_dump(mode="json"),
    }


@pytest.mark.parametrize("group", ["default", "mock"])
def test_shadow_snapshot_pending_retains_claim_resource_pin_without_live_recovery(tmp_path, group):
    project, authority = make_review_fixture()
    prompt = PROMPT_BYTES if group == "default" else b"mock evidence-review resource fixture"
    resources = review_resources(group=group, prompt=prompt)
    snapshot, identity = shadow_snapshot(project, authority, resources)
    store = DecisionRecoveryStore(tmp_path, shadow_only=True)
    record = _pending_record(store, project, identity, resources)
    store.save(record)
    assert not DecisionRecoveryStore.eligible(record)
    assert DecisionRecoveryStore(tmp_path).load(project.project.id)["status"] == "needs_attention"
    assert record == DecisionRecoveryStore(tmp_path, shadow_only=True).load(project.project.id)
    with pytest.raises(ValueError, match="no frozen shadow"):
        store.recover_shadow_context(project.project.id, read_resource=lambda *_: pytest.fail("not frozen"), contract=CONTRACT_BYTES)
    record["snapshot_json"] = snapshot.decode()
    store.save(record)
    seen = []

    def read_resource(request_group, filename):
        seen.append((request_group, filename))
        return prompt

    pin, used_prompt = DecisionRecoveryStore(tmp_path, shadow_only=True).recover_shadow_context(
        project.project.id, read_resource=read_resource, contract=CONTRACT_BYTES,
    )
    assert used_prompt == prompt and seen == [(group, DECISION_REVIEW_PROMPT)]
    assert pin == review_pin(project, authority, resources)


def test_live_scheduler_refuses_shadow_snapshot_pending_before_worker_or_claim(tmp_path):
    project, authority = make_review_fixture()
    resources = review_resources()
    _, identity = shadow_snapshot(project, authority, resources)
    store = DecisionRecoveryStore(tmp_path, shadow_only=True)
    record = _pending_record(store, project, identity, resources)
    loop = SimpleNamespace(_shutdown_requested=False, _project_review_blocks=lambda _: False)
    summary = SimpleNamespace(project_review_held=False)
    assert DispatcherLoop._dispatch_decision(loop, project, summary, "offline", record=record) is False


@pytest.mark.parametrize("mutate", ["prompt", "contract"])
def test_shadow_snapshot_pending_quarantines_changed_versioned_resource(tmp_path, mutate):
    project, authority = make_review_fixture()
    resources = review_resources()
    snapshot, identity = shadow_snapshot(project, authority, resources)
    store = DecisionRecoveryStore(tmp_path, shadow_only=True)
    record = _pending_record(store, project, identity, resources)
    store.save(record | {"snapshot_json": snapshot.decode()})
    with pytest.raises(ValueError, match="resource digest mismatch"):
        store.recover_shadow_context(
            project.project.id, read_resource=lambda *_: PROMPT_BYTES + (b"!" if mutate == "prompt" else b""),
            contract=CONTRACT_BYTES + (b"!" if mutate == "contract" else b""),
        )
    assert store.load(project.project.id)["reason"] == "shadow_review_pin_mismatch"


def test_selected_v5_pin_rejects_missing_projection_downgrade_and_changed_fence():
    project, authority = make_review_fixture()
    snapshot, identity = shadow_snapshot(project, authority)
    kwargs = {"project_id": project.project.id, "project_created_at": project.project.created_at}
    with pytest.raises(ValueError, match="cannot downgrade"):
        derive_decision_context_pin(snapshot, identity, **kwargs, policy=SELECTED_DECISION_CONTEXT_POLICY)
    with pytest.raises(ValueError, match="does not match Decision identity"):
        derive_decision_context_pin(snapshot, replace(identity, event_seq=31), **kwargs, policy=REVIEW_SHEET_DECISION_CONTEXT_POLICY)
    with pytest.raises(ValueError, match="does not match identity"):
        derive_decision_context_pin(snapshot + b" ", identity, **kwargs, policy=REVIEW_SHEET_DECISION_CONTEXT_POLICY)
    legacy = project.model_dump_json(by_alias=True).encode()
    with pytest.raises(ValueError, match=DECISION_REVIEW_SNAPSHOT_MEMBER):
        derive_decision_context_pin(
            legacy, replace(identity, snapshot_sha256=_sha(legacy)), **kwargs, policy=REVIEW_SHEET_DECISION_CONTEXT_POLICY,
        )


def test_shadow_snapshot_pending_capacity_refusal_is_non_runnable_and_binds_sheet_tip(tmp_path):
    project, authority = oversized_witness_fixture()
    resources = review_resources()
    snapshot, identity = shadow_snapshot(project, authority, resources)
    store = DecisionRecoveryStore(tmp_path, shadow_only=True)
    record = _pending_record(store, project, identity, resources)
    store.save(record | {"snapshot_json": snapshot.decode()})
    with pytest.raises(DecisionContextBudgetError) as refused:
        store.recover_shadow_context(project.project.id, read_resource=lambda *_: PROMPT_BYTES, contract=CONTRACT_BYTES)
    assert refused.value.measurement.component == "decision_review"
    record = store.load(project.project.id)
    assert record["status"] == "needs_attention" and not DecisionRecoveryStore.eligible(record)
    frozen = load_shadow_decision_snapshot(snapshot)
    assert record["context_budget_inputs_sha256"] == decision_context_budget_inputs_sha256(frozen, review=frozen.decision_review)
    assert "context_capacity_report" not in record and "plan_delta" not in record


def test_freeze_shadow_decision_snapshot_uses_the_claim_transaction_and_never_requeries_on_recovery(client, monkeypatch):
    project_id = _create_project(client, title="offline snapshot freeze")
    resources = review_resources()
    with db.get_conn() as conn:
        before = conn.total_changes
        project = automation.build_project_detail(conn, project_id)
        row = conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
        basis = review_basis(project, basis_seq=row["event_seq"], as_of=project.project.created_at).model_copy(update={
            "knowledge_revision": row["knowledge_revision"], "planning_revision": row["planning_revision"],
        })
        authority = make_review_authority(project, basis=basis)
        focus = authority.eligible_foci[0].model_copy(update={
            "goal_id": project.goals[0].id, "anchor": authority.eligible_foci[0].anchor.model_copy(update={
                "event_seq": row["event_seq"],
            }), "unverified_criteria": None, "inventory_complete": False,
        })
        authority = authority.model_copy(update={"eligible_foci": (focus,)})
        assert not conn.in_transaction
        with pytest.raises(ValueError, match="claim transaction"):
            automation.freeze_shadow_decision_snapshot(conn, authority=authority, resources=resources)
        conn.execute("BEGIN IMMEDIATE")
        snapshot, digest = automation.freeze_shadow_decision_snapshot(conn, authority=authority, resources=resources)
        assert conn.in_transaction and conn.total_changes == before
        again, again_digest = automation.freeze_shadow_decision_snapshot(conn, authority=authority, resources=resources)
        assert (again, again_digest) == (snapshot, digest)
        legacy, _, _ = automation.build_decision_snapshot(conn, row)
        assert DECISION_REVIEW_SNAPSHOT_MEMBER not in json.loads(legacy)
        conn.execute("UPDATE projects SET event_seq = event_seq + 1, title = 'changed' WHERE id = ?", (project_id,))
        with pytest.raises(ValueError, match="revision fence"):
            automation.freeze_shadow_decision_snapshot(conn, authority=authority, resources=resources)
    monkeypatch.setattr(automation, "build_project_detail", lambda *_a, **_kw: pytest.fail("live review query"))
    restored = derive_decision_context_pin(
        snapshot, review_identity(basis, digest), project_id=project_id, project_created_at=basis.project_created_at,
        policy=resources.policy,
    )
    assert restored.frozen.detail.project.title == "offline snapshot freeze"
    assert json.loads(restored.model_package().review_sheet)["window"]["as_of"] == basis.as_of


def test_live_decision_snapshot_preserves_campaign_representative_on_timestamp_ties(client):
    project_id = _create_project(client, title="finding cohort timestamp ties")
    data = json.dumps({
        "endpoint": "https://example.test/known", "vulnerability_class": "fixture-record", "input_point": "status",
    })
    with db.get_conn() as conn:
        conn.executemany(
            "INSERT INTO findings (id, project_id, title, description, kind, severity, data_json, fact_id, created_at) "
            "VALUES (?, ?, ?, 'Saved fixture observation', 'security_vulnerability', 'high', ?, 'origin', ?)",
            ((finding_id, project_id, title, data, _CREATED_AT) for finding_id, title in (
                ("v002", "Initial observation"), ("v001", "Repeat observation"),
            )),
        )
        sync_project_findings(conn, project_id)
        raw = conn.execute("SELECT * FROM findings WHERE project_id = ? ORDER BY rowid", (project_id,)).fetchall()
        detail = automation.build_project_detail(conn, project_id)
    assert [finding.id for finding in detail.findings] == ["v001", "v002"]
    campaign = build_campaign_synthesis(project_id)

    response = _claim(client, project_id)
    assert response.status_code == 200, response.text
    snapshot = _snapshot(client, project_id, response)
    assert snapshot.status_code == 200, snapshot.text
    pin = derive_decision_context_pin(
        snapshot.content, DecisionIdentity.from_headers(response.headers), project_id=project_id,
        project_created_at=response.json()["created_at"], policy=SELECTED_DECISION_CONTEXT_POLICY,
    )
    assert [finding.id for finding in pin.frozen.detail.findings] == ["v002", "v001"]
    [row] = json.loads(pin.model_package().index)["finding_summary"]
    assert (row["finding_id"], row["latest_finding_id"], row["occurrence_count"]) == ("v002", "v001", 2)
    assert row["title"] == campaign.top_findings[0].title == "Initial observation"
    with db.get_conn() as conn:
        assert conn.execute("SELECT * FROM findings WHERE project_id = ? ORDER BY rowid", (project_id,)).fetchall() == raw


def test_ungoverned_live_claim_snapshot_omits_shadow_and_builds_v8_default(client):
    project_id = _create_project(client, title="ungoverned live-shape control")
    response = _claim(client, project_id)
    assert response.status_code == 200, response.text
    snapshot = _snapshot(client, project_id, response).content
    assert DECISION_REVIEW_SNAPSHOT_MEMBER not in json.loads(snapshot)
    identity = DecisionIdentity.from_headers(response.headers)
    package = derive_decision_context_pin(
        snapshot, identity, project_id=project_id, project_created_at=response.json()["created_at"],
        policy=SELECTED_DECISION_CONTEXT_POLICY,
    ).model_package()
    assert json.loads(package.context)["policy"] == FINDING_COHORT_ENDPOINT_DECISION_CONTEXT_POLICY
    assert not package.review_sheet
