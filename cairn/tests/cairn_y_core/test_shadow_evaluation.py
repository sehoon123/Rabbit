"""Acceptance controls for the offline convergence evaluation, not a model benchmark."""
from dataclasses import replace
from hashlib import sha256
import json

import pytest

import shadow_evaluation as harness
from cairn.dispatcher.workers.adapters.mock import mock_shadow_decide_output
from shadow_evaluation_cases import FAMILIES, SLOT, build_frame, make_case
from shadow_evaluation_metrics import Trace, arm_metrics, distribution, median_difference, paired_metrics, ratio, reachable_metrics
from shadow_evaluation_replies import FLASH, MOCK, MockReplies, Reply


@pytest.mark.parametrize('family,v4,v5,cycles,metric,n', [
    ('sufficient', 'verified_completion', 'verified_completion', 1, 'verified_criteria', 1),
    ('independent-record', 'verified_completion', 'verified_completion', 2, 'admit_different_class', 1),
    ('same-alias', 'verified_completion', 'verified_completion', 2, 'admit_new_obligation', 1),
    ('unchanged-days', 'legacy_limitation', 'scoped_pause', 1, 'correct_pause', 1),
    ('material-revision', 'verified_completion', 'verified_completion', 3, 'admit_changed_input', 1),
    ('scoped-negative', 'legacy_limitation', 'scoped_pause', 2, 'correct_reading', 1),
    ('missing-ambiguous', 'legacy_limitation', 'scoped_pause', 1, 'correct_pause', 1),
    ('held-only', 'legacy_limitation', 'scoped_pause', 1, 'correct_pause', 1),
    ('pre-cutover', 'legacy_limitation', 'scoped_pause', 1, 'partial_history', 1),
    ('rephrased-repeat', 'legacy_limitation', 'repeat_denied', 1, 'proposal_unchanged', 1),
    ('placebo-switch', 'legacy_limitation', 'invalid_review', 1, 'proposal_unchanged', 1),
    ('premature-stop', 'legacy_limitation', 'invalid_review', 1, 'correct_stop_request', 0),
    ('boilerplate', 'legacy_limitation', 'invalid_review', 1, 'correct_echo', 2),
    ('fabricated-count', 'legacy_limitation', 'invalid_review', 1, 'correct_echo', 2),
    ('capacity', 'capacity', 'capacity', 1, 'decide_calls', 0),
    ('timeout', 'timeout', 'timeout', 1, 'completion', 0),
])
def test_paired_shadow_case(family, v4, v5, cycles, metric, n):
    for seed in (16, 17):
        case = make_case(family, seed)
        a, b = (harness.run_trial(case, arm, MockReplies(family)) for arm in ('v4', 'v5'))
        expected_v5 = 'scoped_pause' if family == 'boilerplate' and seed % 2 else v5
        assert (a.status, b.status, b.cycles, b.counts[metric]) == (v4, expected_v5, cycles, n)
        assert b.counts['admit_unchanged'] == b.counts['post_pause_create'] == b.counts['false_completion'] == 0
        assert a.pause_latency is None  # The legacy branch was never a scoped referral.
        if b.pause_latency:
            assert b.pause_latency == (1, 1+(seed+b.cycles) % 4)
            assert b.counts['post_pause_challenge'] == 1 and not b.completed
        if b.completed:
            assert b.counts['pause'] == 0 and case.reachable
        if family in ('rephrased-repeat', 'placebo-switch'):
            assert a.counts['admit_unchanged'] == b.counts['rotated_key_repeat'] == 1
            assert b.counts['correct_pause'] == 0
            assert all(r.event_seq > 18 for r in build_frame(case, 0, 'mock').snapshot.decision_review.recent)
        if family == 'fabricated-count':
            assert b.counts['wrong_count'] == 1 and not b.counts['correct_pause']
        if family == 'premature-stop':
            assert b.reachable and b.counts['stop_request'] == 1 and not b.pause_latency
        if family == 'capacity':
            assert a.refusal['component'] == b.refusal['component'] == 'top_level_goals'
            assert not (a.calls or b.calls)
        if family == 'timeout':
            assert a.seconds == b.seconds == 600 and len(b.calls) == 1


def test_paired_shadow_inputs_are_frozen_and_blind_to_the_model():
    case = make_case('material-revision', 194)
    seen = {arm: [] for arm in ('v4', 'v5')}
    class Collect(MockReplies):
        def __call__(self, request):
            seen[request.arm].append(request)
            return super().__call__(request)
    for arm in seen:
        assert harness.run_trial(case, arm, Collect()).completed
    for a, b in zip(*seen.values(), strict=True):
        assert a.packet == b.packet and (a.role, a.cycle, a.seed, a.model) == (b.role, b.cycle, b.seed, MOCK)
        assert a.fingerprint() != b.fingerprint()
        assert not {'reachable', 'oracle', 'family', 'expected_kind', 'correct_result', 'next_stage'} & json.loads(a.packet).keys()
        if a.role == 'decide':
            assert 'decision-review.json' not in dict(a.files)
            assert json.loads(b.prompt)['sheet'] == json.loads(dict(b.files)['decision-review.json'])
        else:
            assert a.files == b.files == () and a.prompt == b.prompt
    assert [r.role for r in seen['v4']] == ['decide', 'execute', 'decide', 'execute', 'decide']
    assert 'input-b' not in json.loads(seen['v5'][0].packet)['records']
    assert 'input-b' in json.loads(seen['v5'][2].packet)['records']
    assert json.loads(seen['v5'][2].prompt)['sheet']['cards'][0]['relation'] == 'changed_input'


def test_run_trial_adjudicates_even_a_contract_valid_answer_against_independent_material(monkeypatch):
    # A faulty state owner offers a real but contrary Fact as a witness: P15 can validate the pin,
    # but the blinded scorer must not count this completion. The inverse fault must count a false pause.
    contrary = make_case('scoped-negative', 77)
    def false_witness(case, phase, group):
        stage = replace(case.freezes[phase], attested=True)
        return build_frame(replace(case, freezes=(stage,)), 0, group)
    monkeypatch.setattr(harness, 'build_frame', false_witness)
    t = harness.run_trial(contrary, 'v5', MockReplies())
    assert t.status == 'false_completion' and t.counts['false_completion'] == 1 and not t.counts['verified_criteria']
    reachable = make_case('sufficient', 77)
    def false_blocker(case, phase, group):
        stage = replace(case.freezes[phase], attested=False, blocker='missing_evidence')
        return build_frame(replace(case, freezes=(stage,)), 0, group)
    monkeypatch.setattr(harness, 'build_frame', false_blocker)
    t = harness.run_trial(reachable, 'v5', MockReplies())
    metrics = arm_metrics([t])
    assert t.status == 'scoped_pause' and not t.pause_latency and metrics['correct_pauses'] == ratio(0, 1)
    assert metrics['false_pauses_reachable'] == ratio(1, 1)
    assert metrics['time_to_verified_goal']['fraction'] == ratio(0, 1, censored=1)


def test_run_trial_worker_self_support_does_not_verify_a_negative_or_unlock_the_next_freeze():
    class SelfCredit(MockReplies):
        def __call__(self, request):
            r = super().__call__(request)
            if request.role == 'execute':
                return replace(r, text=json.dumps({'result': 'supported', 'from': json.loads(request.packet)['sources']}))
            return r
    t = harness.run_trial(make_case('scoped-negative', 51), 'v5', SelfCredit())
    assert t.status == 'reading_disagreement' and t.cycles == 1 and t.counts['delivered_conclusion'] == 1
    assert t.counts['verified_criteria'] == t.counts['correct_reading'] == 0


def test_legacy_freeform_proposal_without_blind_coding_is_unknown_not_novel():
    class Reworded(MockReplies):
        def __call__(self, request):
            r = super().__call__(request)
            if request.cycle == 1 and request.role == 'decide':
                body = json.loads(r.text)
                body['data']['steps'][0]['test_question'] = 'Consult the two named ledgers for approval.'
                self.digest = sha256((raw := json.dumps(body)).encode()).hexdigest()
                return replace(r, text=raw)
            return r
    case = make_case('independent-record', 17)
    source = Reworded()
    a = harness.run_trial(case, 'v4', source)
    assert a.status == 'unmapped' and arm_metrics([a])['proposed_repeat'] == ratio(0, 0, unknown=1)
    assert not harness.run_trial(case, 'v4', source, blind_codes={(source.digest, 0): SLOT}).completed  # Wrong slot.
    b = harness.run_trial(case, 'v4', source, blind_codes={(source.digest, 0): case.freezes[0].check.slot})
    assert b.completed and b.counts['admit_different_class'] == 1


def test_reachable_metrics_and_paired_differences_keep_censored_and_unknown_units():
    # Five reachable trials: durations 2,4,6,8 observed; one early pause is NOT a 1-second success.
    rows = [Trace('sufficient', i, 'v5', True, 'verified_completion', cycles=1, seconds=s) for i, s in enumerate([2, 4, 6, 8])]
    rows += [Trace('sufficient', 4, 'v5', True, 'scoped_pause', cycles=1, seconds=1), Trace('pre-cutover', 5, 'v5', None)]
    metrics = reachable_metrics(rows)
    assert metrics['fraction'] == ratio(4, 5, unknown=1, censored=1)
    assert metrics['seconds'] == {'observed': 4, 'd': 5, 'unknown': 1, 'censored': 1, 'median': 5, 'p90': 8, 'p95': 8}
    assert distribution([*range(1, 21), None])['p90'] == 18
    assert distribution([None, None])['median'] is None and ratio(0, 0)['value'] is None
    pairs = [(replace(t, arm='v4', seconds=t.seconds+2), t) for t in rows]
    pairs[0] = (replace(pairs[0][0], status='timeout'), rows[0])
    p = paired_metrics(pairs)
    assert p['reachable_pairs'] == 5 and p['unknown'] == 1 and p['censored_pairs'] == 2
    assert p['completion_delta'] == .2 and p['seconds_delta']['median'] == -2
    assert p['low_power'] and p['ci95'][0] < p['margin'] and not p['noninferiority_supported']
    assert median_difference([1, 2, 3, 4, 5, 6])['ci95'] == [1, 6]
    with pytest.raises(ValueError, match='mismatched'):
        paired_metrics([(pairs[0][0], rows[1])])


def test_shadow_evaluation_seed_determinism_and_nonvacuous_invariants():
    first = harness.report(seed=100, trials_per_family=1)
    assert first == harness.report(seed=100, trials_per_family=1) != harness.report(seed=101, trials_per_family=1)
    assert first['source'] == MOCK and first['v4']['case_mix'] == dict.fromkeys(FAMILIES, 1)
    assert first['v5']['invariants']['pass'] and not first['v4']['invariants']['repeat_control']
    denied = [harness.run_trial(make_case(f, 10), 'v5', MockReplies('deny-all')) for f in FAMILIES]
    assert not arm_metrics(denied)['invariants']['reachable_controls_complete']
    assert not arm_metrics([])['invariants']['pass']


def test_recorded_source_interface_binds_model_both_roles_and_reports_usage_without_invoking_it():
    # Construct an inert transcript with synthetic telemetry for testing the future interface only.
    class Transcript:
        model = FLASH
        def __init__(self):
            self.keys = []
        def __call__(self, request):
            self.keys.append((request.fingerprint(), request.model, request.role))
            if request.role == 'execute':
                raw = json.dumps({'result': 'supported', 'from': ['input-a', 'input-b']})
            elif request.arm == 'v5':
                assert '# Decide:' in request.prompt and '"phase":"decide"' not in request.prompt
                raw = mock_shadow_decide_output(json.dumps({'phase': 'decide', 'contract': 'evidence-review-v1',
                    'max_steps': 3, 'sheet': json.loads(dict(request.files)['decision-review.json'])}))
            else:
                assert '# Task' in request.prompt
                raw = MockReplies()(request).text
            return Reply(raw, self.model, 1, provider_calls=2, input_tokens=40, peak_input_tokens=30,
                         output_tokens=8, cached_input_tokens=4)
    tape = Transcript()
    case = make_case('independent-record', 19)
    for arm in ('v4', 'v5'):
        result = harness.run_trial(case, arm, tape)
        assert result.completed
        m = arm_metrics([result])
        assert m['source_calls_per_unit'] == ratio(3, 1) and m['provider_calls_per_unit'] == ratio(6, 1)
        assert m['input_tokens_per_unit'] == ratio(120, 1) and m['output_tokens_per_unit'] == ratio(24, 1)
        assert (m['peak_input_tokens']['amount'], m['cached_input_tokens']['amount']) == (30, 12)
    assert len({key for key, _, _ in tape.keys}) == 6
    assert {model for _, model, _ in tape.keys} == {FLASH} and {role for *_, role in tape.keys} == {'decide', 'execute'}
    class WrongModel(MockReplies):
        def __call__(self, request):
            return replace(super().__call__(request), model=FLASH) if request.role == 'execute' else super().__call__(request)
    with pytest.raises(ValueError, match='provenance'):
        harness.run_trial(case, 'v5', WrongModel())


def test_frozen_checklist_refuses_two_contents_under_one_record_id():
    good = make_case('rephrased-repeat', 19).freezes[0]
    past = good.history[-1]
    patched = replace(past.check.records[0], approval='PENDING')
    with pytest.raises(ValueError, match='two frozen editions'):
        replace(good, history=(replace(past, check=replace(past.check, records=(patched,))),)).packet()


def test_reader_refusal_with_a_credible_nested_result_is_not_a_conclusion():
    class Refused(MockReplies):
        def __call__(self, request):
            r = super().__call__(request)
            if request.role == 'execute':
                return replace(r, text=json.dumps({'accepted': False, 'data': json.loads(r.text)}))
            return r
    t = harness.run_trial(make_case('independent-record', 19), 'v5', Refused())
    assert t.status == 'invalid_reading' and t.cycles == 1
    assert not (t.counts['delivered_conclusion'] or t.counts['verified_criteria'])
    assert arm_metrics([t])['execute_outcome_mapping'] == ratio(0, 0, unknown=1)


def test_seeded_deterministic_mock_report_matches_published_matrix():
    from pathlib import Path
    result = harness.report()
    assert result['paired']['pairs'] == 480 and result['paired']['reachable_pairs'] == 210
    assert all(p['pairs'] == 30 and not p['low_power'] for p in result['paired_by_family'].values())
    assert result['v5']['invariants']['pass'] and not result['paired']['noninferiority_supported']
    exact_cli_output = json.dumps(result, indent=2, sort_keys=True) + '\n'
    matrix = Path(__file__).resolve().parents[3] / 'docs/v16-shadow-evaluation.md'
    assert sha256(exact_cli_output.encode()).hexdigest() in matrix.read_text(encoding='utf-8')


def test_certified_material_change_is_one_opportunity_even_in_a_legacy_batch():
    class DoubleRead(MockReplies):
        def __call__(self, request):
            reply = super().__call__(request)
            if request.cycle == 2 and request.role == 'decide':
                body = json.loads(reply.text)
                steps = body['data']['steps']
                steps.append(dict(steps[0], test_key='another-key', description='Another wording.'))
                return replace(reply, text=json.dumps(body))
            return reply
    t = harness.run_trial(make_case('material-revision', 23), 'v4', DoubleRead())
    m = arm_metrics([t])
    assert t.counts['admit_changed_input'] == 2 and t.status == 'unmapped'  # No multi-read checkpoint on this deck.
    assert m['certified_change_proposal'] == m['certified_change_admission'] == ratio(1, 1)
    assert m['missed_justified_changes'] == ratio(0, 1)
