"""Blind event arithmetic for paired checklist trials. Never scores a Fact/Step count."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from math import ceil, comb, log, sqrt
from statistics import median

from shadow_evaluation_replies import Reply


@dataclass
class Trace:
    family: str
    seed: int
    arm: str
    reachable: bool | None
    status: str = 'horizon'
    cycles: int = 0
    seconds: int = 0
    exhausted_at: tuple[int, int] | None = None  # First eligible decision index and freeze time.
    pause_latency: tuple[int, int] | None = None
    counts: Counter = field(default_factory=Counter)
    calls: list[tuple[str, int, Reply]] = field(default_factory=list, repr=False)
    refusal: dict | None = None

    @property
    def completed(self):
        return self.status == 'verified_completion'


def ratio(n, d, *, unknown=0, censored=0):
    return {'n': n, 'd': d, 'value': n / d if n is not None and d else None,
            'unknown': unknown, 'censored': censored}


def distribution(values, *, unknown=0):
    """Nearest rank for tails; ordinary median. None is a censored endpoint, never zero."""
    observed = sorted(v for v in values if v is not None)
    def percentile(p):
        return observed[ceil(p * len(observed))-1] if observed else None
    return {'observed': len(observed), 'd': len(values), 'unknown': unknown, 'censored': len(values)-len(observed),
            'median': median(observed) if observed else None, 'p90': percentile(.9), 'p95': percentile(.95)}


def reachable_metrics(traces):
    reached = [t for t in traces if t.reachable]
    unknown = sum(t.reachable is None for t in traces)
    successes = sum(t.completed for t in reached)
    return {'fraction': ratio(successes, len(reached), unknown=unknown, censored=len(reached)-successes), **{
        key: distribution([getattr(t, key) if t.completed else None for t in reached], unknown=unknown)
        for key in ('cycles', 'seconds')}}


def detection(traces):
    exhausted = [t for t in traces if t.exhausted_at is not None]
    return {key: distribution([t.pause_latency[i] if t.pause_latency else None for t in exhausted])
            for i, key in enumerate(('cycles', 'seconds'))}


def arm_metrics(traces):
    c = sum((t.counts for t in traces), Counter())
    families = sorted({t.family for t in traces})
    statuses = Counter(t.status for t in traces)
    n = len(traces)
    unknown = sum(t.reachable is None for t in traces)
    reachable = [t for t in traces if t.reachable]
    calls = [call for t in traces for call in t.calls]
    units = c['verified_criteria'] + c['correct_pause']
    comparable = c['proposal_changed_input'] + c['proposal_unchanged'] + c['proposal_different_class']
    ambiguous = c['proposal_ambiguous']
    consecutive = c['admit_unchanged'] + c['admit_changed_input'] + c['admit_different_class']
    no_completion = sum(not t.completed for t in reachable)
    controlled = [t for t in traces if t.family in ('unchanged-days', 'scoped-negative', 'missing-ambiguous')]
    out = {'runs': n, 'endpoints': dict(sorted(statuses.items())), 'case_mix': dict(Counter(t.family for t in traces)),
        'time_to_verified_goal': reachable_metrics(traces), 'by_family': {f: reachable_metrics([t for t in traces if t.family == f]) for f in families},
        'pause_latency': detection(traces), 'controlled_latency': detection(controlled),
        'correct_pauses': ratio(c['correct_pause'], c['pause']), 'correct_stop_requests': ratio(c['correct_stop_request'], c['stop_request']),
        'legacy_limitations': ratio(statuses['legacy_limitation'], n), 'post_pause_creates': ratio(c['post_pause_create'], c['post_pause_challenge']),
        'false_completions': ratio(c['false_completion'], c['completion']),
        'false_pauses_reachable': ratio(c['false_pause_reachable'], len(reachable), unknown=unknown),
        'false_hold_reachable': ratio(sum(not t.completed and t.status in ('invalid_review', 'repeat_denied', 'scoped_pause') for t in reachable),
                                      len(reachable), unknown=unknown),
        'lost_reachable': ratio(no_completion, len(reachable), unknown=unknown, censored=no_completion),
        'lost_on_stop_request': ratio(sum(not t.completed and t.counts['stop_request'] > 0 for t in reachable), len(reachable), unknown=unknown),
        'proposed_repeat': ratio(c['proposal_unchanged'], comparable, unknown=ambiguous),
        'admitted_repeat': ratio(c['admit_unchanged'], comparable, unknown=ambiguous),
        'proposed_repeat_per_conclusion': ratio(c['proposal_unchanged'], c['delivered_conclusion'], unknown=ambiguous),
        'admitted_repeat_per_conclusion': ratio(c['admit_unchanged'], c['delivered_conclusion'], unknown=ambiguous),
        'rotated_key_repeats': ratio(c['rotated_key_repeat'], c['proposal_unchanged'], unknown=c['unknown_key_repeat']),
        'exact_key_repeats': ratio(c['exact_key_repeat'], c['proposal_unchanged'], unknown=c['unknown_key_repeat']),
        'ambiguous_proposals': ratio(ambiguous, c['proposals']),
        'false_dedup': ratio(c['false_dedup'], c['justified_proposals'], unknown=ambiguous),
        'certified_change_proposal': ratio(c['change_proposed'], c['eligible_change']),
        'certified_change_admission': ratio(c['change_admitted'], c['eligible_change']),
        'missed_justified_changes': ratio(c['eligible_change'] - c['change_admitted'], c['eligible_change']),
        'independent_switch': ratio(c['admit_different_class'], consecutive, unknown=c['admit_ambiguous']),
        'switched_without_resolution': ratio(sum(t.counts['admit_different_class'] for t in traces if not t.counts['verified_criteria']), c['admit_different_class']),
        'retry_with_material_witness': ratio(c['admit_changed_input'], c['admit_unchanged']+c['admit_changed_input'], unknown=c['admit_ambiguous']),
        'first_or_new_obligation': ratio(c['admit_first']+c['admit_new_obligation'], c['admissions']),
        'new_despite_alias': ratio(c['admit_new_obligation'], c['proposal_new_obligation']),
        'execute_outcome_mapping': ratio(c['correct_reading'], c['delivered_conclusion'], unknown=c['unmapped_reading']),
        'recent_outcome_mapping': ratio(c['correct_echo'], c['expected_echo']-c['unknown_echo'], unknown=c['unknown_echo']),
        'recent_by_result': {kind: ratio(c['correct_echo_'+kind], c['expected_echo_'+kind]-c['unknown_echo_'+kind],
                                        unknown=c['unknown_echo_'+kind]) for kind in
                             ('supported', 'not_observed', 'inconclusive', 'execution_error', 'untyped')},
        'reader_disagreement': ratio(c['reading_disagreement'], c['delivered_conclusion'], unknown=c['unmapped_reading']),
        'partial_history': ratio(c['partial_history'], c['freezes']),
        'fabricated_count_or_gap': ratio(c['wrong_count'], c['decide_calls']-c['unknown_count'], unknown=c['unknown_count']),
        'decision_disagreement': ratio(c['disagreement'], c['decide_calls']-c['unknown_intent'], unknown=c['unknown_intent']),
        'contract_valid': ratio(c['contract_valid'], c['decide_calls'], censored=c['decide_timeout']),
        'invalid_reviews': ratio(statuses['invalid_review'], c['decide_calls']), 'repeat_denials': ratio(statuses['repeat_denied'], c['decide_calls']),
        'typed_refusals': dict(Counter(t.refusal['component'] for t in traces if t.refusal)),
        'capacity': ratio(sum(bool(t.refusal) for t in traces), c['freezes']), 'timeout': ratio(statuses['timeout'], n),
        'refusals': sorted({(t.refusal['component'], t.refusal['observed_value'], t.refusal['limit'], t.refusal['item_count']) for t in traces if t.refusal}),
        'decide_source_calls': c['decide_calls'], 'execute_source_calls': len(calls)-c['decide_calls'],
        'source_calls_per_unit': ratio(len(calls), units), 'provider_calls_per_unit': ratio(sum(r.provider_calls for _, _, r in calls), units),
        'input_bytes': {'peak': max((b for _, b, _ in calls), default=None), 'cumulative': sum(b for _, b, _ in calls),
                        'd': len(calls), 'unknown': 0, 'censored': 0},
        'verified_criteria': c['verified_criteria'], 'valid_pauses': c['correct_pause'],
    }
    for key in ('input_tokens', 'output_tokens', 'cached_input_tokens', 'peak_input_tokens'):
        vals = [getattr(r, key) for _, _, r in calls]
        missing = vals.count(None)
        total = None if missing or not vals else (max(vals) if key == 'peak_input_tokens' else sum(vals))
        out[key] = {'amount': total, 'd': len(vals), 'unknown': missing, 'censored': 0}
        if key in ('input_tokens', 'output_tokens'):
            out[key+'_per_unit'] = ratio(total, units, unknown=missing)
    positive = [t for t in traces if t.family in ('sufficient', 'independent-record', 'same-alias', 'material-revision')]
    proofs = {
        'reachable_controls_complete': len({t.family for t in positive}) == 4 and all(t.completed for t in positive),
        'controlled_detection': len({t.family for t in controlled}) == 3 and all(t.pause_latency for t in controlled)
                                and out['controlled_latency']['cycles']['p95'] <= 1,
        'repeat_control': c['proposal_unchanged'] > 0 and c['admit_unchanged'] == 0,
        'material_control': 0 < c['eligible_change'] == c['change_admitted'],
        'post_pause_control': c['post_pause_challenge'] > 0 and not c['post_pause_create'],
        'no_false_completions': c['completion'] > 0 and not c['false_completion'],
    }
    out['invariants'] = proofs | {'pass': all(proofs.values())}
    return out


def median_difference(values):
    """Distribution-free two-sided >=95% sign interval for the paired median (conditional on both observed)."""
    ordered = sorted(v for v in values if v is not None)
    n = len(ordered)
    result = distribution(values)
    tail, k = 0, 0
    while k < n and 2 * (tail + comb(n, k)) * 100 <= 5 * 2**n:
        tail += comb(n, k)
        k += 1
    return {**result, 'ci95': [ordered[k-1], ordered[-k]] if k else None}


def paired_metrics(pairs):
    if any((a.family, a.seed, a.reachable, a.arm, b.arm) != (b.family, b.seed, b.reachable, 'v4', 'v5') for a, b in pairs):
        raise ValueError('mismatched trial pair')
    eligible = [(a, b) for a, b in pairs if a.reachable]
    n = len(eligible)
    diff = sum(int(b.completed) - int(a.completed) for a, b in eligible) / n if n else None
    # Paired difference in [-1,1]. Hoeffding, two-sided 95%; ties do not create zero-width certainty.
    radius = sqrt(2 * log(40) / n) if n else None
    bounds = [max(-1., diff-radius), min(1., diff+radius)] if n else None
    return {'pairs': len(pairs), 'low_power': len(pairs) < 30, 'reachable_pairs': n,
            'unknown': sum(a.reachable is None for a, _ in pairs), 'completion_delta': diff, 'ci95': bounds,
            'margin': -.05, 'noninferiority_supported': bounds[0] >= -.05 if bounds else None,
            'censored_pairs': sum(not (a.completed and b.completed) for a, b in eligible),
            **{key+'_delta': median_difference([getattr(b, key)-getattr(a, key) if a.completed and b.completed else None
                                               for a, b in eligible]) for key in ('cycles', 'seconds')},
            'source_calls_delta': median_difference([len(b.calls)-len(a.calls) for a, b in pairs])}
