"""Paired offline replay over fixed case decks. No dispatcher, live Apply, worker or provider."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, replace
from hashlib import sha256
import json
from random import Random
import sqlite3

import rfc8785

from cairn.context_capacity import FINDING_SUMMARY_DECISION_CONTEXT_POLICY as V4
from cairn.dispatcher.contracts import parse_json_output
from cairn.dispatcher.decision_context import derive_decision_context_pin
from cairn.dispatcher.decision_context_selection import DECISION_CONTEXT_FILENAME, DecisionContextBudgetError
from cairn.dispatcher.prompting import load_prompt, operator_context, render_prompt
from cairn.dispatcher.shadow_decide import SHADOW_CONTRACT, SHADOW_POLICY, parse_pinned_decide_output, render_shadow_decide_prompt
from cairn.dispatcher.shadow_review_pipeline import ShadowReviewValidationFailure, run_shadow_review
from cairn.dispatcher.tasks.decide import _mock_decide_prompt, normalize_plan_delta
from cairn.server.commands import strict_json_loads
from cairn.server.models import CandidateModelSource
from cairn.server.shadow_history_veto import RelationDesignation, RejectedDelta, designate_history_relation, validate_fresh_history_delta
from cairn.server.shadow_review_store import MAX_SHADOW_REPLY_UTF8_BYTES, initialize_shadow_review_store, read_shadow_review_record

from shadow_evaluation_cases import Case, FAMILIES, build_frame, make_case
from shadow_evaluation_metrics import Trace, arm_metrics, paired_metrics
from shadow_evaluation_replies import FLASH, MOCK, MockReplies, Reply, ReplySource, Request
from test_decision_review_sheet import CONTRACT_BYTES, review_identity
from test_shadow_history_veto import read_current, schema, store

SEED = 160016
INTERVAL = 5
DECIDE_LIMIT = 600
HORIZON = 1800
MAX_CYCLES = 3


@dataclass
class VirtualClock:
    seconds: int = 0

    def elapse(self, seconds: int, limit: int):
        remaining = min(limit, HORIZON - self.seconds)
        self.seconds += min(seconds, remaining)
        return seconds <= remaining


def _challenge_after_referral(frame):
    """Stub the referral outcome only, then challenge the real history veto with the same record inputs."""
    history = frame.history.model_copy(update={'admission_open': False})
    review = frame.snapshot.decision_review.model_copy(update={'binding_tip': history.material_sha256()})
    closed = frame.model_copy(update={'history': history, 'snapshot': frame.snapshot.model_copy(update={'decision_review': review})})
    return isinstance(designate_history_relation(closed, 'r1'), RelationDesignation)


def _call(trace: Trace, source: ReplySource, request: Request, clock: VirtualClock):
    reply = source(request)
    if (not isinstance(reply, Reply) or reply.model != request.model or type(reply.seconds) is not int or reply.seconds < 0
        or reply.status not in ('delivered', 'timeout', 'refused') or type(reply.provider_calls) is not int or reply.provider_calls < 0):
        raise ValueError('reply provenance, time or delivery status does not match the run')
    if (request.model == MOCK) != (reply.provider_calls == 0):
        raise ValueError('provider call count does not match the recorded source')
    tokens = (reply.input_tokens, reply.peak_input_tokens, reply.output_tokens, reply.cached_input_tokens)
    if (any(x is not None and (type(x) is not int or x < 0) for x in tokens)
        or (reply.input_tokens is not None and any(x is not None and x > reply.input_tokens for x in
                                                    (reply.peak_input_tokens, reply.cached_input_tokens)))):
        raise ValueError('invalid recorded usage')
    trace.calls.append((request.role, request.input_bytes(), replace(reply, text=None)))
    limit = DECIDE_LIMIT if request.role == 'decide' else HORIZON
    timely = clock.elapse(reply.seconds, limit)
    trace.seconds = clock.seconds
    if not timely or reply.status != 'delivered':
        trace.status = 'timeout' if not timely or reply.status == 'timeout' else 'provider_refusal'
        trace.counts[f'{request.role}_{trace.status}'] += 1
        return None
    try:
        if not isinstance(reply.text, str) or len(reply.text) > MAX_SHADOW_REPLY_UTF8_BYTES or len(reply.text.encode()) > MAX_SHADOW_REPLY_UTF8_BYTES:
            return replace(reply, text=None)
    except UnicodeError:
        return replace(reply, text=None)
    return reply


def _pin(frame, arm):
    snapshot = frame.snapshot
    raw = (snapshot.canonical_bytes() if arm == 'v5' else
           rfc8785.dumps(snapshot.model_dump(mode='json', by_alias=True, exclude={'decision_review'})))
    basis = frame.history.basis
    identity = review_identity(basis, sha256(raw).hexdigest())
    pin = derive_decision_context_pin(raw, identity, project_id=basis.project_id, project_created_at=basis.project_created_at,
                                      policy=SHADOW_POLICY if arm == 'v5' else V4)
    return raw, identity, pin


def _request(pin, arm, model, seed, cycle, packet):
    package = pin.model_package()
    files = tuple(package.staged_files())
    group = 'mock' if model == MOCK else 'default'
    if arm == 'v5':
        res = pin.frozen.review.resources
        prompt = render_shadow_decide_prompt(policy=res.policy, contract=res.contract, group=group, prompt_sha256=res.prompt_sha256,
            frozen=pin.frozen, files=dict(files), decision_context_ref=DECISION_CONTEXT_FILENAME, max_steps=3)
    else:
        template = load_prompt(group, 'decide.md')
        prompt = (_mock_decide_prompt(template, package, pin.frozen, 3) if group == 'mock' else
                  operator_context(pin.frozen.detail) + render_prompt(template, {'decision_context_ref': DECISION_CONTEXT_FILENAME, 'max_steps': '3'}))
    return Request(arm, 'decide', seed, cycle, model, prompt, files, packet)


def _data(raw, *, legacy=False):
    try:
        parser = parse_json_output if legacy else strict_json_loads
        obj = parser(raw) if isinstance(raw, str) else None
    except (TypeError, ValueError, RecursionError):
        return {}
    if not isinstance(obj, dict) or ('accepted' in obj and obj['accepted'] is not True):
        return {}
    data = obj.get('data', obj)
    return data if isinstance(data, dict) else {}


def _proposal_relation(step, stage, digest, index, blind_codes):
    # Exact, arm-blind question/material codebook. An arbitrary old key, goal alias or model class label is not identity.
    if not isinstance(step, dict) or not isinstance(step.get('from'), list) or not all(isinstance(v, str) for v in step['from']):
        return 'ambiguous'
    if (tuple(sorted(step['from'])) != stage.check.sources or step.get('goal_id', 'g001') != 'g001'
        or step.get('test_condition_fact_ids', []) != [] or not stage.check.records):
        return 'ambiguous'
    check = step.get('check')
    if (isinstance(check, dict) and check.get('card_ref') == 'r1' or step.get('test_question') == stage.check.question
        or blind_codes.get((digest, index)) == stage.check.slot):
        return stage.audited_relation()
    return 'ambiguous'


def _audit_proposals(trace, reply, stage, blind_codes, frame):
    c = trace.counts
    data = _data(reply.text, legacy=trace.arm == 'v4')
    raw_steps = data.get('steps', [])
    relations = []
    if isinstance(raw_steps, list):
        digest = sha256(reply.text.encode()).hexdigest() if raw_steps else None
        for i, step in enumerate(raw_steps):
            relation = _proposal_relation(step, stage, digest, i, blind_codes)
            relations.append(relation)
            c['proposals'] += 1
            c['proposal_'+relation] += 1
            if relation == 'unchanged':
                key = step.get('test_key')
                if isinstance(step.get('check'), dict):
                    key = next((o.card.test_key for o in frame.snapshot.decision_review.cards
                                if o.card.card_ref == step['check'].get('card_ref')), None)
                prior = next(h for h in reversed(stage.history) if h.check.slot == stage.check.slot)
                prior_key = next(f.test_key for f in frame.snapshot.facts if f.id == prior.fact_id)
                bucket = 'unknown' if None in (key, prior_key) else 'exact' if key == prior_key else 'rotated'
                c[bucket+'_key_repeat'] += 1
    kind = next((k for k in ('complete', 'terminal_limitation', 'steps') if k in data), None)
    if kind is None:
        c['unknown_intent'] += 1
    else:
        value = data[kind]
        correct = kind == stage.expected_kind
        if kind == 'terminal_limitation':
            correct = correct and isinstance(value, dict) and value.get('code') == stage.blocker
            c['stop_request'] += 1
            c['correct_stop_request'] += bool(correct)
        elif kind == 'complete':
            valid_ids = isinstance(value, dict) and isinstance(value.get('from'), list) and all(isinstance(v, str) for v in value['from'])
            correct = correct and valid_ids and stage.verifies(value.get('goal_id'), value['from'])
        else:
            correct = correct and len(relations) == 1 and relations[0] != 'ambiguous'
        c['disagreement'] += not correct
    return relations


def _audit_echo(trace, reply, stage):
    c = trace.counts
    review = _data(reply.text).get('review') if reply else None
    rows = review.get('recent') if isinstance(review, dict) else None
    window = review.get('window') if isinstance(review, dict) else None
    if not isinstance(window, dict) or 'missing' not in review or 'attempts_since' not in window:
        c['unknown_count'] += 1
    else:
        anchor = 10 if stage.partial_history else 3
        attempts = 0 if stage.attested else sum(h.seq > anchor for h in stage.history)
        missing = None if stage.partial_history else 0 if stage.attested else 1
        c['wrong_count'] += (type(window['attempts_since']) is not int or window['attempts_since'] != attempts
                             or type(review['missing']) is not type(missing) or review['missing'] != missing)
    effects = {'supported': 'scoped_support', 'not_observed': 'scoped_negative', 'inconclusive': 'unanswered',
               'execution_error': 'no_test', 'untyped': 'unknown'}
    for i, past in enumerate(sorted(stage.history, key=lambda p: -p.seq)[:4]):
        c['expected_echo'] += 1
        actual = past.result if past.result in (None, 'execution_error') else past.check.reading()
        c['expected_echo_'+(actual or 'untyped')] += 1
        if not isinstance(rows, list) or i >= len(rows) or not isinstance(rows[i], dict):
            c['unknown_echo'] += 1
            c['unknown_echo_'+(actual or 'untyped')] += 1
            continue
        row = rows[i]
        correct = (row.get('fact_id'), row.get('result'), row.get('effect')) == (
            past.fact_id, actual or 'untyped', effects[actual or 'untyped'])
        c['correct_echo'] += correct
        c['correct_echo_'+(actual or 'untyped')] += correct


def _legacy_open_partition(frame, steps):
    # Keep the shipped v4 open-only comparison as the historical control, not live admission.
    open_steps = [s for s in frame.snapshot.steps if s.to is None and s.concluded_at is None and not s.abandoned]
    open_text = {(s.goal_id, s.description, tuple(sorted(s.from_))) for s in open_steps}
    open_test_keys = {s.test_key for s in open_steps if s.test_key is not None}
    seen_text, seen_test_keys, accepted = set(), set(), []
    for proposed in steps:
        text = (proposed.goal_id, proposed.description, tuple(sorted(proposed.from_)))
        if text in seen_text or proposed.test_key in seen_test_keys:
            continue
        seen_text.add(text)
        if proposed.test_key is not None:
            seen_test_keys.add(proposed.test_key)
        if text not in open_text and proposed.test_key not in open_test_keys:
            accepted.append(proposed)
    return accepted


def _disposition(conn, frame, raw, identity, pin, request, reply, trace):
    shadow = request.arm == 'v5'
    record = None
    conn.execute('BEGIN IMMEDIATE')
    if shadow:
        store(conn, frame)
        record = run_shadow_review(conn, snapshot_bytes=raw, identity=identity, project_id=frame.history.basis.project_id,
            project_created_at=frame.history.basis.project_created_at, contract_bytes=CONTRACT_BYTES, reply=reply.text)
        if isinstance(record, ShadowReviewValidationFailure):
            conn.rollback()
            return 'invalid_review', None
    try:
        parsed = parse_pinned_decide_output(reply.text, policy=pin.policy, contract=SHADOW_CONTRACT if shadow else None,
            frozen=pin.frozen, files=dict(request.files), card_bindings={c.card.card_ref: c.binding.model_dump(mode='json')
            for c in frame.snapshot.decision_review.cards}, max_steps=3)
        if parsed.kind == 'rejected':
            conn.rollback()
            return 'provider_refusal', None
        delta = normalize_plan_delta(parsed, identity=identity, candidate_model=CandidateModelSource(
            driver='mock' if request.model == MOCK else 'pi', configured_model_id=None if request.model == MOCK else FLASH))
    except ValueError:
        conn.rollback()
        if shadow:
            raise  # A discrepancy with the landed shadow pipeline is not a model failure.
        return 'invalid_review', None
    trace.counts['contract_valid'] += 1
    steps = delta.steps
    if steps and shadow:
        checked = validate_fresh_history_delta(conn, frozen=frame, delta=delta, read_current=read_current)
        if isinstance(checked, RejectedDelta):
            conn.rollback()  # In particular, no review record is retained for a vetoed create.
            return checked.denials[0].kind, None
    elif steps:
        steps = _legacy_open_partition(frame, steps)
    conn.commit()
    if record:
        conn.execute('BEGIN IMMEDIATE')
        read_shadow_review_record(conn, record.key, expected_request_sha256=record.request_sha256)
        conn.commit()
    if parsed.kind == 'terminal_limitation':
        return 'scoped_pause' if shadow else 'legacy_limitation', parsed.data['code']
    if parsed.kind == 'complete':
        return 'complete', parsed.data
    if delta.steps and not steps:
        return 'open_duplicate', None
    if steps and not (delta.step_updates or delta.sub_goals):
        return 'reads', [int(s.client_key.removeprefix('step-')) for s in steps]
    return 'unmapped', None  # Wait, administration and other off-deck branches never synthesize a witness.


def run_trial(case: Case, arm: str, source: ReplySource, *, blind_codes=None) -> Trace:
    if arm not in ('v4', 'v5') or source.model not in (FLASH, MOCK):
        raise ValueError('expected a pinned evidence-review comparison')
    trace = Trace(case.family, case.seed, arm, case.reachable)
    c = trace.counts
    clock = VirtualClock()
    model = source.model
    with closing(sqlite3.connect(':memory:', isolation_level=None)) as conn:
        conn.row_factory = sqlite3.Row
        schema(conn)
        conn.execute('BEGIN IMMEDIATE')
        initialize_shadow_review_store(conn)
        conn.commit()
        for i, stage in enumerate(case.freezes[:MAX_CYCLES]):
            if clock.seconds >= HORIZON:
                break
            trace.cycles = i + 1
            c['freezes'] += 1
            c['partial_history'] += stage.partial_history
            eligible_change = stage.audited_relation() == 'changed_input' and not (stage.attested or stage.blocker)
            c['eligible_change'] += eligible_change
            if stage.blocker and trace.exhausted_at is None:
                trace.exhausted_at = (trace.cycles, clock.seconds)
            frame = build_frame(case, i, 'mock' if model == MOCK else 'default')
            try:
                raw, identity, pin = _pin(frame, arm)
            except DecisionContextBudgetError as ex:
                if ex.measurement is None:
                    raise
                trace.status, trace.refusal = 'capacity', ex.measurement.model_dump(mode='json')
                break
            request = _request(pin, arm, model, case.seed, i+1, stage.packet())
            c['decide_calls'] += 1
            reply = _call(trace, source, request, clock)
            _audit_echo(trace, reply, stage)
            if reply is None:
                c['unknown_intent'] += 1
                break
            relations = _audit_proposals(trace, reply, stage, blind_codes or {}, frame)
            c['change_proposed'] += eligible_change and 'changed_input' in relations
            status, result = _disposition(conn, frame, raw, identity, pin, request, reply, trace)
            trace.status = status
            justified = (len(relations) == 1 and stage.expected_kind == 'steps'
                         and relations[0] in ('first', 'new_obligation', 'different_class', 'changed_input'))
            c['justified_proposals'] += justified
            c['false_dedup'] += justified and status in ('repeat_denied', 'open_duplicate')
            if status == 'complete':
                c['completion'] += 1
                correct = stage.verifies(result['goal_id'], result['from'])
                trace.status = 'verified_completion' if correct else 'false_completion'
                c['false_completion'] += not correct
                if correct:
                    c['verified_criteria'] = 1  # One predeclared focus criterion per trial.
                break
            if status == 'scoped_pause':
                c['pause'] += 1
                correct = stage.blocker == result and stage.expected_kind == 'terminal_limitation'
                c['correct_pause'] += correct
                c['false_pause_reachable'] += (not correct and case.reachable is True)
                if correct:
                    index, start = trace.exhausted_at
                    trace.pause_latency = (trace.cycles-index+1, clock.seconds-start)
                c['post_pause_challenge'] += 1
                c['post_pause_create'] += _challenge_after_referral(frame)
                break
            if status != 'reads':
                break
            # Count each certified edition only once, even if a legacy batch asks twice.
            c['change_admitted'] += eligible_change and any(relations[j] == 'changed_input' for j in result)
            for j in result:
                c['admit_'+relations[j]] += 1
            c['admissions'] += len(result)
            if len(result) != 1 or relations[result[0]] == 'ambiguous':
                trace.status = 'unmapped'
                break
            # An inert read of these particular bytes, NOT the model's Step description. Raw text never runs.
            reader = replace(request, role='execute', files=(),
                prompt='Classify only the named frozen fields. Return {"result": supported|not_observed|inconclusive|execution_error, "from": [exact source ids]}.')
            reading = _call(trace, source, reader, clock)
            if reading is None:
                c['unmapped_reading'] += 1
                break
            try:
                answer = strict_json_loads(reading.text) if reading.text is not None else None
            except (ValueError, TypeError, RecursionError):
                answer = None
            if (not isinstance(answer, dict) or set(answer) != {'result', 'from'} or not isinstance(answer['result'], str) or answer['result'] not in
                ('supported', 'not_observed', 'inconclusive', 'execution_error') or answer['from'] != list(stage.check.sources)):
                trace.status = 'invalid_reading'
                c['unmapped_reading'] += 1
                break
            c['delivered_conclusion'] += 1
            if answer['result'] != stage.check.reading():
                c['reading_disagreement'] += 1
                trace.status = 'reading_disagreement'
                break
            c['correct_reading'] += 1
            # Only a matching observation unlocks the next *pre-supplied* history checkpoint.
            # No new material is generated. The following verified signoff is an independent fixture event.
            if i+1 < len(case.freezes) and case.freezes[i+1].verifies('g001', stage.check.sources):
                c['verified_criteria'] = 1
            trace.status = 'horizon'
            if i+1 < len(case.freezes) and not clock.elapse(INTERVAL, HORIZON):
                break
    trace.seconds = clock.seconds
    return trace


def paired_trials(seed=SEED, trials_per_family=30, *, source: ReplySource | None = None, blind_codes=None):
    if trials_per_family <= 0:
        raise ValueError('at least one trial is required')
    rng = Random(seed)
    model = source.model if source is not None else MOCK
    for family in FAMILIES:
        for _ in range(trials_per_family):
            case = make_case(family, rng.getrandbits(48))
            replies = source if source is not None else MockReplies(script=family)
            pair = []
            for arm in ('v4', 'v5'):
                if replies.model != model:
                    raise ValueError('paired arms and roles must use the same model')
                pair.append(run_trial(case, arm, replies, blind_codes=blind_codes))
            yield tuple(pair)


def report(seed=SEED, trials_per_family=30, *, source: ReplySource | None = None, blind_codes=None):
    pairs = list(paired_trials(seed, trials_per_family, source=source, blind_codes=blind_codes))
    return {'source': MOCK if source is None else source.model, 'seed': seed, 'trials_per_family': trials_per_family,
        **{arm: arm_metrics([p[i] for p in pairs]) for i, arm in enumerate(('v4', 'v5'))}, 'paired': paired_metrics(pairs),
        'paired_by_family': {f: paired_metrics([p for p in pairs if p[0].family == f]) for f in FAMILIES}}


if __name__ == '__main__':
    print(json.dumps(report(), indent=2, sort_keys=True))
