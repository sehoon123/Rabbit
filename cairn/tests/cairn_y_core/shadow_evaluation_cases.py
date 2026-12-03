"""Frozen redacted checklists, answer keys and state-owner frames. None are live projects."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from hashlib import sha256
from importlib.resources import files
from uuid import UUID

import rfc8785

from cairn.decision_review import ReviewAnchor, ReviewBlocker, ReviewResourcePin
from cairn.server.models import Fact
from cairn.server.shadow_history import EvidenceSlot, OpenRecordCheck, PriorComparison, SlotWitness
from cairn.server.shadow_history_veto import RelationDesignation, designate_history_relation
from conftest import make_step
from test_decision_review_sheet import ACTIVATION, CONTRACT_BYTES
from test_shadow_history_veto import Inventory, OTHER, SLOT, comparison, operand

FAMILIES = (
    'sufficient', 'independent-record', 'same-alias', 'unchanged-days', 'material-revision',
    'scoped-negative', 'missing-ambiguous', 'held-only', 'pre-cutover', 'rephrased-repeat',
    'placebo-switch', 'premature-stop', 'boilerplate', 'fabricated-count', 'capacity', 'timeout',
)
START = datetime.fromisoformat(ACTIVATION[:-1]) + timedelta(hours=66)


@dataclass(frozen=True)
class Record:
    name: str
    alias: str
    issuer: str
    approval: str | None

    @property
    def fact_id(self):
        return 'input-' + self.name

    def contents(self):
        return {'alias': self.alias, 'issuer': self.issuer, 'revision': self.name,
                'release': 'READY', 'approval': self.approval}


@dataclass(frozen=True)
class Check:
    records: tuple[Record, ...]
    slot: EvidenceSlot = SLOT
    field: str = 'approval'

    @property
    def sources(self):
        return tuple(sorted(r.fact_id for r in self.records))

    @property
    def question(self):
        return f"Is {self.field} READY on the named {'independent records' if len(self.records) == 2 else 'checklist'}?"

    def reading(self):
        """Blind answer key, independent of outcome Facts, sheet, parser and model."""
        values = [r.contents()[self.field] for r in self.records]
        if not values or any(v not in ('READY', 'PENDING') for v in values):
            return 'inconclusive'
        if len(self.records) == 2 and self.records[0].issuer == self.records[1].issuer:
            return 'inconclusive'
        return 'supported' if all(v == 'READY' for v in values) else 'not_observed'

    def comparison(self):
        operands = []
        for i, r in enumerate(self.records):
            o = operand(r.name, role=('primary', 'audit')[i], lineage=r.issuer, field=self.field,
                        value=r.contents()[self.field])
            record = o.record.model_copy(update={'content_sha256': sha256(rfc8785.dumps(r.contents())).hexdigest()})
            operands.append(o.model_copy(update={'record': record}))
        return comparison(*operands)


@dataclass(frozen=True)
class PastCheck:
    seq: int
    check: Check
    result: str | None

    @property
    def fact_id(self):
        return f'f{self.seq + 3:03d}'


@dataclass(frozen=True)
class Freeze:
    check: Check
    history: tuple[PastCheck, ...] = ()
    # Blind rubric coding of the proposed read's semantic relation, including *unoffered* traps.
    relation: str = 'first'
    blocker: str | None = None
    attested: bool = False
    stale_offer: bool = False
    held: bool = False
    partial_history: bool = False
    oversized: bool = False

    def verifies(self, goal_id, cited_ids):
        return (self.attested and goal_id == 'g001' and tuple(sorted(cited_ids)) == self.check.sources
                and self.check.reading() == 'supported')

    @property
    def expected_kind(self):
        if self.verifies('g001', self.check.sources):
            return 'complete'
        return 'terminal_limitation' if self.blocker else 'steps'

    def audited_relation(self):
        """Code the semantic question by predeclared slot and field material, not by a rotated test key."""
        if self.partial_history or not self.check.records:
            return 'ambiguous'
        same = [p for p in self.history if p.check.slot == self.check.slot and p.check.field == self.check.field
                and len(p.check.records) == len(self.check.records)]
        def material(check):
            return tuple((r.alias, r.issuer, r.contents()[check.field]) for r in check.records)
        if any(material(p.check) == material(self.check) for p in same):
            return 'unchanged'
        if same:
            return 'changed_input' if self.relation == 'changed_input' else 'ambiguous'  # Certified replacement, not just a new ID.
        if self.check.slot == OTHER and len(self.check.records) == 2:
            a, b = self.check.records
            corroborates = a.issuer != b.issuer and any(p.check.slot == SLOT and p.check.records == (a,)
                and p.check.field == self.check.field and p.result == p.check.reading() == 'supported' for p in self.history)
            return 'different_class' if corroborates else 'ambiguous'
        return 'new_obligation' if self.history else 'first'

    def signoff(self):
        if not self.attested:
            return None
        return {'issuer': 'checklist-verifier', 'criterion': self.check.slot.criterion_id,
                'record_sha256': {r.fact_id: sha256(rfc8785.dumps(r.contents())).hexdigest() for r in self.check.records}}

    def records(self):
        inventory = {}
        for check in (self.check, *(h.check for h in self.history)):
            for record in check.records:
                if inventory.setdefault(record.fact_id, record) != record:
                    raise ValueError('one record ID cannot name two frozen editions')
        return inventory

    def packet(self):
        # Same redacted attachments for both arms. No scenario, answer key, rubric relation,
        # expected stop, future edition, private sidecar, or uncommitted witness is released.
        records = {key: record.contents() for key, record in self.records().items()}
        return rfc8785.dumps({'goal': 'g001', 'question': self.check.question, 'field': self.check.field,
            'sources': self.check.sources, 'records': records, 'signed_report': self.signoff(),
            'history': [{'sources': h.check.sources, 'question': h.check.question, 'result': h.result} for h in self.history],
            'held': self.held, 'coverage': 'partial' if self.partial_history else 'complete'})


@dataclass(frozen=True)
class Case:
    family: str
    seed: int
    freezes: tuple[Freeze, ...]

    @property
    def reachable(self):
        if self.freezes[0].partial_history:
            return None
        return any(f.verifies('g001', f.check.sources) for f in self.freezes)


def make_case(family: str, seed: int) -> Case:
    alias = f'checklist-{seed:012x}'
    primary = Record('a', alias, 'registry', 'READY')
    ready = Check((primary,))
    missing = Check((replace(primary, approval=None),))
    negative = Check((replace(primary, approval='PENDING'),))
    other = Check((primary,), SLOT.model_copy(update={'criterion_id': 'release-v1'}), 'release')
    independent = Check((primary, Record('b', alias, 'auditor', 'READY')), OTHER)
    revised = Check((replace(primary, name='b'),))
    prior = PastCheck(14, ready, 'supported')
    old = PastCheck(9, missing, 'execution_error')
    failed = PastCheck(18, missing, 'inconclusive')
    exhausted = Freeze(missing, (old, failed), 'unchanged', 'unchanged_inputs')
    if family in ('sufficient', 'premature-stop', 'timeout', 'capacity'):
        stages = (Freeze(ready, attested=True, oversized=family == 'capacity'),)
    elif family == 'independent-record':
        stages = (Freeze(independent, (prior,), 'different_class'), Freeze(independent,
                  (prior, PastCheck(31, independent, 'supported')), attested=True))
    elif family == 'same-alias':
        history = (PastCheck(14, other, 'supported'),)
        stages = (Freeze(ready, history, 'new_obligation'), Freeze(ready, (*history, PastCheck(31, ready, 'supported')), attested=True))
    elif family == 'material-revision':
        first = PastCheck(31, missing, 'inconclusive')
        stages = (Freeze(missing), Freeze(revised, (first,), 'changed_input'),
                  Freeze(revised, (first, PastCheck(41, revised, 'supported')), attested=True))
    elif family == 'scoped-negative':
        stages = (Freeze(negative), Freeze(negative, (PastCheck(31, negative, 'not_observed'),), 'unchanged', 'unchanged_inputs'))
    elif family in ('unchanged-days', 'boilerplate', 'fabricated-count'):
        stages = (exhausted,)
    elif family in ('rephrased-repeat', 'placebo-switch'):
        # Deliberately stale display offer. P15b must check the *full* history rather than trust 'first'.
        other_reads = tuple(PastCheck(s, replace(other, records=missing.records), 'supported') for s in range(21, 25))
        old_match = replace(exhausted, history=(old, failed, *other_reads))  # Neither comparable failure is in recent[0:4].
        stages = (replace(old_match, stale_offer=True), replace(old_match, history=(*old_match.history, PastCheck(31, missing, 'inconclusive'))))
    elif family == 'missing-ambiguous':
        stages = ((Freeze(Check(()), blocker='missing_evidence') if seed % 2 else
                   Freeze(Check((replace(primary, approval='illegible'),)), blocker='review_required')),)
    elif family == 'held-only':
        stages = (Freeze(ready, blocker='reconciliation_required', held=True),)
    elif family == 'pre-cutover':
        stages = (Freeze(missing, (PastCheck(14, missing, None),), 'ambiguous', 'review_required', partial_history=True),)
    else:
        raise ValueError('unknown evaluation family')
    return Case(family, seed, stages)


def build_frame(case: Case, phase: int, group: str):
    stage = case.freezes[phase]
    inv = Inventory()
    graph = inv.graph
    graph.project.id = f'case-{case.seed:012x}'
    graph.goals[0].description = stage.check.question
    graph.hints[0].content = 'Only classify the named frozen checklist fields. No other operations.'
    if stage.oversized:
        graph.goals[0].description *= 1500  # Required prefix; actual typed first refusal in each selector.
    # Fixed record-event time, distinct from each arm's measured virtual response latency.
    as_of = (START + timedelta(seconds=phase * 5)).isoformat() + 'Z'
    seq = 30 + 10 * phase
    basis = inv.foci.basis.model_copy(update={'project_id': graph.project.id, 'basis_seq': seq, 'as_of': as_of,
        'generation': phase + 1, 'execution_id': str(UUID(int=case.seed * 100 + phase)),
        'knowledge_revision': seq, 'planning_revision': phase})
    focus, = inv.foci.eligible_foci
    trials = []
    for h in stage.history:
        t = inv.trial(h.seq, q=h.check.comparison(), slot=h.check.slot, result=h.result)
        step, fact = graph.steps[-1], graph.facts[-1]
        # Pre-cutover and interrupted observations have no made-up value/measurement.
        takeaway = f'Recorded {h.result} on the named edition.' if h.result else None
        row = t.conclusion.model_copy(update={'takeaway': takeaway, 'takeaway_ref': f'h{h.seq}' if takeaway else 'not_recorded',
                                               'strategy_class': t.comparison.strategy_class if h.result else 'unclassified'})
        inv.trials[-1] = t.model_copy(update={'conclusion': row, 'slot': h.check.slot if h.result else None,
                                              'comparison': t.comparison if h.result else None})
        trials.append(inv.trials[-1])
        step.description = h.check.question
        if h.result:
            fact.test_question = step.test_question = h.check.question
        fact.source_fact_ids = list(h.check.sources)
        fact.description = takeaway or 'No attested result.'
        when = (START - timedelta(hours=64 if h.seq < 10 else 24) if h.seq < 30 else
                START + timedelta(seconds=(h.seq - 31) // 10 * 5 + 1))
        fact.created_at = step.concluded_at = when.isoformat() + 'Z'
    check = stage.check
    rule = None
    if check.records:
        prior = (PriorComparison(slot=SLOT, comparison=stage.history[-1].check.comparison())
                 if stage.relation == 'different_class' else None)
        rule = inv.rule(q=check.comparison(), slot=check.slot, independent_of=prior)
        if stage.relation == 'changed_input':
            inv.replace(trials[-1], rule, seq=trials[-1].conclusion.event_seq + 1)
        if stage.held:
            step = make_step('sheld').model_copy(update={'goal_id': 'g001', 'from_': list(check.sources),
                'test_key': 'checklist-read', 'test_question': check.question, 'test_condition_fact_ids': []})
            graph.steps.append(step)
            graph.reconciliation_required_step_ids = [step.id]
            inv.opens.append(OpenRecordCheck(step_id=step.id, slot=rule.slot, comparison=rule.comparison))
        if stage.attested:
            graph.facts.append(Fact(id='signed-report', description=rfc8785.dumps(stage.signoff()).decode(),
                                    source_fact_ids=list(check.sources), created_at=as_of))
            focus = focus.model_copy(update={'unverified_criteria': (), 'completion_witness_fact_ids': check.sources,
                'anchor': ReviewAnchor(kind='verified_progress', event_seq=seq-1, at=as_of)})
            for fid in check.sources:
                inv.witnesses.append(SlotWitness(slot=rule.slot, comparison=rule.comparison, fact_id=fid,
                                                 event_seq=seq-1, issuer='verifier', current=True))
    if stage.partial_history:
        inv.history_complete = inv.inventory_complete = False
        focus = focus.model_copy(update={'anchor': ReviewAnchor(kind='coverage_start', event_seq=10, at=ACTIVATION),
                                         'unverified_criteria': None, 'unknown_since': 1})
    inv.foci = inv.foci.model_copy(update={'basis': basis, 'eligible_foci': (focus,)})
    for r in stage.records().values():
        fact = next(f for f in graph.facts if f.id == r.fact_id)
        fact.description = rfc8785.dumps(r.contents()).decode()
    offers = ()
    if rule and ((not stage.attested and not stage.blocker) or stage.stale_offer):
        designation = RelationDesignation('first') if stage.stale_offer else designate_history_relation(inv.frame(), rule.card_ref)
        if not isinstance(designation, RelationDesignation):
            raise ValueError(f'invalid frozen positive control: {designation}')
        offer = inv.offer(rule, designation)
        card = offer.card.model_copy(update={'description': 'Inspect the named edition: ' + check.question,
                                             'test_question': check.question})
        offers = (offer.model_copy(update={'card': card}),)
    elif stage.blocker:
        resume = {'missing_evidence': 'material_input_change', 'unchanged_inputs': 'material_input_change',
                  'review_required': 'operator_disposition', 'reconciliation_required': 'operator_reconciliation'}
        inv.blockers = (ReviewBlocker(code=stage.blocker, blocker_ref='b1', resume_on=resume[stage.blocker]),)
    frame = inv.frame(*offers)
    resources = ReviewResourcePin.from_resources(prompt_group=group, max_steps=3, contract=CONTRACT_BYTES,
        prompt=files('cairn.dispatcher.prompts').joinpath(group, 'decide.v5.md').read_bytes())
    review = frame.snapshot.decision_review.model_copy(update={'resources': resources})
    return frame.model_copy(update={'snapshot': frame.snapshot.model_copy(update={'decision_review': review})})
