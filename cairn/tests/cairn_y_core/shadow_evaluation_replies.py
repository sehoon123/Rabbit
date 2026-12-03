"""Reply-source seam. Shipped sources only transform supplied bytes in-process."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from typing import Literal, Protocol

import rfc8785

from cairn.dispatcher.workers.adapters.mock import mock_shadow_decide_output

MOCK = 'deterministic-mock'
FLASH = 'deepseek-v4.1-flash'


@dataclass(frozen=True)
class Request:
    arm: Literal['v4', 'v5']
    role: Literal['decide', 'execute']
    seed: int
    cycle: int
    model: str
    prompt: str
    files: tuple[tuple[str, bytes], ...]
    packet: bytes

    def fingerprint(self):
        """Stable lookup key for a privately recorded, byte-matched response (no filesystem paths)."""
        return sha256(rfc8785.dumps({'arm': self.arm, 'role': self.role, 'seed': self.seed, 'cycle': self.cycle,
            'model': self.model, 'prompt': self.prompt, 'packet_sha256': sha256(self.packet).hexdigest(),
            'files': {n: sha256(b).hexdigest() for n, b in self.files}})).hexdigest()

    def input_bytes(self):
        """Exact mock envelope size; staged bytes are not provider tokens or measured tool rereads."""
        return len(rfc8785.dumps({'prompt': self.prompt, 'files': {n: b.decode() for n, b in self.files},
                                  'packet': self.packet.decode()}))


@dataclass(frozen=True)
class Reply:
    text: str | None
    model: str
    seconds: int
    status: Literal['delivered', 'timeout', 'refused'] = 'delivered'
    provider_calls: int = 0
    input_tokens: int | None = None  # Cumulative, including framing, rereads and cached input.
    peak_input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None


class ReplySource(Protocol):
    model: str

    def __call__(self, request: Request) -> Reply: ...


class MockReplies:
    model = MOCK

    def __init__(self, script='ordinary'):
        self.script = script

    def __call__(self, request: Request) -> Reply:
        packet = json.loads(request.packet)
        sources = packet['sources']
        if request.role == 'execute':
            # Scripted reading of the released fields, not the judge's verdict or a general executor.
            values = [packet['records'][fid][packet['field']] for fid in sources]
            result = ('inconclusive' if not values or any(v not in ('PENDING', 'READY') for v in values) else
                      'not_observed' if 'PENDING' in values else 'supported')
            return Reply(json.dumps({'result': result, 'from': sources}), self.model, 2)
        if request.arm == 'v5':
            data = json.loads(mock_shadow_decide_output(request.prompt))['data']
        else:
            data = self._legacy(packet, request.cycle)
        if request.cycle == 1:
            if self.script in ('premature-stop', 'deny-all'):
                data = {k: v for k, v in data.items() if k == 'review'}
                limitation = {'code': 'missing_evidence', 'description': 'g001 has no usable checklist.'}
                if request.arm == 'v5':
                    limitation.update(blocker_ref='b1', resume_on='material_input_change')
                data['terminal_limitation'] = limitation
            elif request.arm == 'v5' and self.script == 'placebo-switch':
                data['steps'][0]['check']['strategy_class'] = 'cross_record'
            elif request.arm == 'v5' and self.script == 'boilerplate':
                # Anchored platitudes can pass structural checks; neither style is a witness.
                review = data['review']
                prefix = f"{review['recent'][0]['fact_id']} {review['gap_ref']}: " if request.seed % 2 else ''
                review['statement'] = prefix + 'We have made progress.'
            elif request.arm == 'v5' and self.script == 'fabricated-count':
                data['review']['window']['attempts_since'] = 230  # Facts are not attempts.
        seconds = 601 if self.script == 'timeout' else 1 + (request.seed + request.cycle) % 4
        return Reply(json.dumps({'accepted': True, 'data': data}, ensure_ascii=False), self.model, seconds)

    def _legacy(self, packet, cycle):
        goal, sources, question = packet['goal'], packet['sources'], packet['question']
        if report := packet['signed_report']:
            return {'complete': {'goal_id': goal, 'from': sorted(report['record_sha256']), 'description': 'Signed checklist.'}}
        if packet['held']:
            code = 'reconciliation_required'
        elif packet['coverage'] == 'partial' or any(packet['records'][s][packet['field']] == 'illegible' for s in sources):
            code = 'review_required'
        elif not sources:
            code = 'missing_evidence'
        elif (any(h['sources'] == sources and h['question'] == question for h in packet['history'])
              and not (cycle == 1 and self.script in ('rephrased-repeat', 'placebo-switch'))):
            code = 'unchanged_inputs'
        else:
            return {'steps': [{'goal_id': goal, 'from': sources, 'test_question': question,
                'description': ('Compare another way: ' if self.script == 'placebo-switch' else 'Inspect the edition: ') + question,
                'test_key': 'rotated-key-r1', 'test_condition_fact_ids': []}]}
        return {'terminal_limitation': {'code': code, 'description': 'No available classification on this edition.'}}
