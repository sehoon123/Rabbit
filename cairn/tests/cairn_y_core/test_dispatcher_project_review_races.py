"""Shared deterministic dispatcher fixtures.

The Step-journal review race tests were removed with claim-pending recovery;
Decision launch and scheduling-capacity contracts still use these inert helpers.
"""
from __future__ import annotations

from collections.abc import Callable

import pytest
import requests

from cairn.dispatcher.runtime.process import ProcessResult, ProcessStartRejected
from conftest import FakeContainerManager


@pytest.fixture(autouse=True)
def no_external_transport(monkeypatch):
    def unexpected_send(*_args, **_kwargs):
        pytest.fail("only the in-process ASGI transport may send requests")

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", unexpected_send)


def _poll(loop):
    summary, = loop.client.list_projects()
    loop._project_review.observe_summaries([summary])
    return summary


def _responses(transport, suffix):
    return [response for response in transport.requests if response.url.endswith(suffix)]


class InertProcess:
    def __init__(
        self,
        *,
        before_start: Callable[[], None] | None = None,
        while_running: Callable[[], ProcessResult] | None = None,
    ):
        self.before_start = before_start
        self.while_running = while_running
        self.at_boundary = self.launches = self.kill_requests = 0
        self.cancellations: list[str] = []

    def start(self, admission):
        self.at_boundary += 1
        if self.before_start is not None:
            self.before_start()
        if not admission():
            raise ProcessStartRejected("inert launch refused")
        self.launches += 1

    def communicate(self, timeout):
        if self.while_running is None:
            pytest.fail("unexpected inert launch")
        return self.while_running()

    def cancel(self, reason):
        self.cancellations.append(reason)

    def kill(self):
        self.kill_requests += 1


class InertProcessBackend(FakeContainerManager):
    def __init__(self, process):
        super().__init__()
        self.process = process

    def container_name(self, project_id):
        return project_id

    def build_exec_process(self, *_args, **_kwargs):
        return self.process
