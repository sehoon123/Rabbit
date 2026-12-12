from __future__ import annotations

from cairn.dispatcher.workers.adapters import MockDriver, PiDriver
from cairn.dispatcher.workers.base import WorkerDriver


def get_driver(name: str, execution: str = "container") -> WorkerDriver:
    if name == "pi":
        return PiDriver(local=execution == "local")
    if name == "mock":
        return MockDriver(local=execution == "local")
    raise KeyError(f"unsupported worker type: {name}")
