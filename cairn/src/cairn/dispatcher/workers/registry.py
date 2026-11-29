from __future__ import annotations

from cairn.dispatcher.workers.adapters import ClaudeCodeDriver, CodexDriver, MockDriver, PiDriver
from cairn.dispatcher.workers.base import WorkerDriver


_CONTAINER_CLAUDE = ClaudeCodeDriver()
_LOCAL_CLAUDE = ClaudeCodeDriver(local=True)
_MOCK = MockDriver()

DRIVERS: dict[str, WorkerDriver] = {
    "claudecode": _CONTAINER_CLAUDE,
    "codex": CodexDriver(),
    "pi": PiDriver(),
    "mock": _MOCK,
}

# Local variants invoke the host CLIs in their native configuration (no cairn provider
# injection). Mock builds an identical command in both modes, so it is shared.
LOCAL_DRIVERS: dict[str, WorkerDriver] = {
    "claudecode": _LOCAL_CLAUDE,
    "codex": CodexDriver(local=True),
    "pi": PiDriver(local=True),
    "mock": _MOCK,
}


def get_driver(name: str, execution: str = "container") -> WorkerDriver:
    drivers = LOCAL_DRIVERS if execution == "local" else DRIVERS
    return drivers[name]
