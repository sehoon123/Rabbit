"""Regenerate the Node adapter start fixture from the Python registry authority."""

from __future__ import annotations

import json
from pathlib import Path

from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY


FIXTURE = Path(__file__).parent / "test" / "fixtures" / "start.json"
REGISTRY = Path(__file__).parent / "registry.json"


def build_fixture() -> dict[str, object]:
    return {
        "v": 1,
        "type": "start",
        "run_id": "fixture-run",
        "cwd": "/tmp/rabbit-fixture",
        "provider": "anthropic",
        "model": "fixture-model",
        "system_prompt": "Rabbit fixture system prompt.",
        "prompt": "Call the managed tools only.",
        "tools": list(DEFAULT_TOOL_REGISTRY.schemas()),
        "tool_registry_sha256": DEFAULT_TOOL_REGISTRY.sha256,
        "deadline_monotonic": 3_600.0,
    }


if __name__ == "__main__":
    registry = {"sha256": DEFAULT_TOOL_REGISTRY.sha256, "tools": list(DEFAULT_TOOL_REGISTRY.schemas())}
    REGISTRY.write_text(
        json.dumps(registry, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    FIXTURE.write_text(
        json.dumps(build_fixture(), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
