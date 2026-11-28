from __future__ import annotations

import importlib.util
import json
from pathlib import Path

from cairn.dispatcher.tools.registry import DEFAULT_TOOL_REGISTRY


PI_SDK = Path(__file__).parents[2] / "pi-sdk"


def _generator_module():
    spec = importlib.util.spec_from_file_location(
        "rabbit_pi_sdk_fixture_generator", PI_SDK / "generate_start_fixture.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_node_registry_boundary_is_generated_from_python_authority() -> None:
    registry = json.loads((PI_SDK / "registry.json").read_text(encoding="utf-8"))
    assert registry == {
        "sha256": DEFAULT_TOOL_REGISTRY.sha256,
        "tools": list(DEFAULT_TOOL_REGISTRY.schemas()),
    }


def test_node_start_fixture_is_generated_from_python_authority() -> None:
    fixture = json.loads(
        (PI_SDK / "test" / "fixtures" / "start.json").read_text(encoding="utf-8")
    )
    assert fixture == _generator_module().build_fixture()
