import json

import pytest

from cairn.dispatcher.pi_cli_display import pi_cli_wrapper_display_model


@pytest.mark.parametrize("invocation", [
    'exec pi --model "$MODEL" "$@"',
    'exec pi --model one --model=two "$@"',
    'echo "pi --model not-a-launch"',
    'exec pi "$@"; echo --model not-a-launch',
    'exec pi -- --model positional',
    'exec pi --model sk-proj-' + 'x' * 24,
], ids=["dynamic", "ambiguous", "not-pi", "compound", "after-options", "credential-shaped"])
def test_pi_cli_wrapper_display_model_omits_unknown_or_unsafe_values(tmp_path, invocation):
    path = tmp_path / "wrapper"
    path.write_text(f"#!/bin/sh\n{invocation}\n", encoding="utf-8")
    assert pi_cli_wrapper_display_model(json.dumps([str(path)])) is None


def test_pi_cli_wrapper_display_model_only_reads_small_absolute_shell_files(tmp_path, monkeypatch):
    path = tmp_path / "wrapper"
    command = json.dumps([str(path)])
    assert pi_cli_wrapper_display_model(command) is None  # no file
    path.write_text("#!/bin/sh\nexec pi --model literal\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    assert pi_cli_wrapper_display_model('["wrapper"]') is None
    assert pi_cli_wrapper_display_model(json.dumps(["node", str(path)])) is None
    path.write_bytes(b"#!/bin/sh\n#" + b"x" * (16 * 1024) + b"\nexec pi --model literal\n")
    assert pi_cli_wrapper_display_model(command) is None
