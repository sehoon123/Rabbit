"""Test configuration with automatic cleanup of temporary artifacts.

Every test session uses a fixed basetemp under /tmp and removes it
when the session ends, so repeated runs never accumulate disk usage.
"""
from __future__ import annotations

import atexit
import shutil
import tempfile
from pathlib import Path

TEST_INTERNAL_TOKEN = "cairn-core-test-token"

# Single fixed location for all test artifacts in this session.
_BASETEMP = Path(tempfile.gettempdir()) / "cairn-pytest"


def _cleanup() -> None:
    shutil.rmtree(_BASETEMP, ignore_errors=True)


atexit.register(_cleanup)


def pytest_configure(config):
    # Route pytest's basetemp and tmp_path factories through our
    # cleaned directory so nothing leaks outside it.
    if not config.option.basetemp:
        _BASETEMP.mkdir(parents=True, exist_ok=True)
        config.option.basetemp = str(_BASETEMP)


def configure_authenticated_test_client(monkeypatch):
    monkeypatch.setenv("CAIRN_INTERNAL_TOKEN", TEST_INTERNAL_TOKEN)
    return {"X-Cairn-Internal-Token": TEST_INTERNAL_TOKEN}
