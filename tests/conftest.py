"""Unit tests refuse to start, and stop before the next test, while a busy flag
exists (rbench/harness/hostguard.py)."""

from __future__ import annotations

import pytest

from rbench.harness import hostguard


def _stop_if_busy() -> None:
    reason = hostguard.busy()
    if reason:
        pytest.exit(f"rbench: {reason}", returncode=3)


def pytest_configure(config):
    _stop_if_busy()


def pytest_runtest_setup(item):
    _stop_if_busy()
