"""Refuse to start work on a host that another job has claimed.

A busy flag is a file whose presence means the host is reserved (for example
for a timed run of another project). Flags are named, one path per line, in
``~/.config/rbench/busy-flags`` and in ``RBENCH_BUSY_FLAGS`` (paths separated
by ``:``). While any of them exists, ``make test``, pytest in this repository
(tests/conftest.py) and ``scripts/capped.sh`` refuse to start, and a running
pytest stops before its next test.

A flag whose first line is ``holder: <name>`` does not stop a process whose
``RBENCH_FLAG_HOLDER`` is that name: the benchmark holds the flag for its own
timed run and still tests and builds under it.

``python -m rbench.harness.hostguard`` exits 1 with the reason when the host
is busy, 0 otherwise.
"""

from __future__ import annotations

import os
import sys

CONFIG = os.path.join("~", ".config", "rbench", "busy-flags")


def flags() -> list[str]:
    paths = [p for p in os.environ.get("RBENCH_BUSY_FLAGS", "").split(":") if p.strip()]
    config = os.path.expanduser(os.environ.get("RBENCH_BUSY_FLAGS_FILE", CONFIG))
    if os.path.exists(config):
        with open(config, encoding="utf-8") as fh:
            paths += [l.strip() for l in fh if l.strip() and not l.lstrip().startswith("#")]
    return [os.path.expanduser(p) for p in paths]


def holder(path: str) -> str | None:
    """The name on a flag's ``holder:`` line, or None."""
    try:
        with open(path, encoding="utf-8") as fh:
            first = fh.readline().strip()
    except OSError:
        return None
    return first.split(":", 1)[1].strip() or None if first.startswith("holder:") else None


def busy() -> str | None:
    """The reason the host is busy, or None."""
    me = os.environ.get("RBENCH_FLAG_HOLDER")
    present = [p for p in flags() if os.path.exists(p) and not (me and holder(p) == me)]
    if not present:
        return None
    return f"host busy: {', '.join(present)} exists; no tests or runs until it is gone"


def main() -> int:
    reason = busy()
    if reason:
        print(f"rbench: {reason}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
