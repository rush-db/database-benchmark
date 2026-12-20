"""Run disciplines against systems: start the stack, run each area for each
repetition with a fresh adapter, record JSONL, stop the stack."""

from __future__ import annotations

import importlib
import os
import subprocess
import threading
import time
from dataclasses import dataclass, field
from typing import Optional

from ..adapters.base import NotSupported, set_settle_limit
from ..datasets import data_dir
from ..disciplines.common import FLOOR_SERIES, SCALES, Ctx, client_floor
from . import env as envmod
from .results import Recorder, write_summary
from .systems import AREAS, System, container_ids, down, restack, restart, stack_dead, up

DISCIPLINE_MODULES = {
    "vector": "rbench.disciplines.vector",
    "filtering": "rbench.disciplines.filtering",
    "text": "rbench.disciplines.text",
    "hybrid": "rbench.disciplines.hybrid",
    "schema": "rbench.disciplines.schema",
    "write": "rbench.disciplines.write",
    "aggregations": "rbench.disciplines.aggregations",
    "traversals": "rbench.disciplines.traversals",
}


# A stack that is up but does not answer the adapter's no-op within HANG_S is
# hung (a container can be running and serve nothing); the repetition starts
# on a new, empty stack, as after a dead one. Outside every measured series.
HANG_S = float(os.environ.get("RBENCH_HANG_S", "60"))
# Wall-clock limit of one area repetition (0: none). Past it the run records
# the area as timed out, stops the system and exits, the only way to stop a call
# hung inside an embedded database; dev-run.sh then goes on with the next system.
# RBENCH_AREA_LIMITS names a file of per-system, per-area limits
# (`system<TAB>area<TAB>seconds`, scripts/gcp-budget.py --area-limits);
# RBENCH_AREA_MAX_S is the limit of an area the file does not list.
AREA_MAX_S = float(os.environ.get("RBENCH_AREA_MAX_S", "0"))


def area_limit(system: str, area: str) -> float:
    path = os.environ.get("RBENCH_AREA_LIMITS")
    if path:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                f = line.split()
                if len(f) == 3 and f[0] == system and f[1] == area:
                    return float(f[2])
    return AREA_MAX_S


def _evidence(system: "System") -> str:
    """What the stack was doing when the limit fired: `docker stats` of its containers."""
    if system.embedded:
        return "embedded (in-process)"
    try:
        ids = container_ids(system)
        r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} cpu {{.CPUPerc}} mem {{.MemUsage}}", *ids],
                           capture_output=True, text=True, timeout=30)
        return "; ".join(r.stdout.split("\n")).strip("; ") or r.stderr.strip()
    except Exception as e:  # noqa: BLE001 - evidence is best effort
        return f"no stats ({type(e).__name__}: {e})"


def answers(adapter, timeout: Optional[float] = None) -> bool:
    """Whether the adapter's no-op returns (or fails) within timeout. A system
    without a no-op route counts as answering."""
    done = threading.Event()

    def call() -> None:
        try:
            adapter.noop()
        except Exception:  # noqa: BLE001 - an error is an answer; only silence is a hang
            pass
        finally:
            done.set()

    threading.Thread(target=call, daemon=True).start()
    return done.wait(timeout or HANG_S)


# After an area times out on a container system, the stack is taken down so the
# hung call fails; the runner waits up to TIMEOUT_GRACE_S for it to return, then
# starts a new, empty stack for the next area. A second timeout, an embedded
# system (a call hung in-process cannot be interrupted) or a call that does not
# return stops the system: its later areas are recorded as not run.
TIMEOUT_GRACE_S = float(os.environ.get("RBENCH_TIMEOUT_GRACE_S", "120"))


class _Watchdog:
    def __init__(self, system: "System", rec: Recorder, area: str, limit: float, later: list[str], final: bool):
        self.system, self.rec, self.area, self.limit, self.later = system, rec, area, limit, later
        self.final = final or system.embedded
        self.fired = threading.Event()
        self.returned = threading.Event()
        self.lock = threading.Lock()  # an area that ends as the limit fires is either done or timed out, never both
        self.timer = threading.Timer(limit, self._fire)
        self.timer.daemon = True
        self.timer.start()

    def _stop_system(self) -> None:
        for a in self.later:
            self.rec.write("*", "not_run", force=True, area=a, rep=0, cause="timed out", reason=f"not run: the system was stopped after {self.area} timed out")
        self.rec.close()
        if not self.system.embedded:
            down(self.system)
        os._exit(5)

    def _fire(self) -> None:
        rec = self.rec
        with self.lock:
            if self.returned.is_set():
                return
            self.fired.set()
            last = rec.last_series or "none"
            rec.write("*", "timed_out", support="timed out", limit_s=round(self.limit, 3), last_series=last, evidence=_evidence(self.system))
            rec.error("*", TimeoutError(f"{self.area} ran past the area limit of {self.limit:.0f} s (last series recorded: {last})"))
            rec.write("*", "area_done", seconds=round(self.limit, 3), stopped_by_watchdog=True)
            rec.frozen = True  # what the cut-off area still writes is not a result
        if self.final:
            self._stop_system()
            return
        # First timeout on a container system: take the stack down so the hung
        # call fails, and give the run TIMEOUT_GRACE_S to come back.
        down(self.system)
        if not self.returned.wait(TIMEOUT_GRACE_S):
            rec.write("*", "error", force=True, error=f"the hung call did not return within {TIMEOUT_GRACE_S:.0f} s of the stack going down")
            self._stop_system()

    def done(self) -> None:
        with self.lock:
            self.timer.cancel()
            self.returned.set()


@dataclass
class RunOptions:
    scale: str = "smoke"
    reps: int = 1
    areas: Optional[list[str]] = None
    out_dir: str = ""
    keep_up: bool = False
    datasets: dict[str, str] = field(default_factory=dict)
    params: dict[str, object] = field(default_factory=dict)
    # area -> repetitions already recorded by an interrupted run; only systems
    # with fresh_stack_per_rep skip them, since their repetitions are independent
    skip_reps: dict[str, set[int]] = field(default_factory=dict)


def _restacker(system: System, ctx: Ctx):
    """ctx.restack: a new stack with a series' server settings; the sampled
    containers are the new ones from then on."""
    def f(server_env: dict[str, str]) -> float:
        s = restack(system, server_env)
        ctx.container_ids[:] = container_ids(system)
        return s
    return f


def run_system(system: System, opts: RunOptions) -> list[str]:
    """Returns the list of failed checks and errors (empty means all passed)."""
    in_scope = system.areas_at(opts.scale)
    areas = [a for a in (opts.areas or AREAS) if a in in_scope]
    skipped = [a for a in (opts.areas or AREAS) if a not in in_scope]
    # RBENCH_RESUME_REPS=all (dev-run.sh RESUME_REPS=1): every system keeps the
    # repetitions an interrupted run completed, not only fresh_stack_per_rep ones.
    keep_reps = bool(system.extra.get("fresh_stack_per_rep")) or os.environ.get("RBENCH_RESUME_REPS") == "all"
    run_id = os.path.basename(opts.out_dir.rstrip("/"))
    failures: list[str] = []
    params = {**SCALES[opts.scale], **opts.params}
    set_settle_limit(params["settle_s"])
    data_dir()  # create the shared data dir as this user before Docker bind-mounts it as root
    startup_s = up(system)
    try:
        envmod.write(os.path.join(opts.out_dir, f"env-{system.name}.json"), envmod.capture([system], opts.scale, {"startup_s": round(startup_s, 2)}))
        for area in skipped:
            rec = Recorder(os.path.join(opts.out_dir, f"{system.name}.jsonl"), run_id, system.name, area, 0, opts.scale)
            rec.write("*", "out_of_scope", support="out of scope", reason=system.out_of_scope_reason(area, opts.scale))
            rec.close()
        # RBENCH_FRESH_STACK=area starts every area after the first on a new,
        # empty stack (re-runs of systems that ran out of memory across areas).
        fresh_area = os.environ.get("RBENCH_FRESH_STACK") == "area"
        first = True
        timeouts = 0
        for area in areas:
            mod = importlib.import_module(DISCIPLINE_MODULES[area])
            timed_out = False
            for rep in range(1, opts.reps + 1):
                if timed_out:
                    break
                if rep in opts.skip_reps.get(area, ()) and keep_reps:
                    continue
                rec = Recorder(os.path.join(opts.out_dir, f"{system.name}.jsonl"), run_id, system.name, area, rep, opts.scale)
                dead = "" if first else stack_dead(system)
                if dead:
                    # A container that died (for example OOM-killed) in an earlier
                    # repetition does not end the system: record it and go on
                    # on a new, empty stack.
                    rec.error("*", RuntimeError(f"stack not running before this repetition ({dead}); restarted on a new, empty stack"))
                if not first and (dead or system.extra.get("fresh_stack_per_rep") or (fresh_area and rep == 1)):
                    # Systems that can only reset by deleting row by row start
                    # every repetition on a new, empty stack (see system.toml).
                    down(system)
                    up(system)
                first = False
                adapter = system.make_adapter()
                try:
                    adapter.connect()
                    if not system.embedded and not answers(adapter):
                        rec.error("*", RuntimeError(f"stack not answering a no-op within {HANG_S:.0f} s; restarted on a new, empty stack"))
                        adapter.close()
                        down(system)
                        up(system)
                        adapter = system.make_adapter()
                        adapter.connect()
                except Exception as e:  # noqa: BLE001 - recorded; the next repetition checks the stack again
                    rec.error("*", e)
                    rec.write("*", "area_done", seconds=0.0)
                    rec.close()
                    failures += rec.failures
                    continue
                ctx = Ctx(
                    adapter=adapter,
                    rec=rec,
                    scale=opts.scale,
                    params=params,
                    container_ids=container_ids(system),
                    make_adapter=system.make_adapter,
                    datasets=opts.datasets,
                    restart=lambda: restart(system),
                )
                if not system.embedded:
                    ctx.restack = _restacker(system, ctx)
                t0 = time.perf_counter()
                limit = area_limit(system.name, area)
                later = areas[areas.index(area) + 1 :]
                watchdog = _Watchdog(system, rec, area, limit, later, final=timeouts >= 1) if limit > 0 else None
                try:
                    try:
                        client_floor(ctx)
                    except Exception as e:  # noqa: BLE001 - the floor is context, never fatal
                        rec.error(FLOOR_SERIES, e)
                    mod.run(ctx)
                except NotSupported as e:  # the whole area has no route on this system
                    rec.not_supported("*", str(e))
                except Exception as e:  # noqa: BLE001 - a crashed area is recorded, the run continues
                    if not (watchdog and watchdog.fired.is_set()):  # after a timeout: the failure of the call the stop cut
                        rec.error("*", e)
                finally:
                    if watchdog:
                        watchdog.done()
                        timed_out = watchdog.fired.is_set()
                    if not timed_out:  # after a timeout the watchdog wrote area_done and took the stack down
                        rec.write("*", "area_done", seconds=round(time.perf_counter() - t0, 3))
                        try:
                            adapter.reset()
                        except Exception:  # noqa: BLE001
                            pass
                    adapter.close()
                    if timed_out and later:
                        timeouts += 1
                        rec.write("*", "note", force=True, note="the system was restarted on a new, empty stack for its next area")
                    rec.close()
                failures += rec.failures
                if timed_out and later:
                    down(system)
                    up(system)
    finally:
        if not opts.keep_up:
            down(system)
    write_summary(opts.out_dir)
    return failures
