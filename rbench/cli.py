"""rbench command line.

  rbench list                                  systems, images, areas
  rbench smoke [SYSTEM ...] [--prune-images]   smoke run (tiny data, outcome checks)
  rbench run SYSTEM [--area A ...] --scale full --reps 3
  rbench up SYSTEM | rbench down SYSTEM
  rbench lock [SYSTEM ...]                     pull images, record digests in systems/<name>/digests.lock
  rbench ops SYSTEM ... [--scale S]            startup, idle memory, kill -9 recovery
  rbench dx                                    developer-experience counts from the repository
  rbench report RESULTS_DIR [--html]           (re)write summary.json; --html also writes report.html from it
  rbench merge OUT SRC [SRC ...]               combine per-VM results run on identical hosts (refuses any mismatch)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import socket
import subprocess
import sys

from .harness import results
from .harness.runner import RunOptions, run_system
from .harness.systems import AREAS, ROOT, all_systems, down, load_system, remove_images, up


def _run_dir(scale: str) -> str:
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H%M%SZ")
    return os.path.join(ROOT, "results", f"{stamp}-{socket.gethostname()}-{scale}")


def cmd_list(_: argparse.Namespace) -> int:
    for s in all_systems():
        print(f"{s.name:16} {', '.join(s.images):60} areas: {', '.join(a for a in AREAS if a in s.areas)}")
    return 0


def cmd_smoke(args: argparse.Namespace) -> int:
    names = args.systems or [s.name for s in all_systems()]
    out = os.path.abspath(args.out or _run_dir("smoke"))
    os.makedirs(out, exist_ok=True)
    status: dict[str, str] = {}
    for name in names:
        system = load_system(name)
        print(f"== smoke {name}", flush=True)
        try:
            failures = run_system(system, RunOptions(scale="smoke", reps=1, areas=args.area, out_dir=out))
            status[name] = "ok" if not failures else f"{len(failures)} failed"
            for f in failures:
                print(f"   FAIL {f}", flush=True)
        except Exception as e:  # noqa: BLE001
            status[name] = f"error: {type(e).__name__}: {e}"[:400]
            print(f"   ERROR {status[name]}", flush=True)
            down(system)
        if args.prune_images:
            remove_images(system)
        print(f"   -> {status[name]}", flush=True)
    with open(os.path.join(out, "smoke-status.json"), "w") as fh:
        json.dump(status, fh, indent=2)
    print(json.dumps(status, indent=2))
    print(f"results: {out}")
    return 0 if all(v == "ok" for v in status.values()) else 1


# Settings a smoke on a nearly full dev disk may change, never a measured run
# (systems/<name>/compose.yml says where each applies).
SMOKE_ONLY_ENV = ("RUSHDB_DISK_SPACE_THRESHOLD_PERCENT",)


def cmd_run(args: argparse.Namespace) -> int:
    if args.scale == "full" and not args.i_know:
        print("Full runs are for the dedicated benchmark host (CHARTER §2). Pass --i-know to start one.", file=sys.stderr)
        return 2
    if args.scale != "smoke" and not args.allow_dirty:
        from .harness.env import dirty_paths, harness_commit

        dirty = dirty_paths()
        if dirty or harness_commit() == "uncommitted":
            print("A dev or full run must start from a committed harness (CHARTER §1); commit or stash first. "
                  "Uncommitted: " + (", ".join(dirty[:10]) or "no commit"), file=sys.stderr)
            return 2
    if args.scale != "smoke" and (smoke_only := [k for k in SMOKE_ONLY_ENV if k in os.environ]):
        print(f"{', '.join(smoke_only)}: smoke runs only; a dev or full run uses the vendor default", file=sys.stderr)
        return 2
    out = args.out or _run_dir(args.scale)
    datasets = dict(kv.split("=", 1) for kv in args.dataset or [])
    skip_reps: dict[str, set[int]] = {}
    for spec in args.skip_rep or []:
        area, rep = spec.split(":", 1)
        skip_reps.setdefault(area, set()).add(int(rep))
    failures = []
    for name in args.systems:
        failures += run_system(load_system(name), RunOptions(scale=args.scale, reps=args.reps, areas=args.area, out_dir=out, datasets=datasets, skip_reps=skip_reps))
    for f in failures:
        print(f"FAIL {f}")
    print(f"results: {out}")
    return 0 if not failures else 1


def cmd_up(args: argparse.Namespace) -> int:
    print(f"ready in {up(load_system(args.system)):.1f}s")
    return 0


def cmd_down(args: argparse.Namespace) -> int:
    down(load_system(args.system))
    return 0


def cmd_lock(args: argparse.Namespace) -> int:
    # A system that fails (an image that will not pull) keeps its old lock and
    # is reported; the others are still locked.
    failed = []
    for s in [load_system(n) for n in args.systems] if args.systems else all_systems():
        try:
            lines = []
            for img in s.images:
                if not s.prerelease:  # a local release candidate is not on a registry
                    subprocess.run(["docker", "pull", "-q", img], check=True, capture_output=True, text=True)
                d = subprocess.run(["docker", "image", "inspect", img, "--format", "{{index .RepoDigests 0}}"], capture_output=True, text=True, check=True).stdout.strip()
                lines.append(f"{img} {d}")
            if s.binary:
                from .harness.systems import fetch_binary

                fetch_binary(s)
        except (subprocess.CalledProcessError, OSError) as e:
            detail = (getattr(e, "stderr", None) or str(e)).strip().splitlines()
            failed.append(s.name)
            print(f"{s.name}: not locked ({detail[-1] if detail else e})", file=sys.stderr)
            continue
        with open(os.path.join(s.dir, "digests.lock"), "w") as fh:
            fh.write("\n".join(lines) + "\n")
        if not s.prerelease and not s.embedded:
            from .harness.systems import locked_digests, pin_compose

            pin_compose(s, locked_digests(s))
        print(f"{s.name}: locked {len(lines)} image(s)" + (", binary checked against its sha256" if s.binary else ""))
    if failed:
        print(f"not locked: {', '.join(failed)}", file=sys.stderr)
    return 1 if failed else 0


def cmd_ops(args: argparse.Namespace) -> int:
    """Operational demand, with the same provenance as every area: an
    env-<system>.json per system (scale, limits, method version, pins) and a
    summary.json that `rbench verify` checks."""
    from .adapters.base import set_settle_limit
    from .disciplines.common import SCALES
    from .harness import env as envmod
    from .harness.ops import operational

    out = os.path.abspath(args.out or _run_dir("ops"))
    os.makedirs(out, exist_ok=True)
    set_settle_limit(SCALES[args.scale]["settle_s"])
    rows = []
    for name in args.systems:
        system = load_system(name)
        r = operational(system)
        envmod.write(os.path.join(out, f"env-{name}.json"), envmod.capture([system], args.scale, {"startup_s": r.get("startup_s")}))
        print(json.dumps(r), flush=True)
        rows.append(r)
    with open(os.path.join(out, "ops.json"), "w") as fh:
        json.dump(rows, fh, indent=2)
    print(results.write_summary(out))
    return 0


def cmd_dx(_: argparse.Namespace) -> int:
    from .harness.ops import dx_counts

    for s in all_systems():
        print(json.dumps(dx_counts(s)))
    return 0


def cmd_report(args: argparse.Namespace) -> int:
    print(results.write_summary(args.results_dir))
    if args.html:
        from .harness.html import Refused, write_html

        try:
            print(write_html(args.results_dir))
        except Refused as e:
            print(f"no report.html: {e}", file=sys.stderr)
            return 1
    return 0


def cmd_merge(args: argparse.Namespace) -> int:
    from .harness.merge import merge

    try:
        print(merge(args.out, args.sources))
    except ValueError as e:
        print(e, file=sys.stderr)
        return 1
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    from .harness.verify import verify

    problems = verify(args.results_dir)
    for p in problems:
        print(f"FAIL {p}", file=sys.stderr)
    if not problems:
        print(f"ok: {args.results_dir} verifies (summary recomputed, pins match this tree)")
    return 1 if problems else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="rbench")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list").set_defaults(fn=cmd_list)
    s = sub.add_parser("smoke")
    s.add_argument("systems", nargs="*")
    s.add_argument("--area", action="append", choices=AREAS)
    s.add_argument("--out")
    s.add_argument("--prune-images", action="store_true", help="remove each system's images after its smoke run (saves disk)")
    s.set_defaults(fn=cmd_smoke)
    r = sub.add_parser("run")
    r.add_argument("systems", nargs="+")
    r.add_argument("--area", action="append", choices=AREAS)
    r.add_argument("--scale", default="smoke", choices=["smoke", "dev", "full"])
    r.add_argument("--reps", type=int, default=3)
    r.add_argument("--dataset", action="append", help="kind=name, e.g. vectors=dbpedia-openai-100k")
    r.add_argument("--skip-rep", action="append", help="area:rep already recorded (fresh_stack_per_rep systems only), e.g. vector:1")
    r.add_argument("--out")
    r.add_argument("--i-know", action="store_true")
    r.add_argument("--allow-dirty", action="store_true", help="run from an uncommitted harness (the run is marked harness_dirty and never published)")
    r.set_defaults(fn=cmd_run)
    for name, fn in (("up", cmd_up), ("down", cmd_down)):
        x = sub.add_parser(name)
        x.add_argument("system")
        x.set_defaults(fn=fn)
    l = sub.add_parser("lock")
    l.add_argument("systems", nargs="*")
    l.set_defaults(fn=cmd_lock)
    o = sub.add_parser("ops", help="startup, idle memory, kill -9 recovery")
    o.add_argument("systems", nargs="+")
    o.add_argument("--out")
    o.add_argument("--scale", default="dev", choices=["smoke", "dev", "full"], help="sets the settle limit and the provenance scale (default dev)")
    o.set_defaults(fn=cmd_ops)
    sub.add_parser("dx", help="developer-experience counts from the repository").set_defaults(fn=cmd_dx)
    rp = sub.add_parser("report")
    rp.add_argument("results_dir")
    rp.add_argument("--html", action="store_true", help="also write RESULTS_DIR/report.html (self-contained, from summary.json; smoke runs refused)")
    rp.set_defaults(fn=cmd_report)
    mg = sub.add_parser("merge", help="combine per-host results (one system per identical VM) into one run")
    mg.add_argument("out")
    mg.add_argument("sources", nargs="+")
    mg.set_defaults(fn=cmd_merge)
    vf = sub.add_parser("verify", help="recompute summary.json from the JSONL and check every pin and digest (no Docker)")
    vf.add_argument("results_dir")
    vf.set_defaults(fn=cmd_verify)
    args = p.parse_args(argv)
    embedded = _embedded(args)
    if embedded and os.environ.get("RBENCH_EMBEDDED_SCOPE") != "1":
        return _embedded_scope(argv if argv is not None else sys.argv[1:])
    _pin_loadgen(embedded)
    return args.fn(args)


def _cpus(spec: str) -> set[int]:
    cpus: set[int] = set()
    for part in spec.split(","):
        lo, _, hi = part.partition("-")
        cpus.update(range(int(lo), int(hi or lo) + 1))
    return cpus


def _embedded(args: argparse.Namespace) -> bool:
    """Whether the command runs an embedded (in-process) system."""
    if args.cmd not in ("run", "smoke", "up"):
        return False
    names = getattr(args, "systems", None) or ([args.system] if getattr(args, "system", None) else [s.name for s in all_systems()])
    return any(load_system(n).embedded for n in names)


def _embedded_scope(argv: list[str]) -> int:
    """An embedded database runs inside the harness process, so the process
    takes the database's place under the same limits (CHARTER §2): a systemd
    scope with MemoryMax = DB_MEM plus the load generator's allowance
    (RBENCH_EMBEDDED_HARNESS_MEM, default 4g), no swap, and the database's
    cores plus the load generator's (cli._pin_loadgen)."""
    mem = os.environ.get("DB_MEM", "32g").upper()
    extra = os.environ.get("RBENCH_EMBEDDED_HARNESS_MEM", "4g").upper()
    to_bytes = lambda v: int(float(v[:-1]) * {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30}[v[-1]]) if v[-1] in "KMG" else int(v)
    cpus = ",".join(x for x in (os.environ.get("DB_CPUSET", "0-7"), os.environ.get("LOADGEN_CPUSET")) if x)
    cmd = ["systemd-run", "--user", "--scope", "--quiet", "-p", f"MemoryMax={to_bytes(mem) + to_bytes(extra)}", "-p", "MemorySwapMax=0",
           "-p", f"AllowedCPUs={cpus}", sys.executable, "-m", "rbench.cli", *argv]
    os.environ["RBENCH_EMBEDDED_SCOPE"] = "1"  # systemd-run --scope keeps the caller's environment
    return subprocess.call(cmd)


def _pin_loadgen(embedded: bool = False) -> None:
    """Keep the harness (the load generator) off the database's cores (CHARTER §2).
    With an embedded system the database is in this process: it gets the
    database's cores as well as the load generator's."""
    spec = os.environ.get("LOADGEN_CPUSET")
    if not spec:
        return
    cpus = _cpus(spec)
    if embedded:
        cpus |= _cpus(os.environ.get("DB_CPUSET", "0-7"))
    os.sched_setaffinity(0, cpus)


if __name__ == "__main__":
    sys.exit(main())
