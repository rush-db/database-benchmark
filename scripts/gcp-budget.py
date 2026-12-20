#!/usr/bin/env python3
"""Budget guard for a full-scale run (METHOD §8a): each system's projected
full-scale hours, its wall-clock cap, and the run's VM-hours and cost, printed
before any VM is created. Writes the caps for scripts/gcp-launch.sh.

  scripts/gcp-budget.py DEV_RESULTS_DIR [DEV_RESULTS_DIR ...] [--caps caps.tsv]

Projection: the dev-scale time of each area (area_done seconds of three
repetitions, from their mean; a later directory overrides an earlier one per
system and area)
times the area's scale factor below, times PHASES_FACTOR for the cold and
defaults phases, plus SETUP_H per VM (image pulls, dataset download and
cuts). The factors are rough (dev → full is 10× the rows, 10× the vectors at
SF10 → SF100 and the same text set); the first full-scale smoke checks them.
The cap is the projection times MARGIN; a system without dev timings gets
DEFAULT_CAP_H and is flagged. The run's budget (BUDGET, --budget) must hold
the expected cost at the chosen provisioning and disk, or the exit code is 3
and gcp-launch.sh creates nothing; past it during the run, scripts/gcp-watch.sh
stops every VM (each records its unfinished areas as not run). Prices are the us-central1 on-demand list prices
read on 2026-12-02 (check before a run: cloud.google.com/compute/vm-instance-pricing,
cloud.google.com/compute/disks-image-pricing); override with --vm-hour / --disk-gb-month.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from rbench.harness.systems import all_systems  # noqa: E402

FACTORS = {"vector": 6, "filtering": 6, "text": 1, "hybrid": 1, "schema": 10, "write": 3, "aggregations": 10, "traversals": 10}
PHASES_FACTOR = 1.25  # cold (first ANN series again) and defaults (vector, filtering, text)
SETUP_H = 2.0
MARGIN = 1.5
DEFAULT_CAP_H = 72.0
BUDGET = 900.0  # USD for the whole run
VM_HOUR = 0.7769  # n2-standard-16, us-central1, on-demand
SPOT_HOUR = 0.466  # n2-standard-16, us-central1, spot (2026-12-02; spot prices move, check before a run)
# Spot preemption model (an assumption, not a measurement): PREEMPT_PER_DAY
# preemptions per VM-day; each one costs half an average repetition (the
# repetition in progress is re-run; completed ones are kept) plus RESTART_H to
# boot, restart the stack and reload the area's data.
PREEMPT_PER_DAY = 1.0
RESTART_H = 0.5
SPOT_UNDER_H = 24.0

# Disk per VM. Need at full scale: BASE_GB (OS, images, the 1M dbpedia shards
# and cut, the SF100 archive and its extract, about 4x the archive as SF10 is)
# plus the system's own data at its peak; STORE_GB is an estimate until the
# full-scale smoke measures it (Docker volumes after the largest area).
BASE_GB = 180
STORE_GB = {"default": 80, "milvus": 150, "elasticsearch": 150, "clickhouse": 120, "mongodb": 150, "neo4j": 150,
            "weaviate": 150, "paradedb": 120, "pgvector": 120, "serenedb": 120, "surrealdb": 150, "helixdb": 150, "rushdb": 120}
# us-central1 list prices per GB-month (2026-12-02; check before a run). IOPS
# of pd-ssd (30/GB) and pd-balanced (6/GB, +3,000) scale with size, so VMs
# with different sizes are not identical hosts: those disks take one size for
# every VM. Local SSD has a fixed performance per 375 GB device; its data is
# lost when the VM stops (a preempted repetition reloads; datasets and results
# then live on the boot disk, BOOT_LOCAL_GB of pd-balanced).
DISKS = {
    "pd-ssd-1tb": {"gb_month": 0.17, "size": lambda need: 1000, "note": "current; 30,000 IOPS"},
    "pd-ssd-500gb": {"gb_month": 0.17, "size": lambda need: 500, "note": "15,000 IOPS; fits only if every system needs <= 500 GB"},
    "pd-balanced": {"gb_month": 0.10, "size": lambda need: 500, "note": "one size (500 GB) for every VM, 6,000 IOPS: slower writes and loads"},
    "local-nvme-2x375": {"gb_month": 0.08, "size": lambda need: 750, "note": "fixed NVMe performance; lost on preemption or stop", "boot_extra_gb": 250},
}
DISK_GB_MONTH = 0.17  # pd-ssd
DISK_GB = 1000
BOOT_GB_MONTH, BOOT_GB = 0.04, 50  # pd-balanced boot disk
HOURS_PER_MONTH = 730


REPS = 3

# Area limits (scripts/gcp-budget.py --area-limits; the runner reads them from
# RBENCH_AREA_LIMITS): one repetition of an area may take AREA_LIMIT_MULT times
# its projected time plus AREA_LIMIT_PAD_S, at least AREA_LIMIT_MIN_S; past it
# the area is recorded as timed out and the system is stopped, so a hang costs
# minutes, not VM hours up to the cap. An area without a dev timing gets
# DEFAULT_AREA_LIMIT_S.
AREA_LIMIT_MULT = 3.0
AREA_LIMIT_PAD_S = 600
AREA_LIMIT_MIN_S = 600
DEFAULT_AREA_LIMIT_S = 6 * 3600


def area_limits(systems, dev: dict[str, dict[str, float]], scale: str) -> list[tuple[str, str, int, bool]]:
    """(system, area, limit s, from a dev timing) for every area of every system at scale."""
    out = []
    for s in systems:
        timed = dev.get(s.name, {})
        for x in s.areas_at(scale):
            if x in timed:
                rep_s = timed[x] / REPS * (FACTORS[x] if scale == "full" else 1)
                out.append((s.name, x, int(max(AREA_LIMIT_MIN_S, AREA_LIMIT_MULT * rep_s + AREA_LIMIT_PAD_S)), True))
            else:
                out.append((s.name, x, DEFAULT_AREA_LIMIT_S, False))
    return out


def dev_hours(dirs: list[str]) -> dict[str, dict[str, float]]:
    """system -> area -> dev seconds of REPS repetitions (the mean repetition
    times REPS, so a one-repetition sizing run counts as a full one)."""
    out: dict[str, dict[str, float]] = {}
    for d in dirs:
        for name in sorted(os.listdir(d)):
            if not name.endswith(".jsonl") or "." in name[:-6]:
                continue  # skips set-aside files such as x.contended-*.jsonl
            per: dict[str, list[float]] = {}
            for line in open(os.path.join(d, name)):
                r = json.loads(line)
                if r["kind"] == "area_done" and r.get("rep", 0) >= 1:
                    per.setdefault(r["area"], []).append(float(r.get("seconds", 0.0)))
            out.setdefault(name[:-6], {}).update({a: sum(v) / len(v) * REPS for a, v in per.items()})
    return out


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("dev_dirs", nargs="+")
    p.add_argument("--caps", default="", help="write system<TAB>main cap s<TAB>total cap s for gcp-launch.sh")
    p.add_argument("--area-limits", default="", help="write system<TAB>area<TAB>limit s of one area repetition (RBENCH_AREA_LIMITS)")
    p.add_argument("--limits-scale", default="full", choices=["full", "dev"], help="scale the area limits are for (default full)")
    p.add_argument("--vm-hour", type=float, default=VM_HOUR)
    p.add_argument("--spot-hour", type=float, default=SPOT_HOUR)
    p.add_argument("--preempt-per-day", type=float, default=PREEMPT_PER_DAY)
    p.add_argument("--disk-gb-month", type=float, default=DISK_GB_MONTH)
    p.add_argument("--budget", type=float, default=BUDGET, help=f"USD the run must stay within (default {BUDGET:.0f})")
    p.add_argument("--provisioning", default="on-demand", choices=["on-demand", "spot"], help="provisioning of every VM, for the budget check")
    p.add_argument("--disk", default="pd-ssd-1tb", choices=sorted(DISKS), help="disk option for the main estimate")
    p.add_argument("--only", default="", help="space-separated systems (default every published system)")
    p.add_argument("--timing-from", action="append", default=[], metavar="SYSTEM=OTHER",
                   help="size SYSTEM by OTHER's dev timings where OTHER has them (e.g. a newer build of the same system, when the run takes that release)")
    a = p.parse_args()
    dev = dev_hours(a.dev_dirs)
    for pair in a.timing_from:
        name, other = pair.split("=", 1)
        dev.setdefault(name, {}).update(dev.get(other, {}))
    # A prerelease (an unpublished local build) never runs on a VM.
    systems = [s for s in all_systems() if (s.name in a.only.split() if a.only else not s.prerelease)]
    def disk_rate(option: str, need_gb: float) -> float:
        d = DISKS[option]
        gb = d["size"](need_gb)
        price = a.disk_gb_month if option.startswith("pd-ssd") else d["gb_month"]
        return (price * gb + BOOT_GB_MONTH * (BOOT_GB + d.get("boot_extra_gb", 0))) / HOURS_PER_MONTH

    need = {s.name: BASE_GB + STORE_GB.get(s.name, STORE_GB["default"]) for s in systems}
    disk_hour = disk_rate(a.disk, max(need.values()))
    rows, caps = [], []
    for s in systems:
        areas = s.areas_at("full")
        timed = dev.get(s.name, {})
        missing = [x for x in areas if x not in timed]
        main_h = sum(timed.get(x, 0.0) * FACTORS[x] for x in areas) / 3600
        if missing and len(missing) == len(areas):
            proj, cap, note = None, DEFAULT_CAP_H, "no dev timing: default cap"
        else:
            proj = main_h * PHASES_FACTOR + SETUP_H
            cap = proj * MARGIN
            note = f"no dev timing for {', '.join(missing)}" if missing else ""
        # Spot: the same hours plus what preemptions cost (half an average
        # repetition, 3 per area, and a restart each).
        hours = proj if proj is not None else cap
        rep_h = hours / max(1, 3 * len(areas))
        spot_h = hours + a.preempt_per_day * hours / 24 * (rep_h / 2 + RESTART_H)
        rows.append((s.name, sum(timed.values()) / 3600, proj, cap, cap * (a.vm_hour + disk_hour), note, hours, spot_h))
        main_cap = cap / PHASES_FACTOR if proj is not None else cap * 0.8
        caps.append(f"{s.name}\t{int(main_cap * 3600)}\t{int(cap * 3600)}\t{'' if proj is None else round(proj, 1)}")
    print(f"{'system':14} {'dev h':>7} {'full h':>8} {'cap h':>7} {'cap USD':>8}  note")
    for name, d, proj, cap, usd, note, _, _ in rows:
        print(f"{name:14} {d:7.1f} {('%8.1f' % proj) if proj is not None else '       ?'} {cap:7.1f} {usd:8.0f}  {note}")
    exp = sum((r[2] if r[2] is not None else r[3]) for r in rows)
    worst = sum(r[3] for r in rows)
    rate = a.vm_hour + disk_hour
    print(f"\n{len(rows)} VMs (n2-standard-16, us-central1), ${rate:.3f} per VM-hour (VM ${a.vm_hour:.4f} + disks ${disk_hour:.3f})")
    print(f"expected: {exp:.0f} VM-hours, ${exp * rate:.0f}; worst case (every system at its cap): {worst:.0f} VM-hours, ${worst * rate:.0f}")
    spot_rate = a.spot_hour + disk_hour
    on_demand = sum(r[6] for r in rows) * rate
    all_spot = sum(r[7] for r in rows) * spot_rate
    mixed = sum((r[7] * spot_rate) if r[6] < SPOT_UNDER_H else (r[6] * rate) for r in rows)
    print(f"expected cost by provisioning (spot ${a.spot_hour:.3f}/h + disks; {a.preempt_per_day:g} preemption per VM-day assumed):")
    print(f"  all on-demand:                                   ${on_demand:.0f}")
    print(f"  all spot:                                        ${all_spot:.0f}")
    print(f"  spot under {SPOT_UNDER_H:.0f} h projected, on-demand for the rest: ${mixed:.0f}")
    print(f"\ndisk per VM: need about {BASE_GB} GB base + store (estimate) = {min(need.values())}-{max(need.values())} GB; expected cost by disk option:")
    hours = {r[0]: r[6] for r in rows}
    spot_hours = {r[0]: r[7] for r in rows}
    for opt, d in DISKS.items():
        fits = all(d["size"](n) >= n for n in need.values())
        od = sum(h * (a.vm_hour + disk_rate(opt, need[n])) for n, h in hours.items())
        sp = sum(h * (a.spot_hour + disk_rate(opt, need[n])) for n, h in spot_hours.items())
        print(f"  {opt:17} ${disk_rate(opt, max(need.values())):.3f}/h per VM  on-demand ${od:5.0f}  spot ${sp:5.0f}  {'' if fits else 'TOO SMALL for some systems; '}{d['note']}")
    # The check, at the chosen provisioning and disk. A cap counts running
    # time only, so a spot VM's worst case is its cap at the spot price.
    chosen = spot_rate if a.provisioning == "spot" else rate
    expected = all_spot if a.provisioning == "spot" else on_demand
    print(f"wall time: the longest cap, {max(r[3] for r in rows):.0f} h")
    print(f"budget ${a.budget:.0f} ({a.provisioning}, {a.disk}): expected ${expected:.0f}, worst case ${worst * chosen:.0f} "
          f"(${chosen:.3f} per VM-hour) -> " + ("worst case fits" if worst * chosen <= a.budget else
          "expected fits; past the budget gcp-watch.sh stops every VM" if expected <= a.budget else "EXPECTED COST EXCEEDS THE BUDGET"))
    print(f"rates for scripts/gcp-watch.sh: VM_HOUR={chosen - disk_hour:.4f} DISK_HOUR={disk_hour:.4f} BUDGET={a.budget:.0f}")
    if a.caps:
        with open(a.caps, "w") as fh:
            fh.write("\n".join(caps) + "\n")
        print(f"caps written to {a.caps}")
    if a.area_limits:
        lim = area_limits(systems, dev, a.limits_scale)
        with open(a.area_limits, "w") as fh:
            fh.write("".join(f"{n}\t{x}\t{sec}\n" for n, x, sec, _ in lim))
        untimed = [f"{n}/{x}" for n, x, _, t in lim if not t]
        print(f"area limits ({a.limits_scale} scale, {AREA_LIMIT_MULT:g}x projected repetition + {AREA_LIMIT_PAD_S} s, at least {AREA_LIMIT_MIN_S} s) "
              f"written to {a.area_limits}" + (f"; {DEFAULT_AREA_LIMIT_S // 3600} h default for {len(untimed)} untimed: {' '.join(untimed)}" if untimed else ""))
    return 0 if expected <= a.budget else 3


if __name__ == "__main__":
    sys.exit(main())
