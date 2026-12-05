#!/usr/bin/env python3
"""Record a system's run as stopped by its budget cap (METHOD §8a): every area
with fewer than REPS complete repetitions has its rows moved to
<system>.budget-stopped.jsonl (kept for inspection, never summarised) and gets
one `not_run` row, so the summary shows it as not run, with no place.
Usage: scripts/budget-stop.py OUT SYSTEM REPS SCALE CAP_S"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from rbench.harness.systems import load_system  # noqa: E402

out, name, reps, scale, cap = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], float(sys.argv[5])
path = os.path.join(out, f"{name}.jsonl")
lines = [json.loads(l) for l in open(path)] if os.path.exists(path) else []
done: dict[str, set[int]] = {}
for l in lines:
    if l["kind"] in ("area_done", "not_run", "out_of_scope"):
        done.setdefault(l["area"], set()).add(l.get("rep", 0))
areas = load_system(name).areas_at(scale)
stopped = [a for a in areas if len(done.get(a, set()) - {0}) < reps and not any(l["area"] == a and l["kind"] == "not_run" for l in lines)]
if stopped:
    with open(os.path.join(out, f"{name}.budget-stopped.jsonl"), "a") as fh:
        fh.writelines(json.dumps(l) + "\n" for l in lines if l["area"] in stopped)
    keep = [l for l in lines if l["area"] not in stopped]
    reason = f"not run: the system's wall-clock cap of {cap / 3600:.1f} h (METHOD §8a) was reached before this area had {reps} repetitions"
    keep += [{"run": os.path.basename(out.rstrip("/")), "system": name, "area": a, "rep": 0, "scale": scale, "series": "*",
              "kind": "not_run", "ts": time.time(), "reason": reason} for a in stopped]
    with open(path + ".tmp", "w") as fh:
        fh.writelines(json.dumps(l) + "\n" for l in keep)
    os.replace(path + ".tmp", path)
print(" ".join(stopped))
