"""Schema area, series 2-6 (spec.md): schema enforcement, clean schema
description, changing a populated schema, describe at scale and the index
lifecycle. Series 1 (drift tolerance) is in schema.py. Every series is placed
on its own; there is no blended schema score (METHOD.md §6).

The scoring functions at the top are pure, so they are unit-tested without a
server."""

from __future__ import annotations

import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from ..adapters.base import ENFORCE_RULES, Adapter, NotSupported, Rejected, SchemaFacts, Support
from ..datasets import schemas
from ..metrics import latency_summary
from .common import REQUEST_TIMEOUT_S, Ctx, guarded, settle_limit, timed

PROBE_INTERVAL_S = 0.05
CHECK_SAMPLE = 1_000  # records read back after a change (correctness check)


# --- scoring (pure) --------------------------------------------------------------

def fact_scores(truth: set[tuple], got: set[tuple]) -> dict[str, float]:
    """Precision, recall and F1 over all facts, and F1 per fact kind."""
    tp = len(truth & got)
    p = tp / len(got) if got else 0.0
    r = tp / len(truth) if truth else 1.0
    out = {"fact_precision": round(p, 4), "fact_recall": round(r, 4), "fact_f1": round(2 * p * r / (p + r), 4) if p + r else 0.0}
    for kind in sorted({f[0] for f in truth}):
        t = {f for f in truth if f[0] == kind}
        g = {f for f in got if f[0] == kind}
        k_tp = len(t & g)
        kp = k_tp / len(g) if g else 0.0
        kr = k_tp / len(t) if t else 1.0
        out[f"f1_{kind}"] = round(2 * kp * kr / (kp + kr), 4) if kp + kr else 0.0
    return out


def enforcement_outcome(valid_accepted: int, valid_total: int, bad_rejected: int, bad_total: int) -> tuple[bool, str]:
    """The oracle for series 2: every valid write accepted, every violating one rejected."""
    ok = valid_accepted == valid_total and bad_rejected == bad_total
    return ok, f"valid accepted {valid_accepted}/{valid_total}, violating rejected {bad_rejected}/{bad_total}"


@dataclass
class ProbeLog:
    """Point reads and writes on a second connection while a change or an
    index build runs (series 4 and 6)."""

    samples: list[tuple[str, bool, float]] = field(default_factory=list)  # (kind, ok, ms)

    def availability(self) -> float:
        return sum(ok for _, ok, _ in self.samples) / len(self.samples) if self.samples else 1.0

    def metrics(self) -> dict[str, Any]:
        lat = [ms for _, ok, ms in self.samples if ok]
        out: dict[str, Any] = {"availability": round(self.availability(), 4), "probes": len(self.samples),
                               "longest_probe_ms": round(max((ms for _, _, ms in self.samples), default=0.0), 3)}
        for kind in ("read", "write"):
            ks = [s for s in self.samples if s[0] == kind]
            if ks:
                out[f"{kind}_availability"] = round(sum(ok for _, ok, _ in ks) / len(ks), 4)
        if lat:
            out["probe_p99_ms"] = latency_summary(lat)["p99_ms"]
        return out


def sampled_miss(truth: dict[str, dict[str, set[str]]], got: dict[str, dict[str, set[str]]]) -> dict[str, float]:
    """Describe at scale: field recall and type accuracy over every label."""
    want = {(l, f) for l, fs in truth.items() for f in fs}
    have = {(l, f) for l, fs in got.items() for f in fs}
    hits = want & have
    typed = sum(1 for l, f in hits if truth[l][f] <= got[l][f])
    return {"field_recall": round(len(hits) / len(want), 4) if want else 1.0,
            "type_accuracy": round(typed / len(want), 4) if want else 1.0,
            "labels_reported": len(got), "fields_missed": len(want - have)}


# --- probes -----------------------------------------------------------------------

class Prober:
    """Every PROBE_INTERVAL_S, one point read and one insert on a separate
    connection. A probe fails when it raises or takes longer than the request
    timeout. The keys of every attempted insert are kept (`written`), so the
    series can remove them afterwards (remove_probe_rows)."""

    def __init__(self, make_adapter: Callable[[], Adapter], entity: str, keys: list[Any], new_row: Callable[[int], dict], start: int = 0):
        self.make_adapter, self.entity, self.keys, self.new_row, self.start = make_adapter, entity, keys, new_row, start
        self.log = ProbeLog()
        self.written: list[Any] = []
        self._stop = threading.Event()
        self._t: Optional[threading.Thread] = None

    def __enter__(self) -> "Prober":
        self.a = self.make_adapter()
        self.a.connect()
        self._t = threading.Thread(target=self._run, daemon=True)
        self._t.start()
        return self

    def _one(self, kind: str, fn: Callable[[], Any]) -> None:
        t0 = time.perf_counter()
        try:
            fn()
            ok = True
        except Exception:  # noqa: BLE001 - a failed probe is the measurement
            ok = False
        ms = (time.perf_counter() - t0) * 1000
        self.log.samples.append((kind, ok and ms <= REQUEST_TIMEOUT_S * 1000, ms))

    def _run(self) -> None:
        rng, i = random.Random(41), self.start
        while not self._stop.is_set():
            t0 = time.perf_counter()
            self._one("read", lambda: self.a.read_record(self.entity, rng.choice(self.keys)))
            row = self.new_row(i)
            self.written.append(row["id"])
            self._one("write", lambda row=row: self.a.insert_record(self.entity, row))
            i += 1
            self._stop.wait(max(0.0, PROBE_INTERVAL_S - (time.perf_counter() - t0)))

    def __exit__(self, *exc: Any) -> None:
        self._stop.set()
        if self._t:
            self._t.join(timeout=REQUEST_TIMEOUT_S + 5)
        self.a.close()


# --- series -----------------------------------------------------------------------

def run(ctx: Ctx) -> None:
    p = ctx.params
    for rule in ENFORCE_RULES:
        guarded(ctx, f"enforce {rule}", lambda rule=rule: _enforce(ctx, rule, p["enforce_rows"], p["enforce_bad"]))
    guarded(ctx, "describe clean schema", lambda: _clean(ctx, p["commerce_rows"]))
    guarded(ctx, "describe 500 fields", lambda: _wide(ctx, p["wide_per_label"]))
    guarded(ctx, "load populated table", lambda: _populate(ctx, p["populated_rows"]))
    if ctx.adapter.__dict__.get("_populated"):
        guarded(ctx, "index build", lambda: _index(ctx))
        guarded(ctx, "change type", lambda: _change(ctx, "change type", lambda a: a.change_type("Member", "signup_year", "str"), _check_type))
        guarded(ctx, "rename field", lambda: _change(ctx, "rename field", lambda a: a.rename_field("Member", "city", "town"), _check_rename))
        guarded(ctx, "add required field", lambda: _change(ctx, "add required field", lambda a: a.add_required_field("Member", schemas.NEW_REQUIRED), _check_added))


def _enforce(ctx: Ctx, rule: str, n_valid: int, n_bad: int) -> None:
    a = ctx.adapter
    a.reset()
    a.create_schema(schemas.ACCOUNT_SCHEMA, enforce=(rule,))
    valid = schemas.account_rows(n_valid)
    t0 = time.perf_counter()
    stored = a.insert_records("Account", valid, batch_size=500)
    load_s = time.perf_counter() - t0
    bad = schemas.violating_rows(rule, n_bad, start=n_valid, existing=valid)
    lat, rejected = [], 0
    for row in bad:
        t1 = time.perf_counter()
        try:
            a.insert_record("Account", row)
        except Rejected:
            rejected += 1
        lat.append((time.perf_counter() - t1) * 1000)
    # Valid single writes under the declared schema, after the rejections.
    single = schemas.account_rows(min(100, n_valid), start=n_valid + n_bad)
    ok_lat = [timed(lambda r=r: a.insert_record("Account", r))[1] for r in single]
    ok, detail = enforcement_outcome(stored, len(valid), rejected, len(bad))
    rej = latency_summary(lat)
    ctx.rec.measure(f"enforce {rule}", {
        "valid_rows_per_s": round(stored / load_s, 2) if load_s else 0.0,
        "rejection_p50_ms": rej["p50_ms"], "rejection_p99_ms": rej["p99_ms"],
        "valid_single_p50_ms": latency_summary(ok_lat)["p50_ms"],
        "rejected": rejected, "violating": len(bad),
    }, support=ctx.support(f"schema.enforce.{rule}"))
    ctx.rec.check(f"enforce {rule}", ok, detail)


def _clean(ctx: Ctx, total: int) -> None:
    from .schema import count_tokens

    a = ctx.adapter
    a.reset()
    a.create_schema(schemas.COMMERCE)
    rows = schemas.commerce_rows(total)
    for e in schemas.COMMERCE.entities:  # parents before children, as declared
        a.insert_records(e.name, rows[e.name], batch_size=500)
    lat, desc = [], None
    for _ in range(max(3, ctx.params["warmup"])):
        desc, ms = timed(a.describe_clean)
        lat.append(ms)
    assert isinstance(desc, SchemaFacts)
    scores = fact_scores(schemas.truth_facts(schemas.COMMERCE), desc.facts)
    tokens, tokenizer = count_tokens(desc.raw_sample)
    ctx.rec.measure("describe clean schema", {**scores, "response_bytes": desc.raw_bytes, "tokens": tokens, "round_trips": desc.round_trips, **latency_summary(lat)},
                    support=ctx.support("schema.describe_clean"), tokenizer=tokenizer, sample=desc.raw_sample[:4000])


def _wide(ctx: Ctx, per_label: int) -> None:
    from .schema import count_tokens

    a = ctx.adapter
    a.reset()
    docs, truth = schemas.wide_docs(per_label)
    for label, rows in docs.items():
        a.ingest_json(label, rows, batch_size=500)
    lat, desc = [], None
    for _ in range(max(3, ctx.params["warmup"])):
        desc, ms = timed(a.describe_schema)
        lat.append(ms)
    assert desc is not None
    tokens, tokenizer = count_tokens(desc.raw_sample)
    ctx.rec.measure("describe 500 fields", {**sampled_miss(truth, desc.labels), "response_bytes": desc.raw_bytes, "tokens": tokens, "round_trips": desc.round_trips, **latency_summary(lat)},
                    support=ctx.support("schema.describe"), tokenizer=tokenizer, method=getattr(a, "schema_method", ""),
                    sample_size=getattr(a, "schema_sample", None))


def _populate(ctx: Ctx, n: int) -> None:
    a = ctx.adapter
    a.reset()
    a.create_schema(schemas.POPULATED)
    t0 = time.perf_counter()
    stored = a.insert_records("Member", schemas.member_rows(n), batch_size=5_000)
    ctx.rec.measure("load populated table", {"rows": stored, "load_s": round(time.perf_counter() - t0, 4)})
    a._populated = n


def _probe_row(n: int) -> Callable[[int], dict]:
    # Probe writes carry only the key and the required name, so they stay valid
    # through every change (the type change, the rename, the new field with its
    # default); ids above the loaded range, not checked afterwards.
    return lambda i: {"id": 10**9 + i, "name": f"probe {i}"}


def remove_probe_rows(a: Adapter, pr: Prober) -> dict[str, Any]:
    """Delete the probe's own inserts after a series (not measured), so every
    change and index build runs on the loaded row count, whatever the speed of
    the series before it. Where a system has no delete-by-key route the rows
    stay and their number is recorded with the series."""
    left = getattr(a, "_probe_rows_left", 0)
    try:
        a.delete_records("Member", pr.written)
    except Exception as e:  # noqa: BLE001 - recorded: the next series runs on a larger table
        left += len(pr.written)
        a._probe_delete_error = f"{type(e).__name__}: {e}"[:300]
    a._probe_rows_left = left
    return {"probe_rows_written": len(pr.written), "probe_rows_left": left}


def _delete_note(a: Adapter) -> dict[str, str]:
    """Why the probe rows could not be deleted, recorded next to the series."""
    err = a.__dict__.pop("_probe_delete_error", None)
    return {"probe_delete_error": err} if err else {}


def _next_probe_id(a: Adapter, written: int) -> int:
    # Probe ids never repeat within a repetition, deleted or not.
    start = getattr(a, "_probe_next", 0)
    a._probe_next = start + written
    return start


def _second(ctx: Ctx) -> Callable[[], Adapter]:
    if ctx.make_adapter is None:
        raise NotSupported("a second connection for the probes")
    return ctx.make_adapter


def _index(ctx: Ctx) -> None:
    a = ctx.adapter
    n = a._populated
    keys = random.Random(43).sample(range(n), min(n, 1_000))
    pr = Prober(_second(ctx), "Member", keys, _probe_row(n), start=getattr(a, "_probe_next", 0))
    try:
        with pr:
            t0 = time.perf_counter()
            a.create_index("Member", "city")
            while not a.index_usable("Member", "city"):
                if time.perf_counter() - t0 > settle_limit(ctx):
                    raise TimeoutError(f"index not usable after {settle_limit(ctx):.0f} s")
                time.sleep(0.05)
            usable_s = time.perf_counter() - t0
    finally:
        _next_probe_id(a, len(pr.written))
        probe_rows = remove_probe_rows(a, pr)
    ctx.rec.measure("index build", {"time_until_usable_s": round(usable_s, 4), **pr.log.metrics(), **probe_rows}, support=ctx.support("schema.index"), **_delete_note(a))


def _change(ctx: Ctx, series: str, op: Callable[[Adapter], Support], check: Callable[[Adapter, list[int]], tuple[bool, str]]) -> None:
    a = ctx.adapter
    n = a._populated
    keys = random.Random(47).sample(range(n), min(n, CHECK_SAMPLE))
    limit = settle_limit(ctx)
    pr = Prober(_second(ctx), "Member", keys, _probe_row(n), start=getattr(a, "_probe_next", 0))
    # The settle limit covers a schema change (METHOD.md §1). Changes the
    # harness drives from the client stop at it (Adapter.check_deadline); a
    # single server-side statement is bounded by the client's transport
    # timeout, which is the same limit, or, over Bolt, by the transaction
    # timeout the adapter sends while the deadline is set
    # (BoltCypherAdapter.TX_TIMEOUT). Past it, the series is an error.
    a.deadline = time.monotonic() + limit
    resent = getattr(a, "conflict_retries", None)
    try:
        with pr:
            t0 = time.perf_counter()
            support = op(a)
            took = time.perf_counter() - t0
    finally:
        a.deadline = None
        _next_probe_id(a, len(pr.written))
        probe_rows = remove_probe_rows(a, pr)
    if took > limit:
        raise TimeoutError(f"{series} took {took:.0f} s, over the {limit:.0f} s settle limit")
    ok, detail = check(a, keys)
    # Statements an adapter resent after a retryable conflict with the probe
    # writer (HelixDB), where it counts them.
    if hasattr(a, "conflict_retries"):
        probe_rows["conflict_resends"] = a.conflict_retries - (resent or 0)
    ctx.rec.measure(series, {"change_s": round(took, 4), **pr.log.metrics(), **probe_rows}, support=(support or Support.BUILTIN).value, **_delete_note(a))
    ctx.rec.check(series, ok, detail)


def _check_type(a: Adapter, keys: list[int]) -> tuple[bool, str]:
    rows = schemas.member_rows(max(keys) + 1)
    bad = [k for k in keys if (r := a.read_record("Member", k)) is None or r.get("signup_year") != str(rows[k]["signup_year"])]
    return not bad, f"{len(keys) - len(bad)}/{len(keys)} sampled records hold the converted string"


def _check_rename(a: Adapter, keys: list[int]) -> tuple[bool, str]:
    rows = schemas.member_rows(max(keys) + 1)
    bad = [k for k in keys if (r := a.read_record("Member", k)) is None or r.get("town") != rows[k]["city"] or r.get("city") is not None]
    return not bad, f"{len(keys) - len(bad)}/{len(keys)} sampled records carry the field under its new name only"


def _check_added(a: Adapter, keys: list[int]) -> tuple[bool, str]:
    bad = [k for k in keys if (r := a.read_record("Member", k)) is None or r.get("tier") != schemas.NEW_REQUIRED.default]
    return not bad, f"{len(keys) - len(bad)}/{len(keys)} sampled records hold the default"
