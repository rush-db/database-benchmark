"""Schema area, series 2-6: scoring, data and the whole discipline against an
in-memory adapter. No servers."""

from __future__ import annotations

import importlib.util
import os
import threading

import pytest

from rbench.adapters.base import Adapter, NotSupported, Rejected, SchemaDescription, SchemaFacts, Support
from rbench.datasets import schemas
from rbench.disciplines import schema_first as sf


def test_fact_scores_count_every_fact_once():
    truth = schemas.truth_facts(schemas.COMMERCE)
    assert ("relation", "OrderItem", "Product") in truth and ("unique", "Product", "sku") in truth
    assert ("required", "Customer", "id") not in truth  # the key is a key fact, not also required/unique
    perfect = sf.fact_scores(truth, set(truth))
    assert perfect["fact_f1"] == 1.0 and perfect["f1_relation"] == 1.0
    no_rel = sf.fact_scores(truth, {f for f in truth if f[0] != "relation"} | {("entity", "Ghost")})
    assert no_rel["f1_relation"] == 0.0 and 0 < no_rel["fact_f1"] < 1 and no_rel["fact_precision"] < 1


def test_enforcement_oracle_and_violating_rows():
    valid = schemas.account_rows(5)
    assert all(isinstance(r["age"], str) for r in schemas.violating_rows("type", 3, 5, valid))
    assert all("email" not in r for r in schemas.violating_rows("required", 3, 5, valid))
    assert {r["email"] for r in schemas.violating_rows("unique", 3, 5, valid)} <= {r["email"] for r in valid}
    assert sf.enforcement_outcome(5, 5, 3, 3)[0]
    assert not sf.enforcement_outcome(5, 5, 2, 3)[0]  # one violating write accepted
    assert not sf.enforcement_outcome(4, 5, 3, 3)[0]  # a valid write refused


def test_probe_availability_and_sampled_miss():
    log = sf.ProbeLog([("read", True, 1.0), ("write", False, 900.0), ("read", True, 2.0), ("write", True, 3.0)])
    m = log.metrics()
    assert m["availability"] == 0.75 and m["write_availability"] == 0.5 and m["longest_probe_ms"] == 900.0
    docs, truth = schemas.wide_docs(2)
    assert len(truth) == 50 and sum(len(f) for f in truth.values()) == 500
    half = {l: fs for i, (l, fs) in enumerate(truth.items()) if i % 2 == 0}
    s = sf.sampled_miss(truth, half)
    assert s["field_recall"] == 0.5 and s["fields_missed"] == 250


class MemoryAdapter(Adapter):
    """Enforces every rule and changes schemas in place, as a schema-first engine would."""

    name = "memory"
    _lock = threading.Lock()
    _store: dict = {}

    def __init__(self, endpoint=None):
        super().__init__(endpoint or {})

    def connect(self):
        pass

    def close(self):
        pass

    def reset(self):
        with self._lock:
            MemoryAdapter._store = {"schema": None, "enforce": (), "rows": {}, "types": {}, "indexes": set(), "docs": {}}

    def create_schema(self, schema, enforce=()):
        self._store.update(schema=schema, enforce=tuple(enforce), types={(e.name, f.name): f.type for e in schema.entities for f in e.fields})
        for e in schema.entities:
            self._store["rows"][e.name] = {}

    def _check(self, entity, row):
        st = self._store
        e = st["schema"].entity(entity)
        if "type" in st["enforce"] and not isinstance(row.get("age", 0), int):
            raise Rejected("type")
        if "required" in st["enforce"] and any(f.required and f.name not in row for f in e.fields):
            raise Rejected("required")
        if "unique" in st["enforce"] and any(f.unique and f.name != e.key and any(r.get(f.name) == row.get(f.name) for r in st["rows"][entity].values()) for f in e.fields):
            raise Rejected("unique")

    def insert_record(self, entity, row):
        with self._lock:
            self._check(entity, row)
            defaults = {k: v for k, v in self._store.get("defaults", {}).items()}
            self._store["rows"][entity][row["id"]] = {**defaults, **row}

    def insert_records(self, entity, rows, batch_size):
        for r in rows:
            self.insert_record(entity, r)
        return len(rows)

    def read_record(self, entity, key):
        return self._store["rows"][entity].get(key)

    def delete_records(self, entity, keys):
        with self._lock:
            for k in keys:
                self._store["rows"][entity].pop(k, None)

    def describe_clean(self):
        facts = schemas.truth_facts(self._store["schema"])
        return SchemaFacts(facts=facts, raw_bytes=100, round_trips=1, raw_sample="schema")

    def ingest_json(self, label, docs, batch_size):
        self._store["docs"][label] = list(docs)
        return len(docs)

    def describe_schema(self):
        labels = {l: {k: {"string" if isinstance(v, str) else "boolean" if isinstance(v, bool) else "number"} for k, v in d[0].items()} for l, d in self._store["docs"].items()}
        return SchemaDescription(labels=labels, raw_bytes=10, round_trips=1, raw_sample="x")

    def change_type(self, entity, field, new_type):
        with self._lock:
            for r in self._store["rows"][entity].values():
                if field in r:
                    r[field] = str(r[field])
        return Support.BUILTIN

    def rename_field(self, entity, old, new):
        with self._lock:
            for r in self._store["rows"][entity].values():
                if old in r:
                    r[new] = r.pop(old)
        return Support.BUILTIN

    def add_required_field(self, entity, field):
        with self._lock:
            self._store.setdefault("defaults", {})[field.name] = field.default
            for r in self._store["rows"][entity].values():
                r.setdefault(field.name, field.default)
        return Support.EMULATED

    def create_index(self, entity, field):
        self._store["indexes"].add((entity, field))

    def index_usable(self, entity, field):
        return (entity, field) in self._store["indexes"]


class NoEnforcement(MemoryAdapter):
    def create_schema(self, schema, enforce=()):
        if enforce:
            raise NotSupported(f"enforce {enforce[0]}")
        super().create_schema(schema, enforce)


class NoDelete(MemoryAdapter):
    def delete_records(self, entity, keys):
        raise NotSupported("delete by key")


class SlowChange(MemoryAdapter):
    """An emulated change that loops on the client, as Qdrant's and HelixDB's do."""

    def change_type(self, entity, field, new_type):
        import time

        while True:
            self.check_deadline("change type")
            time.sleep(0.05)


def _run(adapter_cls, tmp_path, **params):
    from rbench.disciplines.common import SCALES, Ctx
    from rbench.harness.results import Recorder, load, summarize

    rec = Recorder(str(tmp_path / "s.jsonl"), "r", "memory", "schema", 1, "smoke")
    a = adapter_cls()
    ctx = Ctx(adapter=a, rec=rec, scale="smoke", params={**SCALES["smoke"], **params}, make_adapter=adapter_cls)
    sf.run(ctx)
    rec.close()
    return summarize(load(str(tmp_path / "s.jsonl")))["memory"]["schema"]


def test_every_series_runs_and_checks_against_the_oracle(tmp_path):
    s = _run(MemoryAdapter, tmp_path)
    for rule in ("type", "required", "unique"):
        assert not s[f"enforce {rule}"]["wrong"] and not s[f"enforce {rule}"]["errors"], s[f"enforce {rule}"]
        assert s[f"enforce {rule}"]["metrics"]["rejected"]["median"] == 20
    assert s["describe clean schema"]["metrics"]["fact_f1"]["median"] == 1.0
    assert s["describe 500 fields"]["metrics"]["field_recall"]["median"] == 1.0
    for series in ("index build", "change type", "rename field", "add required field"):
        g = s[series]
        assert not g["wrong"] and not g["errors"], (series, g)
        assert g["metrics"]["availability"]["median"] == 1.0
    assert s["add required field"]["support"] == "emulated"


def test_probe_writes_are_removed_after_every_series(tmp_path):
    from rbench.disciplines.common import SCALES

    s = _run(MemoryAdapter, tmp_path)
    for series in ("index build", "change type", "rename field", "add required field"):
        assert s[series]["metrics"]["probe_rows_left"]["median"] == 0
        assert s[series]["metrics"]["probe_rows_written"]["median"] >= 1
    assert len(MemoryAdapter._store["rows"]["Member"]) == SCALES["smoke"]["populated_rows"]


def test_probe_rows_without_a_delete_route_are_counted(tmp_path):
    s = _run(NoDelete, tmp_path)
    left = [s[x]["metrics"]["probe_rows_left"]["median"] for x in ("index build", "change type", "rename field", "add required field")]
    assert left == sorted(left) and left[0] >= 1


def test_a_change_past_the_settle_limit_is_an_error(tmp_path):
    s = _run(SlowChange, tmp_path, settle_s=0.5)
    assert s["change type"]["errors"] and not s["change type"]["metrics"]
    assert not s["rename field"]["errors"]  # the next change still runs


def test_a_system_without_enforcement_is_not_supported_never_fast(tmp_path):
    s = _run(NoEnforcement, tmp_path)
    assert all(s[f"enforce {r}"]["support"] == "not supported" for r in ("type", "required", "unique"))
    assert not s[f"enforce type"]["metrics"]


def test_rank_places_puts_each_schema_series_in_its_own_column():
    path = os.path.join(os.path.dirname(__file__), "..", "scripts", "rank-places.py")
    spec = importlib.util.spec_from_file_location("rank_places", path)
    rp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rp)

    def g(**m):
        return {"metrics": {k: [v] for k, v in m.items()}, "support": "built-in", "errors": 0, "wrong": False, "reps": {1}, "quantization": "none"}

    got = rp.metrics({"schema": {"describe clean schema": g(fact_f1=0.9, p50_ms=2.0), "change type": g(change_s=3.0, availability=0.5)}})
    assert set(got) == {"schema: clean describe", "schema: changes"}
    assert "schema" not in rp.AREAS and "tokens" not in str(got)  # bytes and tokens are shown, never placed
