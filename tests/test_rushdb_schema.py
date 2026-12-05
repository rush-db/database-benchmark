"""RushDB schema-area changes: key-range DML statements that fit the response
budget, retried on a snapshot conflict (no server)."""

from __future__ import annotations

import pytest

pytest.importorskip("rushdb")

from rbench.adapters import rushdb as rmod  # noqa: E402
from rbench.adapters.base import FieldDef, Support  # noqa: E402
from rbench.datasets import schemas  # noqa: E402


def _adapter(monkeypatch, fail=lambda op: None):
    monkeypatch.setattr(rmod, "CHANGE_BATCH", 2)
    monkeypatch.setattr(rmod.time, "sleep", lambda s: None)
    a = rmod.RushDBAdapter({})
    a.sent = []

    keys = list(range(5))

    def op(o):
        err = fail(o)
        if err:
            raise err
        a.sent.append(o)
        q = o.get("query", {}).get("query", {})
        if "offset" in q:  # a key boundary read in key order
            k = keys[q["offset"]:q["offset"] + 1]
            return {"records": [{"id": f"r{x}", "properties": {"id": x}} for x in k]}
        return {"records": [{"id": "r0", "properties": {"city": "Oslo"}}], "indexes": []}

    a._op = op
    a._schema = schemas.POPULATED
    return a


def _statements(a):
    return [o["mutation"]["statement"] for o in a.sent if o.get("kind") == "mutate" and o["mutation"]["kind"] == "statement"]


def test_changes_are_key_range_statements(monkeypatch):
    a = _adapter(monkeypatch)
    assert a.change_type("Member", "signup_year", "str") == Support.EMULATED
    assert _statements(a) == [
        'UPDATE "Member" SET "signup_year" = CAST("signup_year" AS VARCHAR) WHERE "id" >= 0 AND "id" < 2',
        'UPDATE "Member" SET "signup_year" = CAST("signup_year" AS VARCHAR) WHERE "id" >= 2 AND "id" < 4',
        'UPDATE "Member" SET "signup_year" = CAST("signup_year" AS VARCHAR) WHERE "id" >= 4',
    ]
    a = _adapter(monkeypatch)
    a.add_required_field("Member", FieldDef("tier", "str", required=True, default="basic"))
    assert '"filter": {"id": {"$gte": 0, "$lt": 2}}' in _statements(a)[0] and '"filter": {"id": {"$gte": 4}}' in _statements(a)[-1]


def test_the_key_gets_an_ordered_index(monkeypatch):
    a = _adapter(monkeypatch)
    monkeypatch.setattr(a, "_wait_indexes", lambda: None)
    a.create_schema(schemas.POPULATED)
    defs = [o["index"]["definition"] for o in a.sent if o.get("kind") == "index"]
    assert {"name": "Member_id_key", "label": "Member", "property": "id"} in defs


def test_a_range_that_keeps_conflicting_is_halved(monkeypatch):
    """A 4-record range that loses the snapshot check CHANGE_RETRIES times is
    split; the halves commit."""
    from rushdb.common import RushDBError

    def fail(o):
        if o.get("kind") == "mutate" and o["mutation"]["kind"] == "statement" and o["mutation"]["statement"].endswith('"id" >= 0 AND "id" < 4'):
            return RushDBError("SQL write conflict: serializable_conflict: another write changed data")
        return None

    a = _adapter(monkeypatch, fail)
    monkeypatch.setattr(rmod, "CHANGE_BATCH", 4)
    monkeypatch.setattr(rmod, "MIN_CHANGE_BATCH", 1)
    a.change_type("Member", "signup_year", "str")
    assert [st.split("WHERE ")[1] for st in _statements(a)] == ['"id" >= 0 AND "id" < 2', '"id" >= 2 AND "id" < 4', '"id" >= 4']
    assert a.conflict_retries == rmod.CHANGE_RETRIES - 1


def test_a_snapshot_conflict_is_retried_and_counted(monkeypatch):
    from rushdb.common import RushDBError

    left = {"n": 2}

    def fail(o):
        if o.get("kind") == "mutate" and o["mutation"]["kind"] == "statement" and left["n"]:
            left["n"] -= 1
            e = RushDBError("write_conflict: serializable_conflict")
            e.code = "write_conflict"
            return e
        return None

    a = _adapter(monkeypatch, fail)
    a.change_type("Member", "signup_year", "str")
    assert len(_statements(a)) == 3 and a.conflict_retries == 2
