"""Deterministic schemas and data for the schema area's schema-first series
(disciplines/schema/spec.md): the enforcement entity, the clean commerce
schema with its ground-truth facts, the populated table for changes and index
builds, and the 50-label set for describe at scale. Seeded, so every system
gets the same records."""

from __future__ import annotations

import random
from typing import Any

from ..adapters.base import EntityDef, FieldDef, RelationDef, SchemaDef

# --- series 2: enforcement -----------------------------------------------------

ACCOUNT = EntityDef(
    name="Account",
    key="id",
    fields=(
        FieldDef("id", "int", required=True, unique=True),
        FieldDef("age", "int"),
        FieldDef("email", "str", required=True, unique=True),
        FieldDef("name", "str"),
    ),
)
ACCOUNT_SCHEMA = SchemaDef(entities=(ACCOUNT,))


def account_rows(n: int, start: int = 0) -> list[dict[str, Any]]:
    rng = random.Random(17)
    return [{"id": i, "age": rng.randint(18, 90), "email": f"user{i}@example.org", "name": f"user {i}"} for i in range(start, start + n)]


def violating_rows(rule: str, n: int, start: int, existing: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Rows that break exactly one rule: `type` (age is not an integer),
    `required` (no email), `unique` (an email that already exists)."""
    out = []
    for j in range(n):
        i = start + j
        row = {"id": i, "age": 30, "email": f"late{i}@example.org", "name": f"late {i}"}
        if rule == "type":
            row["age"] = f"thirty-{j}"
        elif rule == "required":
            del row["email"]
        elif rule == "unique":
            row["email"] = existing[j % len(existing)]["email"]
        else:
            raise ValueError(rule)
        out.append(row)
    return out


# --- series 3: a clean relational / graph schema --------------------------------

COMMERCE = SchemaDef(
    entities=(
        EntityDef("Customer", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("email", "str", required=True, unique=True),
            FieldDef("name", "str", required=True),
            FieldDef("city", "str"),
            FieldDef("signup_year", "int"),
        ), indexes=("city",)),
        EntityDef("Address", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("customer_id", "int", required=True),
            FieldDef("city", "str", required=True),
            FieldDef("zip", "str"),
        )),
        EntityDef("Product", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("sku", "str", required=True, unique=True),
            FieldDef("title", "str", required=True),
            FieldDef("price", "float", required=True),
            FieldDef("in_stock", "bool"),
        )),
        EntityDef("Order", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("customer_id", "int", required=True),
            FieldDef("placed_year", "int", required=True),
            FieldDef("total", "float"),
        ), indexes=("placed_year",)),
        EntityDef("OrderItem", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("order_id", "int", required=True),
            FieldDef("product_id", "int", required=True),
            FieldDef("qty", "int", required=True),
        )),
        EntityDef("Review", "id", (
            FieldDef("id", "int", required=True, unique=True),
            FieldDef("product_id", "int", required=True),
            FieldDef("customer_id", "int", required=True),
            FieldDef("stars", "int", required=True),
            FieldDef("body", "str"),
        ), indexes=("stars",)),
    ),
    relations=(
        RelationDef("LIVES_AT", "Address", "customer_id", "Customer"),
        RelationDef("PLACED_BY", "Order", "customer_id", "Customer"),
        RelationDef("PART_OF", "OrderItem", "order_id", "Order"),
        RelationDef("OF_PRODUCT", "OrderItem", "product_id", "Product"),
        RelationDef("REVIEWS", "Review", "product_id", "Product"),
        RelationDef("WRITTEN_BY", "Review", "customer_id", "Customer"),
    ),
)


def truth_facts(schema: SchemaDef) -> set[tuple]:
    """Every fact a complete, correct description reports (SchemaFacts)."""
    facts: set[tuple] = set()
    for e in schema.entities:
        facts.add(("entity", e.name))
        facts.add(("key", e.name, e.key))
        for f in e.fields:
            facts |= {("field", e.name, f.name), ("type", e.name, f.name, f.type)}
            if f.required and f.name != e.key:
                facts.add(("required", e.name, f.name))
            if f.unique and f.name != e.key:
                facts.add(("unique", e.name, f.name))
        facts |= {("index", e.name, f) for f in e.indexes}
    facts |= {("relation", r.source, r.target) for r in schema.relations}  # one relation per pair here
    return facts


def commerce_rows(total: int, seed: int = 23) -> dict[str, list[dict[str, Any]]]:
    """About `total` records over the six entities, every reference valid."""
    rng = random.Random(seed)
    n_c, n_p = max(2, total // 10), max(2, total // 20)
    n_o = max(2, total // 5)
    n_a, n_r = max(1, total // 10), max(1, total // 10)
    n_i = max(1, total - n_c - n_p - n_o - n_a - n_r)
    cities = ["Lisbon", "Oslo", "Lima", "Pune", "Kyoto", "Accra", "Quito", "Perth"]
    out: dict[str, list[dict[str, Any]]] = {
        "Customer": [{"id": i, "email": f"c{i}@example.org", "name": f"customer {i}", "city": rng.choice(cities), "signup_year": rng.randint(2010, 2026)} for i in range(n_c)],
        "Product": [{"id": i, "sku": f"SKU-{i:07d}", "title": f"product {i}", "price": round(rng.uniform(1, 500), 2), "in_stock": rng.random() < 0.8} for i in range(n_p)],
    }
    out["Address"] = [{"id": i, "customer_id": rng.randrange(n_c), "city": rng.choice(cities), "zip": f"{rng.randint(10000, 99999)}"} for i in range(n_a)]
    out["Order"] = [{"id": i, "customer_id": rng.randrange(n_c), "placed_year": rng.randint(2015, 2026), "total": round(rng.uniform(5, 2000), 2)} for i in range(n_o)]
    out["OrderItem"] = [{"id": i, "order_id": rng.randrange(n_o), "product_id": rng.randrange(n_p), "qty": rng.randint(1, 5)} for i in range(n_i)]
    out["Review"] = [{"id": i, "product_id": rng.randrange(n_p), "customer_id": rng.randrange(n_c), "stars": rng.randint(1, 5), "body": f"review {i}"} for i in range(n_r)]
    return out


# --- series 4 and 6: a populated table ------------------------------------------

POPULATED = SchemaDef(entities=(EntityDef("Member", "id", (
    FieldDef("id", "int", required=True, unique=True),
    FieldDef("name", "str", required=True),
    FieldDef("city", "str"),
    FieldDef("signup_year", "int"),
)),))
NEW_REQUIRED = FieldDef("tier", "str", required=True, default="basic")


def member_rows(n: int, start: int = 0, seed: int = 29) -> list[dict[str, Any]]:
    rng = random.Random(seed + start)
    cities = ["Lisbon", "Oslo", "Lima", "Pune", "Kyoto", "Accra", "Quito", "Perth"]
    return [{"id": i, "name": f"member {i}", "city": rng.choice(cities), "signup_year": rng.randint(2010, 2026)} for i in range(start, start + n)]


# --- series 5: describe at scale (50 labels x 10 fields = 500 fields) -------------

WIDE_TYPES = ("str", "int", "float", "bool")


def wide_docs(per_label: int, labels: int = 50, fields: int = 10, seed: int = 31) -> tuple[dict[str, list[dict[str, Any]]], dict[str, dict[str, set[str]]]]:
    """Documents per label and the ground truth label -> field -> canonical
    types (the schema area's names: string, number, boolean). Every field is
    present in every document, so sampled introspection that reads too few
    documents is scored only for what it misses across labels."""
    rng = random.Random(seed)
    canon = {"str": "string", "int": "number", "float": "number", "bool": "boolean"}
    docs: dict[str, list[dict[str, Any]]] = {}
    truth: dict[str, dict[str, set[str]]] = {}
    for li in range(labels):
        label = f"Entity{li:02d}"
        kinds = {f"f{li:02d}_{fi}": WIDE_TYPES[(li + fi) % len(WIDE_TYPES)] for fi in range(fields)}
        truth[label] = {f: {canon[k]} for f, k in kinds.items()}
        rows = []
        for i in range(per_label):
            d: dict[str, Any] = {}
            for f, k in kinds.items():
                d[f] = {"str": f"v{rng.randint(0, 999)}", "int": rng.randint(0, 10**6), "float": rng.random() * 100, "bool": rng.random() < 0.5}[k]
            rows.append(d)
        docs[label] = rows
    return docs, truth
