"""MongoDB Community 8.3 with MongoDB Search (mongot) over PyMongo.

One single-node replica set (mongot needs one) with the implicit default
write concern, ``w: "majority"`` with journaled acknowledgement
(``writeConcernMajorityJournalDefault: true``). Search and vector indexes are
mongot indexes managed with ``createSearchIndexes``; the suite waits for
``$listSearchIndexes`` to report them ``READY`` and ``queryable`` before it
measures. Every route below is described in systems/mongodb/TUNING.md.
"""

from __future__ import annotations

import os
import subprocess
import time
from typing import Any, Optional, Sequence

from .base import (
    Adapter,
    AggQuery,
    Doc,
    FieldDef,
    Filter,
    GraphSpec,
    NotSupported,
    Rejected,
    SchemaDef,
    SchemaDescription,
    SchemaFacts,
    Support,
    TextCollectionSpec,
    VectorCollectionSpec,
    VectorItem,
    VectorSeries,
    batched,
    settle_s,
)

# BSON type names ($type) -> the suite's canonical type names
TYPE_MAP = {
    "double": "number",
    "int": "number",
    "long": "number",
    "decimal": "number",
    "string": "string",
    "bool": "boolean",
    "object": "object",
    "array": "array",
    "null": "null",
    "date": "string",
    "objectId": "string",
}

ANALYZERS = {"default": "lucene.standard", "english": "lucene.english"}
SCHEMA_SAMPLE = 1000  # documents per collection, as MongoDB Compass samples for schema analysis

# The suite's field types as $jsonSchema bsonType ("You must use the BSON type
# int or long with the bsonType keyword"; PyMongo writes a Python int as int32
# when it fits, else int64) and back.
BSON_TYPES: dict[str, Any] = {"int": ["int", "long"], "float": "double", "str": "string", "bool": "bool"}
SUITE_TYPES = {"int": "int", "long": "int", "double": "float", "decimal": "float", "string": "str", "bool": "bool"}
# Server error codes for a write refused by the declared schema.
DOCUMENT_VALIDATION_FAILURE = 121  # the $jsonSchema validator
DUPLICATE_KEY = 11000  # a unique index


def _suite_type(bson_type: Any) -> Optional[str]:
    types = {SUITE_TYPES.get(t) for t in (bson_type if isinstance(bson_type, list) else [bson_type])}
    types.discard(None)
    return types.pop() if len(types) == 1 else None


def bindata(v: Sequence[float]) -> Any:
    """A vector as BSON BinData subtype 9, float32: "we recommend converting
    your embeddings to BSON BinData vectors with subtype float32 ... for
    efficient storage" (Vector Search type docs). A list would be stored as
    BSON doubles, 8 bytes per component."""
    from bson.binary import Binary, BinaryVectorDtype

    return Binary.from_vector([float(x) for x in v], BinaryVectorDtype.FLOAT32)


def mql_filter(f: Optional[Filter]) -> dict[str, Any]:
    """Portable filter -> MQL. The same document works for find() and for the
    ``filter`` option of $vectorSearch (which supports $eq, $in, $gte, $lt, $and)."""
    if f is None:
        return {}
    op = f[0]
    if op == "and":
        return {"$and": [mql_filter(sub) for sub in f[1:]]}
    if op == "eq":
        return {f[1]: {"$eq": f[2]}}
    if op == "in":
        return {f[1]: {"$in": list(f[2])}}
    if op == "range":
        cond: dict[str, Any] = {}
        if f[2] is not None:
            cond["$gte"] = f[2]
        if f[3] is not None:
            cond["$lt"] = f[3]
        return {f[1]: cond}
    raise ValueError(op)


class MongoDBAdapter(Adapter):
    name = "mongodb"
    durability = "A"  # implicit default w:"majority" + writeConcernMajorityJournalDefault: journal synced before the acknowledgement
    filter_strategy = "pre-filter ($vectorSearch filter on fields indexed as type filter in the vector index)"
    text_scoring = "BM25 (Lucene)"
    text_analyzers = ("default", "english")  # lucene.standard (the default) and lucene.english
    schema_method = f"$sample of {SCHEMA_SAMPLE} documents per collection + $objectToArray key/$type scan (the Compass approach); no declared schema"
    json_modelling = "one document per customer, orders and items embedded as arrays of subdocuments"
    csv_route = "mongoimport --type csv --headerline, run inside the mongod container reading /bench-data"
    add_field_note = "schemaless: a new field is written directly (no $jsonSchema validator declared)"
    support = {
        "vector.docs": Support.BUILTIN,
        "filter.vector": Support.BUILTIN,
        "filter.only": Support.BUILTIN,
        "text.bm25": Support.BUILTIN,
        "schema.describe": Support.EMULATED,  # sampled scan with the aggregation pipeline, no catalog
        "schema.drift": Support.BUILTIN,
        "schema.add_field": Support.BUILTIN,
        "write.json": Support.BUILTIN,
        "write.csv": Support.BUILTIN,
        "write.rows": Support.BUILTIN,
        "agg": Support.BUILTIN,
        "agg.count_distinct": Support.BUILTIN,  # $group on the field, then $count
        "graph": Support.EMULATED,  # adjacency arrays in documents
        "traversal": Support.EMULATED,  # $graphLookup
        "traversal.shortest_path": Support.EMULATED,  # $graphLookup depthField
        # schema-first series (2-6): a $jsonSchema validator and unique indexes
        "schema.enforce.type": Support.BUILTIN,
        "schema.enforce.required": Support.BUILTIN,
        "schema.enforce.unique": Support.BUILTIN,
        "schema.describe_clean": Support.BUILTIN,  # listCollections (validator) + listIndexes; no foreign keys exist to report
        "schema.index": Support.BUILTIN,
    }
    schema_sample = SCHEMA_SAMPLE  # the $sample size of describe_schema and of describe_clean on a collection without a validator
    # Field defaults kept by the application: MongoDB's $jsonSchema omits the
    # `default` keyword and the server has no field defaults, so the
    # application writes them. Shared by every connection of the process (the
    # probe connection included), keyed by (database, collection).
    _app_defaults: dict[tuple[str, str], dict[str, Any]] = {}

    def __init__(self, endpoint: dict[str, Any]):
        super().__init__(endpoint)
        self.client = None
        self.db = None

    # lifecycle ----------------------------------------------------------------
    def connect(self) -> None:
        from pymongo import MongoClient

        self.client = MongoClient(self.endpoint.get("url", "mongodb://127.0.0.1:27018/?directConnection=true"), maxPoolSize=8)
        self.db = self.client[self.endpoint.get("database", "rbench")]

    def close(self) -> None:
        if self.client is not None:
            self.client.close()

    noop_route = "ping command (PyMongo)"

    def noop(self) -> None:
        self.db.command("ping")

    def server_version(self) -> str:
        return self.client.server_info()["version"]

    def reset(self) -> None:
        # Dropping a collection drops its search indexes on mongot too.
        self.client.drop_database(self.db.name)
        for k in [k for k in self._app_defaults if k[0] == self.db.name]:
            del self._app_defaults[k]

    # search indexes -----------------------------------------------------------
    def _create_search_index(self, coll: str, name: str, kind: str, definition: dict) -> None:
        self.db.command({"createSearchIndexes": coll, "indexes": [{"name": name, "type": kind, "definition": definition}]})

    def _wait_search_indexes(self, coll: str, timeout: float | None = None) -> None:
        timeout = timeout or settle_s()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            idx = list(self.db[coll].aggregate([{"$listSearchIndexes": {}}]))
            if idx and all(i.get("status") == "READY" and i.get("queryable") for i in idx):
                return
            failed = [i for i in idx if i.get("status") == "FAILED"]
            if failed:
                raise RuntimeError(f"search index failed: {failed}")
            time.sleep(0.2)
        raise TimeoutError(f"search indexes on {coll} not READY after {timeout}s")

    # vectors ------------------------------------------------------------------
    def vector_series(self, ef_sweep: Sequence[int]) -> list[VectorSeries]:
        # Exact: ENN (`exact: true`) over a flat vector index. HNSW at the
        # documented defaults (maxEdges 16, numEdgeCandidates 100), which MongoDB
        # recommends keeping; the search breadth is numCandidates (>= limit).
        # MongoDB recommends automatic quantization above ~100K vectors (binary
        # with rescoring for most models, scalar where precision matters), so
        # both are extra series at the same HNSW defaults (TUNING.md).
        hnsw = {"maxEdges": 16, "numEdgeCandidates": 100}
        sweep = [{"numCandidates": max(10, ef)} for ef in ef_sweep]
        return [
            VectorSeries("exact", "flat", {}, [{}], exact=True),
            VectorSeries("hnsw (defaults maxEdges=16 numEdgeCandidates=100)", "hnsw", dict(hnsw), sweep),
            VectorSeries("hnsw + scalar quantization (defaults maxEdges=16 numEdgeCandidates=100)", "hnsw", {**hnsw, "quantization": "scalar"}, sweep, quantization="int8"),
            VectorSeries("hnsw + binary quantization with rescoring (defaults maxEdges=16 numEdgeCandidates=100)", "hnsw", {**hnsw, "quantization": "binary"}, sweep, quantization="binary"),
        ]

    @staticmethod
    def _similarity(metric: str) -> str:
        return {"cosine": "cosine", "dot": "dotProduct", "l2": "euclidean"}[metric]

    def create_vector_collection(self, spec: VectorCollectionSpec) -> None:
        self.db.create_collection(spec.name)
        # B-tree secondary indexes serve find() (the "indexed" series).
        for field in spec.indexed_payload_fields:
            self.db[spec.name].create_index(field)

    def insert_vectors(self, spec: VectorCollectionSpec, items: Sequence[VectorItem]) -> None:
        self.db[spec.name].insert_many([{"_id": it.doc_id, **it.payload, "embedding": bindata(it.vector)} for it in items], ordered=False)

    # "If the Vector Index Size exceeds 3GB, use vector quantization"
    # (Search, resource planning: hardware). Recorded on the load row of a
    # full-precision index above it (999,000 x 1536 f32 at full scale), so the
    # series is shown as outside the vendor's guidance.
    GUIDANCE_INDEX_BYTES = 3 * 10**9

    def vector_build_info(self, spec: VectorCollectionSpec) -> dict[str, Any]:
        if spec.index != "hnsw" or spec.index_params.get("quantization"):
            return {}
        size = self.db[spec.name].estimated_document_count() * spec.dims * 4
        if size <= self.GUIDANCE_INDEX_BYTES:
            return {}
        return {"vector_index_gb": round(size / 1e9, 2), "outside_vendor_guidance": "full-precision vector index above the 3 GB at which MongoDB says to use quantization (resource planning: hardware)"}

    def finish_vector_load(self, spec: VectorCollectionSpec) -> None:
        # The vector index is built after the load (initial sync over the
        # collection). $vectorSearch can only filter on fields declared as
        # type "filter" in the index, so payload fields are always declared;
        # the indexed / no-index series differ in the B-tree indexes find() uses.
        vec: dict[str, Any] = {"type": "vector", "path": "embedding", "numDimensions": spec.dims, "similarity": self._similarity(spec.metric)}
        if spec.index == "flat":
            vec["indexingMethod"] = "flat"
        elif spec.index == "hnsw":
            vec["indexingMethod"] = "hnsw"
            if spec.index_params:
                vec["hnswOptions"] = {k: v for k, v in spec.index_params.items() if k in ("maxEdges", "numEdgeCandidates")}
                if spec.index_params.get("quantization"):
                    vec["quantization"] = spec.index_params["quantization"]  # scalar | binary (binary rescores with full-fidelity vectors)
        else:
            raise NotSupported(f"{spec.index} index")
        fields = [vec] + [{"type": "filter", "path": f} for f in spec.payload_fields]
        self._create_search_index(spec.name, "vector", "vectorSearch", {"fields": fields})
        self._wait_search_indexes(spec.name)

    def _vector_stage(self, coll: str, index: str, query: Sequence[float], k: int, *, filter=None, exact=False, num_candidates: Optional[int] = None) -> dict:
        vs: dict[str, Any] = {"index": index, "path": "embedding", "queryVector": bindata(query), "limit": k}
        if exact:
            vs["exact"] = True
        else:
            vs["numCandidates"] = min(10_000, max(k, num_candidates or 20 * k))
        if filter is not None:
            vs["filter"] = mql_filter(filter)
        return {"$vectorSearch": vs}

    def vector_search(self, spec, query, k, *, filter=None, exact=False, params=None) -> list[int]:
        nc = (params or {}).get("numCandidates")
        stage = self._vector_stage(spec.name, "vector", query, k, filter=filter, exact=exact, num_candidates=nc)
        return [d["_id"] for d in self.db[spec.name].aggregate([stage, {"$project": {"_id": 1}}])]

    def filter_query(self, spec, filter, limit) -> list[int]:
        return [d["_id"] for d in self.db[spec.name].find(mql_filter(filter), {"_id": 1}).limit(limit)]

    # text & hybrid ------------------------------------------------------------
    def create_text_collection(self, spec: TextCollectionSpec) -> None:
        if spec.analyzer not in ANALYZERS:
            raise NotSupported(f"{spec.analyzer} analyzer")
        self.db.create_collection(spec.name)

    def insert_docs(self, spec: TextCollectionSpec, docs: Sequence[Doc]) -> None:
        out = []
        for d in docs:
            doc: dict[str, Any] = {"_id": d.doc_id, "title": d.title, "body": d.body, **d.payload}
            if spec.dims and d.vector is not None:
                doc["embedding"] = bindata(d.vector)
            out.append(doc)
        self.db[spec.name].insert_many(out, ordered=False)

    def finish_text_load(self, spec: TextCollectionSpec) -> None:
        analyzer = ANALYZERS[spec.analyzer]
        field = {"type": "string", "analyzer": analyzer}
        self._create_search_index(spec.name, "text", "search", {"analyzer": analyzer, "searchAnalyzer": analyzer, "mappings": {"dynamic": False, "fields": {"title": field, "body": field}}})
        if spec.dims:
            self._create_search_index(
                spec.name, "vector", "vectorSearch", {"fields": [{"type": "vector", "path": "embedding", "numDimensions": spec.dims, "similarity": self._similarity(spec.metric)}]}
            )
        self._wait_search_indexes(spec.name)

    def _text_stage(self, query: str) -> dict:
        return {"$search": {"index": "text", "text": {"query": query, "path": ["title", "body"]}}}

    def text_search_scored(self, spec, query: str, k: int) -> list[tuple[int, float]]:
        pipe = [self._text_stage(query), {"$limit": k}, {"$project": {"_id": 1, "s": {"$meta": "searchScore"}}}]
        return [(d["_id"], float(d["s"])) for d in self.db[spec.name].aggregate(pipe)]

    def text_search(self, spec, query: str, k: int) -> list[int]:
        return [d for d, _ in self.text_search_scored(spec, query, k)]

    def doc_vector_search_scored(self, spec, vector, k) -> list[tuple[int, float]]:
        pipe = [self._vector_stage(spec.name, "vector", vector, k), {"$project": {"_id": 1, "s": {"$meta": "vectorSearchScore"}}}]
        return [(d["_id"], float(d["s"])) for d in self.db[spec.name].aggregate(pipe)]

    def doc_vector_search(self, spec, vector, k) -> list[int]:
        return [d for d, _ in self.doc_vector_search_scored(spec, vector, k)]

    def hybrid_search(self, spec, query, vector, k, *, fusion="rrf", rrf_k=60) -> list[int]:
        # $rankFusion is RRF with the constant fixed at 60. $scoreFusion
        # normalises with sigmoid or min-max, not DBSF's mean +/- 3 sd, so DBSF
        # is fused in the harness instead (TUNING.md).
        if fusion != "rrf" or rrf_k != 60:
            raise NotSupported(f"built-in {fusion} (k={rrf_k})")
        prefetch = 4 * k
        pipe = [
            {
                "$rankFusion": {
                    "input": {
                        "pipelines": {
                            "vector": [self._vector_stage(spec.name, "vector", vector, prefetch)],
                            "text": [self._text_stage(query), {"$limit": prefetch}],
                        }
                    }
                }
            },
            {"$limit": k},
            {"$project": {"_id": 1}},
        ]
        return [d["_id"] for d in self.db[spec.name].aggregate(pipe)]

    # schema -------------------------------------------------------------------
    def describe_schema(self) -> SchemaDescription:
        import json

        from bson import json_util

        raw_parts: list[str] = []
        colls = self.db.command({"listCollections": 1, "nameOnly": True})
        raw_parts.append(json_util.dumps(colls))
        trips = 1
        labels: dict[str, dict[str, set[str]]] = {}
        for c in sorted(x["name"] for x in colls["cursor"]["firstBatch"]):
            pipe = [
                {"$sample": {"size": SCHEMA_SAMPLE}},
                {"$project": {"kv": {"$objectToArray": "$$ROOT"}}},
                {"$unwind": "$kv"},
                {"$group": {"_id": {"field": "$kv.k", "type": {"$type": "$kv.v"}}, "n": {"$sum": 1}}},
                {"$sort": {"_id.field": 1}},
            ]
            rows = list(self.db[c].aggregate(pipe))
            trips += 1
            raw_parts.append(json.dumps({"collection": c, "fields": [{"field": r["_id"]["field"], "type": r["_id"]["type"], "count": r["n"]} for r in rows]}))
            fields: dict[str, set[str]] = {}
            for r in rows:
                name = r["_id"]["field"]
                if name == "_id":  # the primary key MongoDB adds to every document
                    continue
                fields.setdefault(name, set()).add(TYPE_MAP.get(r["_id"]["type"], r["_id"]["type"]))
            labels[c] = fields
        raw = "\n".join(raw_parts)
        return SchemaDescription(labels=labels, raw_bytes=len(raw.encode()), round_trips=trips, raw_sample=raw)

    # schema-first (series 2-6) ------------------------------------------------
    # The suite's key is stored as `_id`, the primary key every MongoDB
    # document has; the validator's `_id` property carries the key's name as
    # its `title` annotation, which describe_clean reads back.
    @staticmethod
    def _validator(entity) -> dict[str, Any]:
        props: dict[str, Any] = {"_id": {"bsonType": BSON_TYPES[next(f.type for f in entity.fields if f.name == entity.key)], "title": entity.key}}
        for f in entity.fields:
            if f.name != entity.key:
                props[f.name] = {"bsonType": BSON_TYPES[f.type]}
        required = ["_id"] + [f.name for f in entity.fields if f.required and f.name != entity.key]
        return {"$jsonSchema": {"bsonType": "object", "required": required, "properties": props}}

    def create_schema(self, schema: SchemaDef, enforce: Sequence[str] = ()) -> None:
        # Schema validation with $jsonSchema (bsonType per field, `required`),
        # validationLevel strict and validationAction error, the defaults
        # ("Specify JSON Schema Validation"); uniqueness by a unique index
        # ("Unique Indexes"). All three rules are enforced by the server, so
        # every rule in `enforce` is served; the schema is declared in full
        # either way. MongoDB has no foreign keys: references stay plain fields.
        for e in schema.entities:
            self.db.create_collection(e.name, validator=self._validator(e), validationLevel="strict", validationAction="error")
            for f in e.fields:
                if f.unique and f.name != e.key:
                    self.db[e.name].create_index(f.name, unique=True)
            for f in e.indexes:
                self.db[e.name].create_index(f)

    def _doc(self, entity: str, row: dict[str, Any], key: str = "id") -> dict[str, Any]:
        doc = {"_id": row[key], **{k: v for k, v in row.items() if k != key}}
        for k, v in self._app_defaults.get((self.db.name, entity), {}).items():
            doc.setdefault(k, v)
        return doc

    def insert_record(self, entity: str, row: dict[str, Any]) -> None:
        from pymongo.errors import WriteError

        try:
            self.db[entity].insert_one(self._doc(entity, row))
        except WriteError as e:  # DuplicateKeyError is a WriteError with code 11000
            if e.code in (DOCUMENT_VALIDATION_FAILURE, DUPLICATE_KEY):
                raise Rejected(str(e)[:300]) from e
            raise

    def insert_records(self, entity: str, rows: Sequence[dict[str, Any]], batch_size: int) -> int:
        n = 0
        for chunk in batched(rows, batch_size):
            n += len(self.db[entity].insert_many([self._doc(entity, r) for r in chunk], ordered=False).inserted_ids)
        return n

    def read_record(self, entity: str, key: Any) -> Optional[dict[str, Any]]:
        doc = self.db[entity].find_one({"_id": key})
        if doc is None:
            return None
        doc["id"] = doc.pop("_id")
        return doc

    def delete_records(self, entity: str, keys: Sequence[Any]) -> None:
        for chunk in batched(list(keys), 5_000):
            self.db[entity].delete_many({"_id": {"$in": list(chunk)}})

    def _sampled_fields(self, coll: str) -> tuple[list[dict], str]:
        """The documented inference for a collection without a validator:
        $sample, then (field, $type) pairs; schema_sample documents."""
        import json

        pipe = [
            {"$sample": {"size": SCHEMA_SAMPLE}},
            {"$project": {"kv": {"$objectToArray": "$$ROOT"}}},
            {"$unwind": "$kv"},
            {"$group": {"_id": {"field": "$kv.k", "type": {"$type": "$kv.v"}}}},
        ]
        rows = [r["_id"] for r in self.db[coll].aggregate(pipe)]
        return rows, json.dumps({"collection": coll, "sampled": SCHEMA_SAMPLE, "fields": rows})

    def describe_clean(self) -> SchemaFacts:
        # listCollections returns each collection's options, the validator
        # included; listIndexes per collection gives keys, uniqueness and
        # secondary indexes. Only what those responses say becomes a fact.
        from bson import json_util

        colls = self.db.command({"listCollections": 1, "filter": {"type": "collection"}})
        raw = [json_util.dumps(colls)]
        trips = 1
        facts: set[tuple] = set()
        for c in sorted(colls["cursor"]["firstBatch"], key=lambda x: x["name"]):
            name = c["name"]
            facts.add(("entity", name))
            schema = (c.get("options", {}).get("validator") or {}).get("$jsonSchema")
            key = "_id"
            if schema:
                props = schema.get("properties", {})
                key = props.get("_id", {}).get("title", "_id")
                facts.add(("key", name, key))
                for f, p in props.items():
                    fname = key if f == "_id" else f
                    facts.add(("field", name, fname))
                    t = _suite_type(p.get("bsonType"))
                    if t:
                        facts.add(("type", name, fname, t))
                for f in schema.get("required", []):
                    if f != "_id":
                        facts.add(("required", name, f))
            else:
                rows, text = self._sampled_fields(name)
                trips += 1
                raw.append(text)
                for r in rows:
                    if r["field"] != "_id":
                        facts.add(("field", name, r["field"]))
            idx = self.db.command({"listIndexes": name})
            trips += 1
            raw.append(json_util.dumps(idx))
            for ix in idx["cursor"]["firstBatch"]:
                fields = list(ix["key"])
                if len(fields) != 1 or fields[0] == "_id":
                    continue
                facts.add(("unique" if ix.get("unique") else "index", name, fields[0]))
        text = "\n".join(raw)
        return SchemaFacts(facts=facts, raw_bytes=len(text.encode()), round_trips=trips, raw_sample=text)

    def _schema_of(self, coll: str) -> dict[str, Any]:
        c = self.db.command({"listCollections": 1, "filter": {"name": coll}})["cursor"]["firstBatch"][0]
        return c["options"]["validator"]["$jsonSchema"]

    def _set_validator(self, coll: str, schema: dict[str, Any]) -> None:
        self.db.command({"collMod": coll, "validator": {"$jsonSchema": schema}, "validationLevel": "strict", "validationAction": "error"})

    def change_type(self, entity: str, field: str, new_type: str) -> Support:
        # The validator is changed first (collMod); a strict validator checks
        # the document an update produces, so the converting update passes.
        # Then one server-side updateMany with an aggregation pipeline
        # converts every stored value ($convert, "Updates with Aggregation
        # Pipeline"). Both are single built-in commands.
        schema = self._schema_of(entity)
        schema["properties"][field] = {"bsonType": BSON_TYPES[new_type]}
        self._set_validator(entity, schema)
        to = {"int": "long", "float": "double", "str": "string", "bool": "bool"}[new_type]
        self.db[entity].update_many(
            {field: {"$exists": True, "$not": {"$type": BSON_TYPES[new_type]}}},
            [{"$set": {field: {"$convert": {"input": f"${field}", "to": to}}}}],
        )
        return Support.BUILTIN

    def rename_field(self, entity: str, old: str, new: str) -> Support:
        # updateMany with $rename (server-side), then collMod moves the
        # property in the validator.
        self.db[entity].update_many({old: {"$exists": True}}, {"$rename": {old: new}})
        schema = self._schema_of(entity)
        schema["properties"][new] = schema["properties"].pop(old)
        schema["required"] = [new if f == old else f for f in schema.get("required", [])]
        self._set_validator(entity, schema)
        return Support.BUILTIN

    def add_required_field(self, entity: str, field: FieldDef) -> Support:
        # The application starts writing the default first (MongoDB has no
        # server-side defaults), then one updateMany $set fills the stored
        # documents, then collMod makes the field required in the validator.
        self._app_defaults.setdefault((self.db.name, entity), {})[field.name] = field.default
        self.db[entity].update_many({field.name: {"$exists": False}}, {"$set": {field.name: field.default}})
        schema = self._schema_of(entity)
        schema["properties"][field.name] = {"bsonType": BSON_TYPES[field.type]}
        schema["required"] = list(schema.get("required", [])) + [field.name]
        self._set_validator(entity, schema)
        return Support.BUILTIN

    def create_index(self, entity: str, field: str) -> None:
        # createIndexes on the loaded collection; it returns once the build
        # has committed, and reads and writes interleave with the build except
        # for short exclusive locks at its start and end ("Index Builds on
        # Populated Collections").
        self.db[entity].create_index(field, name=f"{field}_1")

    def index_usable(self, entity: str, field: str) -> bool:
        # Called after create_index returned, so a listed index has committed
        # (listIndexes also lists in-progress builds, hence not polled alone).
        return any(ix["name"] == f"{field}_1" for ix in self.db[entity].list_indexes())

    # write path ---------------------------------------------------------------
    def ingest_json(self, label: str, docs: Sequence[dict], batch_size: int) -> int:
        n = 0
        for chunk in batched(docs, batch_size):
            self.db[label].insert_many([dict(d) for d in chunk], ordered=False)
            n += len(chunk)
        return n

    def _mongod_container(self) -> str:
        project = self.endpoint.get("compose_project", "rbench-mongodb")
        service = self.endpoint.get("mongod_service", "mongod")
        out = subprocess.run(
            ["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}", "--filter", f"label=com.docker.compose.service={service}"],
            capture_output=True, text=True, check=True,
        ).stdout.split()
        if not out:
            raise RuntimeError(f"no running {service} container in {project}")
        return out[0]

    def ingest_csv(self, table: str, path: str, columns: dict[str, str]) -> int:
        # mongoimport runs next to mongod and reads the shared, read-only
        # /bench-data mount, so the file never crosses the client connection.
        from ..datasets import data_dir

        rel = os.path.relpath(os.path.abspath(path), os.path.abspath(data_dir()))
        if rel.startswith(".."):
            raise NotSupported("CSV outside the shared /bench-data directory")
        cmd = [
            "docker", "exec", self._mongod_container(), "mongoimport",
            "--quiet", "--db", self.db.name, "--collection", table,
            "--type", "csv", "--headerline", "--file", f"/bench-data/{rel}",
            "--numInsertionWorkers", str(os.environ.get("DB_CPUS", "8")),
        ]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError(f"mongoimport failed: {r.stderr.strip()[-2000:]}")
        with open(path, encoding="utf-8") as fh:
            return sum(1 for _ in fh) - 1

    def insert_rows(self, table: str, rows: Sequence[dict], batch_size: int) -> int:
        if len(rows) == 1:
            self.db[table].insert_one(dict(rows[0]))
            return 1
        n = 0
        for chunk in batched(rows, batch_size):
            self.db[table].insert_many([dict(r) for r in chunk], ordered=False)
            n += len(chunk)
        return n

    def count(self, table: str) -> int:
        return self.db[table].count_documents({})

    # aggregations -------------------------------------------------------------
    def aggregate(self, q: AggQuery) -> list[dict[str, Any]]:
        pipe: list[dict[str, Any]] = []
        if q.filter is not None:
            pipe.append({"$match": mql_filter(q.filter)})
        distinct = [(n, fld) for n, (fn, fld) in q.aggs.items() if fn == "count_distinct"]
        if distinct:
            if len(q.aggs) != 1 or q.group_by:
                raise NotSupported("count distinct mixed with other aggregates")
            name, fld = distinct[0]
            pipe += [{"$match": {fld: {"$ne": None}}}, {"$group": {"_id": f"${fld}"}}, {"$count": name}]
            rows = list(self.db[q.table].aggregate(pipe))
            return rows or [{name: 0}]
        group: dict[str, Any] = {"_id": {g: f"${g}" for g in q.group_by} if q.group_by else None}
        for name, (fn, fld) in q.aggs.items():
            if fn == "count":
                group[name] = {"$sum": 1} if fld is None else {"$sum": {"$cond": [{"$ne": [f"${fld}", None]}, 1, 0]}}
            elif fn in ("sum", "avg", "min", "max"):
                group[name] = {f"${fn}": f"${fld}"}
            else:
                raise NotSupported(fn)
        pipe.append({"$group": group})
        out = []
        for r in self.db[q.table].aggregate(pipe):
            key = r.pop("_id") or {}
            out.append({**key, **r})
        return out

    # graph --------------------------------------------------------------------
    def load_graph(self, spec: GraphSpec, nodes, edges) -> None:
        # One document per node with its neighbours in an array (both
        # directions for an undirected graph); $graphLookup walks that array.
        adj: dict[int, list[int]] = {}
        for a, b in edges:
            adj.setdefault(a, []).append(b)
            if not spec.directed:
                adj.setdefault(b, []).append(a)
        coll = self.db[spec.node_label]
        for chunk in batched(nodes, 1000):
            coll.insert_many([{"_id": n["node_id"], **n, "knows": adj.get(n["node_id"], [])} for n in chunk], ordered=False)
        coll.create_index("node_id")

    def _reach(self, spec: GraphSpec, start: int, hops: int, extra: Optional[list[dict]] = None) -> list[dict]:
        pipe = [
            {"$match": {"_id": start}},
            {
                "$graphLookup": {
                    "from": spec.node_label,
                    "startWith": "$knows",
                    "connectFromField": "knows",
                    "connectToField": "_id",
                    "maxDepth": hops - 1,
                    "depthField": "depth",
                    "as": "reach",
                }
            },
            {"$unwind": "$reach"},
            {"$replaceRoot": {"newRoot": "$reach"}},
            {"$match": {"_id": {"$ne": start}}},
        ] + (extra or []) + [{"$project": {"_id": 1, "depth": 1}}]
        # allowDiskUse: past 100 MB $graphLookup writes temporary files instead
        # of failing ($graphLookup, Memory); explicit, so it does not depend on
        # the server's allowDiskUseByDefault.
        return list(self.db[spec.node_label].aggregate(pipe, allowDiskUse=True))

    def neighbourhood(self, spec, node_id, hops) -> set[int]:
        return {d["_id"] for d in self._reach(spec, node_id, hops)}

    def filtered_neighbourhood(self, spec, node_id, hops, filter) -> set[int]:
        # The filter applies to the end node (restrictSearchWithMatch would
        # also prune the paths through non-matching nodes).
        return {d["_id"] for d in self._reach(spec, node_id, hops, [{"$match": mql_filter(filter)}])}

    def shortest_path_len(self, spec, a, b, max_hops=6) -> Optional[int]:
        if a == b:
            return 0
        # Bidirectional deepening, all on the server: for each length L the
        # ball of radius ceil(L/2) around a ($graphLookup) is intersected with
        # the ball of radius floor(L/2) around b ($lookup with a pipeline,
        # $setIntersection); the first L that meets is the distance. Ids are
        # grouped after $unwind, so no stage holds looked-up documents
        # (probes/mongodb-shortest-path.py: far faster than one-sided deepening
        # or one lookup to max_hops).
        coll = spec.node_label
        for length in range(1, max_hops + 1):
            ra, rb = (length + 1) // 2, length // 2
            pipe = self._ball(coll, a, ra) + [
                {"$lookup": {"from": coll, "pipeline": self._ball(coll, b, rb), "as": "other"}},
                {"$project": {"hit": {"$gt": [{"$size": {"$setIntersection": [
                    {"$concatArrays": ["$ids", [a]]},
                    {"$concatArrays": [{"$ifNull": [{"$first": "$other.ids"}, []]}, [b]]},
                ]}}, 0]}}},
            ]  # fmt: skip
            rows = list(self.db[coll].aggregate(pipe, allowDiskUse=True))
            if rows and rows[0]["hit"]:
                return length
        return None

    @staticmethod
    def _ball(coll: str, x: int, r: int) -> list[dict]:
        """One document {ids: [...]}: every node within r hops of x."""
        if r == 0:
            return [{"$match": {"_id": x}}, {"$project": {"_id": 0, "ids": {"$literal": []}}}]
        return [
            {"$match": {"_id": x}},
            {"$graphLookup": {"from": coll, "startWith": "$knows", "connectFromField": "knows", "connectToField": "_id", "maxDepth": r - 1, "as": "reach"}},
            {"$unwind": "$reach"},
            {"$group": {"_id": None, "ids": {"$addToSet": "$reach._id"}}},
        ]
