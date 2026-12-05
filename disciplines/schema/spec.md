# Area 5: Schema operations

The area tests both kinds of strength: what schemaless stores do well (taking data whose shape drifts, and describing what they hold) and what schema-first systems do well (enforcing a declared schema, describing a clean relational or graph schema completely, changing a populated schema safely, building indexes on loaded data). Six series with equal standing; each is placed on its own and there is no blended schema score (METHOD.md §6).

## Datasets

All deterministic and seeded (`rbench/datasets/synthetic.py`, `rbench/datasets/schemas.py`), so every system gets the same records.

| Series | Data | smoke | dev | full |
|---|---|---|---|---|
| 1 Drift tolerance | nested customer documents whose shape drifts (a numeric id becomes a string, a field is renamed, late optional fields) | 200 | 10,000 | 50,000 |
| 2 Schema enforcement | `Account`: integer `age`, required and unique `email`; valid rows, then violating rows per rule | 200 valid, 20 violating | 1,000, 200 | 10,000, 1,000 |
| 3 Clean schema description | a six-entity commerce schema (Customer, Address, Product, Order, OrderItem, Review) with keys, six foreign keys or relationship types, required and unique fields and three secondary indexes | 1,000 records | 10,000 | 100,000 |
| 4 Changing a populated schema | `Member` (id, name, city, signup_year) | 2,000 rows | 1,000,000 | 10,000,000 |
| 5 Describe at scale | 50 labels × 10 fields = 500 fields, string, integer, float and boolean | 40 per label | 2,000 per label | 20,000 per label |
| 6 Index lifecycle | the series-4 table, an index on `city` | 2,000 rows | 1,000,000 | 10,000,000 |

## What is measured

1. **Drift tolerance.** Load the drifting documents however the system models them, then describe them with its best introspection, called the way an agent would. Scored: field recall and precision on the root entity, type accuracy (a drifted field must report every type it holds), latency; response bytes, tokens (tiktoken `o200k_base` when installed, else bytes/4, labelled) and round trips are shown. Also the time to make a new field writable and its first write.
2. **Schema enforcement**, one series per rule (`type`, `required`, `unique`). Declare the rule with the system's documented mechanism, load the valid rows, then write each violating row on its own. The oracle checks that every valid write was accepted and every violating write rejected; a series that lets one through is **wrong**. Measured: valid rows/s under the declared schema, rejection p50/p99, valid single-write p50. A system that cannot enforce a rule is **not supported** for that rule, never fast.
3. **Clean schema description.** Declare and load the commerce schema, then describe it. The description is turned into canonical facts (entity, field, type, key, required, unique, index, relation with its source field and target) from the system's own response only, and scored against the ground truth: fact precision, recall and F1 (every fact counts once), with F1 per fact kind shown. Latency placed; bytes, tokens and round trips shown.
4. **Changing a populated schema**, one series per change: a type change (`signup_year` integer → string, converting stored values), a rename (`city` → `town`), and adding a required field with a default (`tier`, default `basic`). Measured: the time until the change is complete, and **availability** during it: a second connection sends one point read and one insert every 50 ms, and availability is the share served (an error or a request over the 60 s timeout is a failure). Afterwards 1,000 sampled records are read back and checked (the converted value, the new name only, the default). A change must finish within the settle limit (600 s at smoke and dev, 7,200 s at full; METHOD.md §1): an emulated change that the harness drives stops there, and a change past it is an error of its series. After every change and index build the probe's own inserts are deleted (not measured; `probe_rows_written`), so each series runs on the loaded row count whatever the speed of the one before it; a system without a delete-by-key route keeps them, and the number is recorded with the series (`probe_rows_left`). Both the time and the availability are placed; a blocking change keeps its place and the availability shows the block. Every change uses the system's documented route, including a schemaless system's bulk update: it is labelled **built-in** when the server does the work in documented commands (an `ALTER`, an `UPDATE` or `updateMany`, a reindex), and **emulated** when the harness drives it record by record or batch by batch (a backfill). "Not supported" is only for a change with no documented route. Adding a required field is built-in only when the system ends up requiring the field (or filling its default) for later writes too; a system that can fill the stored records but not require the field is labelled emulated.
5. **Describe at scale.** Load the 500-field set with the system's document route and describe it. Scored: field recall and type accuracy over every label, latency; bytes and tokens shown. Sampled introspection (for example MongoDB's `$sample`) is scored for what it misses, and the sample size is recorded.
6. **Index lifecycle.** Create a secondary index on the loaded table: the time until it is usable (its status is ready, or the planner uses it), and availability during the build, probed as in series 4.

## How the harness runs it

- **Routes:** each system uses its documented best route for every series; no straw men. Every route, with the vendor documentation, is in the system's `TUNING.md`.
- **Adapter contract:** `create_schema`, `insert_record` (raises `Rejected` for a schema violation), `insert_records`, `read_record`, `delete_records` (unmeasured: removes the probe's inserts), `describe_clean`, `change_type`, `rename_field`, `add_required_field`, `create_index`, `index_usable` (`rbench/adapters/base.py`), plus `ingest_json` and `describe_schema` for series 1 and 5.
- **Code:** `rbench/disciplines/schema.py` (series 1), `rbench/disciplines/schema_first.py` (series 2–6).

## Details that need care

- Weaviate: auto-schema on (its default) for the drift series, off for the schema-first series.
- Milvus is schema-first by design; its dynamic field (`enable_dynamic_field`) is the drift route.
- Neo4j Community has unique constraints; property type and existence constraints are Enterprise-only, so those rules are not supported there.
- A system whose schema change is asynchronous (a ClickHouse mutation, an Elasticsearch reindex) is timed until the change is complete, not until the command returns.
