# Comparison with storj/spanner-migration

While looking for existing CockroachDB → Spanner tooling we found [storj/spanner-migration](https://github.com/storj/spanner-migration) (Go, AGPL-3.0), which one company built to move its own CockroachDB databases to Spanner. It is a separate, independent project; this table compares the two as documented, based on its public repository as of its last commit (April 2025).

| | storj/spanner-migration | crdb2spanner |
|---|---|---|
| Language / runtime | Go, one process per table | Python, Apache Beam on Dataflow |
| Licence | AGPL-3.0 | Apache-2.0 |
| Target dialect | GoogleSQL | PostgreSQL |
| Scope | Built for one company's databases: table list, type changes and expected schema differences are built in | Any database, driven by job YAML; `wave` runs many databases |
| Assessment | None | `assess`: incompatibility report with severities and remedies |
| Schema conversion | Hand-written DDL for its own tables | Generated from the live catalog (`convert`) |
| Initial load | Changefeed initial scan through Pub/Sub | Scan-only changefeeds as of T0 (`cursor = T0, initial_scan = 'only'`) write JSON files to Cloud Storage (or `EXPORT … AS OF SYSTEM TIME T0` to Parquet); Dataflow bulk load; CDC from `cursor = T0` |
| CDC transport | Pub/Sub topic per table | Cloud Storage files + bucket notifications (`gcs_notify`), Pub/Sub, or local files |
| Ordering guard | Newest timestamp per key, kept in memory (lost on restart) | Newest HLC per row in Spanner shadow tables (survives restarts) |
| Bad messages | Invalid message or checkpoint stops the process; a failing batch is retried whole | Dead-letter queue; the rest of the batch commits |
| Commit size | Fixed batch size | Batches split by mutation count, including index entries (80,000 limit) |
| Types beyond integers, floats, bytes, JSON | Passed through unchanged | Typed conversion per column (NUMERIC, arrays, INET, intervals, timestamps, UUID, geospatial, ...) |
| CockroachDB features | Hidden `rowid`, `unique_rowid()` / sequences, partial indexes | Also hash-sharded keys, `REGIONAL BY ROW` (incl. rows moving region), expression indexes, ENUM, TTL, CHECK, name collisions, UUID-native keys |
| Source changes | One deliberate column type change for its own schema | None |
| Validation | Counts; full key-ordered diff with per-column detail; random sampling; mismatch CSV + revalidation; cross-engine schema diff | Counts; order-independent bucketed hashes at an exact HLC with drill-down to keys and columns. Schema and aggregate checks: Google's Data Validation Tool (DVT) |
| Operator tooling | Live backlog metric, message peek, Pub/Sub purge | Changefeed lag, `status`, Dataflow metrics, GCP setup/teardown scripts |
| Performance / scaling | One Go process per table; parallel writers inside it (24 by default), 2,500-row batches, up to 300 ms commit delay; scale = more processes | One Dataflow job for all tables; workers autoscale; parallelism = `num_shards` commit streams, mutation-aware batches, configurable commit delay; bulk load reads the snapshot files in parallel instead of streaming every row through Pub/Sub. Measured on GCP ([perf test](perf-test.md)): 10M rows scanned in 7.5 min and loaded in 23 min into one Spanner node (1,000 processing units), counts matching at T0; CDC applied ~490 rows/s of updates, catching up within 5 min of writes stopping |
