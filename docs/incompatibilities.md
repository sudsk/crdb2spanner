# How incompatibilities are handled

What the tool does when a CockroachDB feature has no direct Spanner equivalent. `assess` reports each case it finds; `convert` applies the handling below. Per-type detail is in [docs/type-mapping.md](type-mapping.md); replication behaviour (replays, out-of-order files, bad messages, source schema changes) is under [Operating CDC](operations.md#operating-cdc).

| Area | Case | Handling |
|---|---|---|
| Keys | No primary key at all | Blocker in `assess`: add a key at source, or set `primary_key_overrides` |
| Keys | Hidden `rowid` key (table declared without a primary key) | No source change: `rowid` becomes the Spanner key column, existing values bit-reversed, new rows from a bit-reversed sequence. Or set `primary_key_overrides` to a natural key |
| Keys | `primary_key_overrides` (natural key instead of the source key) | `assess` counts duplicates and NULLs in the chosen columns (blocker if any). The changefeed is created `WITH diff`, so updates and deletes find the row by its natural key |
| Keys | `unique_rowid()` key default (monotonic) | Bit-reversed sequence that skips the existing id range, avoiding write hotspots. New ids are no longer increasing (application impact if ids are ordered or exposed) |
| Keys | Hash-sharded key or index | Shard column dropped; Spanner distributes keys itself |
| Keys | `UUID` | Native `uuid`, or `varchar(36)` with `uuid_native: false` |
| Sequences | `nextval()` defaults | Bit-reversed sequence with `SKIP RANGE` past the current source values (at least 1 billion, or 100 × the last value) |
| Sequences | `INCREMENT` other than 1 | Flagged: Spanner sequences have no fixed step, so ORM settings such as `allocationSize` must be 1 |
| Sequences | Source values moved on since `convert`, or DDL promoted from another environment | `sequences sync` recomputes the skip ranges from the current source values; it only ever widens them |
| Types | `INT2`, `INT4` | Widened to `bigint` |
| Types | `DECIMAL(p,s)` | `numeric` (precision and scale not enforced); values sent as text, so nothing is rounded |
| Types | `TIMESTAMP` without time zone | `timestamptz`, assuming UTC |
| Types | `TIME`, `TIMETZ`, `INTERVAL`, `BIT`, `VARBIT`, `TSVECTOR` | Stored as text |
| Types | `INET` | Text, normalised (host addresses without `/32` or `/128`) |
| Types | `ENUM`, collated strings | `varchar` |
| Types | `GEOMETRY`, `GEOGRAPHY` | EWKB hex text; changefeed GeoJSON converted to the same EWKB |
| Types | `CHAR(n)` | `varchar(n)`; padding not kept |
| Types | Arrays | Spanner arrays of the mapped element type |
| Columns | Name not valid in Spanner (e.g. starting with `_`) | Renamed (default rule, or `rename_columns`); application queries must follow |
| Columns | Reserved words, mixed-case names | Quoted |
| Columns | `STORED` computed column | Migrated as a plain column holding the computed values |
| Columns | `VIRTUAL` computed column | Not migrated; recreate it as a Spanner generated column or compute it in the application |
| Indexes | Duplicate index, copy of the primary key, or covered by a unique index | Skipped |
| Indexes | Expression index | Stored generated column + index on it |
| Indexes | Partial index | Created without the predicate, and reported |
| Indexes | Inverted index | Skipped; use a Spanner search index |
| Indexes | Index on `jsonb`, `numeric`, `real` or array columns | Skipped (Spanner can't index them) and reported |
| Indexes | All secondary indexes | Built after the bulk load (`--phase indexes`), so each is built once |
| Constraints | Foreign keys | Added after cutover (`--phase post`). Data only: existing FKs dropped before the load and added back after (`--phase fk_readd`). FKs to unique non-key columns supported |
| Constraints | CHECK constraints | Added after cutover, with CockroachDB casts translated |
| Table options | Row-level TTL | Spanner row deletion policy where the expression translates (needs a `timestamptz` column), otherwise reported. Source TTL deletes are replicated unless `ttl_disable_changefeed_replication` is set at source |
| Table options | `REGIONAL BY ROW`, `GLOBAL`, `REGIONAL BY TABLE` | Region kept as an ordinary column; Spanner placement (multi-region config, leaders, read replicas) is a design decision that `assess` flags |
| Table options | Column families | Known gap: exclude the table for now |
