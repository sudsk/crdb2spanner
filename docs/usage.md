# Usage

Everything is driven by one **job YAML** per source database (`source`, `target`, snapshot and CDC locations, apply settings; see `examples/job.local.yaml` and `examples/job.gcp.yaml`). Each command reads it with `-c`, and keeps its artefacts and state in `.local/jobs/<job_id>/` (`mapping.json`, DDL files, `snapshot.json` with T0, changefeed IDs). Commands can be run one at a time and re-run.

Pick the entry point that matches your starting position:

| You want to | Entry point |
|---|---|
| See what a database needs before migrating it | [1. Assess](#1-assess) |
| Migrate a database, creating the Spanner schema (first environment, e.g. DEV) | [2. Full migration](#2-full-migration) |
| Load and replicate into a schema that's already installed (DDL promoted to UAT/PROD, or applied by a DBA pipeline) | [3. Data only](#3-data-only-schema-already-installed) |
| Replicate changes only: the target already holds the data up to a known point in time | [4. CDC only](#4-cdc-only-data-already-loaded) |

Entry points 2–4 then share the same operations: [operating CDC](operations.md#operating-cdc), [cutover](operations.md#cutover) and [re-running and recovery](operations.md#re-running-and-recovery). How each CockroachDB feature without a direct Spanner equivalent is handled: [How incompatibilities are handled](incompatibilities.md).

## 1. Assess

Read-only; nothing is created anywhere.

```bash
crdb2spanner assess -c $CFG       # -> assessment.md / .json: blockers, findings, remedies; catalog.json
crdb2spanner convert -c $CFG      # optional: the DDL and mapping it would generate, to review
# many databases at once
crdb2spanner wave --template examples/wave.template.yaml --databases-file dbs.txt --steps assess,convert
```

## 2. Full migration

The tool generates the Spanner schema from the live CockroachDB catalog and applies it in three phases, each at the point where it's cheapest and safe:

```bash
crdb2spanner assess  -c $CFG
crdb2spanner convert -c $CFG                                   # ddl_tables / ddl_indexes / ddl_post.sql + mapping.json
crdb2spanner schema apply -c $CFG --phase tables               # sequences, tables, keys, shadow tables

crdb2spanner snapshot -c $CFG                                  # picks T0; every table as of T0 (see Snapshot method)
crdb2spanner load     -c $CFG -- <dataflow options>           # Parquet -> Spanner
crdb2spanner validate -c $CFG --as-of <T0>                     # exact compare at T0 (T0 is in snapshot.json)
crdb2spanner schema apply -c $CFG --phase indexes             # after the load: each index built once

crdb2spanner changefeed create -c $CFG                         # one per table, cursor = T0: no gap, no overlap
crdb2spanner replicate -c $CFG --source gcs_notify -- <dataflow options>   # streaming; see Operating CDC
crdb2spanner validate -c $CFG                                  # any time while replicating

# cutover (see Cutover), then
crdb2spanner schema apply -c $CFG --phase post                # foreign keys, CHECK constraints, TTL
```

The Spanner database must already exist, in the PostgreSQL dialect; `schema apply` checks both. `--create-database` optionally creates a missing one. `replicate --source gcs_notify` needs a bucket notification for the job's CDC folder ([GCP runbook A8](gcp-runbook.md#a8-cdc-notification-per-job)).

Foreign keys go in last because the load and CDC write tables in parallel, so a child row can arrive before its parent. The generated DDL files are the ones to promote to other environments (entry point 3).

## 3. Data only (schema already installed)

For an environment where the Spanner schema was applied beforehand, typically the DDL generated in DEV and promoted to UAT/PROD through a DBA pipeline. The tool applies no schema of its own except a small delta.

```bash
crdb2spanner convert -c $CFG        # reads THIS environment's source, builds mapping.json (applies nothing)
crdb2spanner schema check -c $CFG   # mapping vs the live Spanner schema; exit code 1 on blockers
crdb2spanner schema apply -c $CFG --phase delta      # missing shadow tables, DROP of existing foreign keys

crdb2spanner snapshot -c $CFG
crdb2spanner load     -c $CFG -- <dataflow options>
crdb2spanner validate -c $CFG --as-of <T0>
crdb2spanner sequences sync -c $CFG                  # promoted skip ranges -> this environment's values
crdb2spanner changefeed create -c $CFG
crdb2spanner replicate -c $CFG --source gcs_notify -- <dataflow options>

# cutover (see Cutover), then
crdb2spanner schema apply -c $CFG --phase fk_readd   # the foreign keys dropped by the delta
```

- **Use the same job options as the environment that generated the DDL** (`uuid_native`, `rename_columns`, `primary_key_overrides`, `exclude_tables`), so the mapping matches the installed schema.
- **`schema check`** reports, per table:
  - blockers: missing tables or columns, different column types, a different primary key, a `NOT NULL` column the job doesn't write, missing sequences
  - warnings: shorter `varchar` limits, `NOT NULL` where the source allows NULL, foreign keys that must be dropped for the load, sequence skip ranges too small for this source
  - info: secondary indexes already present (the load also writes them, so it's slower)

  It writes `ddl_delta.sql` (apply before loading) and `ddl_fk_readd.sql` (apply after cutover). Foreign keys that aren't in this job's generated DDL are dropped too, and reported so you can add them back from your own DDL.
- **Sequences:** `SKIP RANGE` in promoted DDL was computed from the DEV source. `sequences sync` recomputes it from this environment's current values. Run it after the load and again at cutover.

## 4. CDC only (data already loaded)

For a target that already holds the data as of a known CockroachDB timestamp: loaded by another tool (for example Google's bulk-load template), restored from a backup, or left by an earlier run. Only the changes from that point are replicated.

```bash
crdb2spanner convert -c $CFG                # mapping.json for this source (applies nothing)
crdb2spanner schema check -c $CFG           # target schema matches the mapping; shadow tables, FK drops
crdb2spanner schema apply -c $CFG --phase delta
crdb2spanner changefeed create -c $CFG --cursor <HLC>     # the timestamp the loaded data corresponds to
crdb2spanner replicate -c $CFG --source gcs_notify -- <dataflow options>
crdb2spanner validate -c $CFG
crdb2spanner sequences sync -c $CFG
```

- **The cursor must match the loaded data.** A later cursor loses every change in between, and nothing reports it until `validate` does. An earlier cursor is safe: changes already in the target are applied again, and the newest version of each row still wins.
- **Getting the timestamp:** for an `EXPORT` or `BACKUP` it's the `AS OF SYSTEM TIME` you used; for anything else, take `SELECT cluster_logical_timestamp();` just *before* the load starts reading (the earlier-is-safe rule).
- **The cursor has to be inside the source's garbage-collection window** (`gc.ttlseconds`, often 4 hours or 25 hours); CockroachDB rejects an older one. For a load that took longer, use entry point 3 instead.
- **The loaded keys must match the mapping.** CDC finds rows by the keys this tool would write. That holds when another loader copied key values as-is, but not for keys the tool transforms: tables without a primary key (hidden `rowid`, stored bit-reversed) and renamed or retyped key columns. Check those tables with `validate` before relying on CDC.
- **Strict mode:** replication runs with the shadow tables from `ddl_delta.sql`. They start empty, so the first change to each row is always applied.

## Command reference

```bash
crdb2spanner assess   -c $CFG                                     # catalog.json, assessment.md/.json
crdb2spanner convert  -c $CFG                                     # ddl_tables/indexes/post.sql, mapping.json
crdb2spanner schema apply -c $CFG --phase tables|indexes|post|delta|fk_readd [--create-database]   # optional: create a missing DB
crdb2spanner schema check -c $CFG                                 # existing schema vs mapping -> ddl_delta / ddl_fk_readd
crdb2spanner sequences sync -c $CFG [--dry-run]                   # widen SKIP RANGE to current source values
crdb2spanner snapshot -c $CFG [--t0 <HLC>] [--no-wait] [--timeout S]   # every table as of T0 -> Cloud Storage
crdb2spanner load     -c $CFG [-t T] [-- <beam/dataflow options>]
crdb2spanner changefeed create|list|cancel -c $CFG [-t T] [--cursor <HLC>] [--dry-run]
crdb2spanner replicate -c $CFG [--source files|gcs_notify|pubsub] [--follow] [-t T] [-- <beam/dataflow options>]
crdb2spanner validate -c $CFG [-t T] [--as-of <HLC>]
crdb2spanner count    -c $CFG [-t T] [--estimate]
crdb2spanner truncate-target -c $CFG [-t T] --yes
crdb2spanner status   -c $CFG
crdb2spanner pubsub create|delete|list -c $CFG                    # topics/subscriptions for the Pub/Sub sink
crdb2spanner wave --template <yaml> --databases-file <txt> --steps assess,convert
crdb2spanner dev init-emulator -c $CFG                            # local Spanner emulator instance + database
crdb2spanner init [<folder>]                                      # starter job.yaml
crdb2spanner worker-image build [--local-docker]                  # Dataflow worker image -> Artifact Registry
crdb2spanner version
```

**Runners.** Anything after `--` goes to Beam. On GCP: `--runner DataflowRunner --project P --region R --temp_location gs://... --service_account_email ...`, plus `--subnetwork` / `--no_use_public_ips` as the network needs ([runbook](gcp-runbook.md)). Workers get the code as a wheel built from the installed tool, or from a pre-built image when `C2S_WORKER_IMAGE` is set. Without `--runner`, local batch runs use Beam's FnApiRunner (`C2S_LOCAL_RUNNER=PrismRunner` overrides), and `replicate --follow` polls for new files every few seconds.

## Snapshot method

`snapshot` writes every table as of one timestamp, T0, to `snapshot.export_uri`; `load` reads it from
`snapshot.read_path`. Two methods, set with `snapshot.method` in the job YAML:

| | `changefeed` (default) | `export` |
|---|---|---|
| How | one scan-only changefeed per table: `cursor = T0, initial_scan = 'only'`, all running in parallel | `EXPORT INTO PARQUET ... AS OF SYSTEM TIME T0`, one table after another |
| Files | JSON, the same format as the CDC files (so values convert exactly as in CDC) | Parquet |
| Garbage collection | the changefeed jobs protect T0 while they run | T0 must stay inside `gc.ttlseconds` until the last table has been exported |
| Waiting | `snapshot` waits for every scan to succeed (`--no-wait` to return at once; run `snapshot` again to wait, `--timeout` to give up waiting) | `snapshot` returns when done |
| Column families | not supported (CockroachDB needs `split_column_families`) | supported |
| Status | Tested end to end on GCP; not yet at large volume | Tested end to end in every run so far |

Cockroach Labs says `EXPORT` may be deprecated in future and recommends changefeeds for exporting data,
so `changefeed` is the default. It needs nothing extra: the same `CHANGEFEED` grant, bucket access and
licence as CDC. `load` refuses to start until every scan has finished. Set `snapshot.method: export`
for tables with several column families.
