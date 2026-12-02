# crdbtospanner

**Minimal-downtime migration from CockroachDB to Cloud Spanner (PostgreSQL dialect), built on Python and Dataflow.**

> **Status: v0.1 (alpha).** Assess, convert, snapshot, bulk load, CDC apply and validate are implemented, with 109 unit tests. Tested end to end against CockroachDB v24.3: the torture suite (11 tables, 10 CDC scenarios, failure cases) and the multi-region suite on the Spanner emulator, and the same flow on real GCP (Cloud Storage, Dataflow, Spanner PostgreSQL dialect). Not yet tested: production-scale volumes and throughput, CockroachDB v25.x. See [Test status](#test-status).

## Why this exists

Google Cloud offers a guided, minimal-downtime path for MySQL/PostgreSQL → Spanner, through the Spanner Migration Tool (SMT) with Datastream and Dataflow. **No equivalent exists for CockroachDB.** Datastream has no CockroachDB source, so SMT's live-migration path can't be used as-is.

`crdbtospanner` fills that gap. It works like a "DMS for CockroachDB":

- **Connection profiles** for the CockroachDB source and the Spanner target
- **Migration jobs** that move through the phases *assess → convert → load → replicate → validate → cut over*
- **Reuse of SMT** for schema conversion, and of SMT's session file as the schema-mapping contract
- **Python Apache Beam pipelines on Dataflow** for bulk load, change data capture (CDC) and validation
- **CockroachDB changefeeds** as the CDC source, replacing Datastream
- **No changes to the source database.** The tool reads the source as it is: no primary-key type changes, no added columns, no triggers. CockroachDB-specific constructs (hidden `rowid`, `unique_rowid()`, hash-sharded keys, `REGIONAL BY ROW`, expression indexes) are handled on the Spanner side.

## Install

Install the command once; keep job YAMLs, state and logs in any folder you like.

```bash
pipx install git+https://github.com/sudsk/crdb2spanner      # or: pip install git+https://... in a venv
crdb2spanner version                                        # tool, Python and Beam versions

crdb2spanner init ~/migrations/uat                          # writes a commented job.yaml to fill in
cd ~/migrations/uat
crdb2spanner assess -c job.yaml                             # state and logs: ./.local/jobs/<job_id>/
```

- **Shared VM:** install once for everyone, e.g. `python3 -m venv /opt/crdb2spanner && /opt/crdb2spanner/bin/pip install git+https://github.com/sudsk/crdb2spanner && ln -s /opt/crdb2spanner/bin/crdb2spanner /usr/local/bin/`.
- **Where state goes:** `<work_dir>/<job_id>/` holds the mapping, DDL, `snapshot.json` (T0), `state.json` (changefeed IDs) and `logs/` (one log file per command run). `work_dir` defaults to `./.local/jobs` under the folder you run from; set it in the job YAML, or with `C2S_WORK_DIR`, to keep state elsewhere. Keep this folder: it is how later steps find T0 and the changefeeds.
- **Dataflow workers** get the tool from the installation that submits the job (a wheel built on the fly), or from a pre-built image: `crdb2spanner worker-image build`, then `export C2S_WORKER_IMAGE=<printed URI>`. The workers' Python and Beam versions must match the installation's, which the image tag records.
- Python 3.10+. The repository checkout is only needed to develop the tool or run the test suites below.

## Try it locally (demo and self-test)

Runs the whole flow on one machine against throwaway databases in Docker: a sample CockroachDB and the Spanner emulator. Use it to see how the tool works, or to check a change to the tool before using it on real databases. It costs nothing and touches no GCP resources. For real migrations, see [Usage](#usage) and the [GCP runbook](docs/gcp-runbook.md).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                      # unit + DirectRunner tests, no containers needed
./scripts/local_e2e.sh         # CockroachDB (movr) -> Spanner emulator, full flow + validation
./scripts/e2e_torture.sh       # incompatibilities schema + CDC failure scenarios (tests/e2e/README.md)
./scripts/e2e_multiregion.sh   # 3-region CockroachDB: REGIONAL BY ROW / GLOBAL / BY TABLE
```

See [docs/test-environment.md](docs/test-environment.md) for the machine setup and the sample databases.

## Usage

Everything is driven by one **job YAML** per source database (`source`, `target`, snapshot and CDC locations, apply settings; see `examples/job.local.yaml` and `examples/job.gcp.yaml`). Each command reads it with `-c`, and keeps its artefacts and state in `.local/jobs/<job_id>/` (`mapping.json`, DDL files, `snapshot.json` with T0, changefeed IDs). Commands can be run one at a time and re-run.

Pick the entry point that matches your starting position:

| You want to | Entry point |
|---|---|
| See what a database needs before migrating it | [1. Assess](#1-assess) |
| Migrate a database, creating the Spanner schema (first environment, e.g. DEV) | [2. Full migration](#2-full-migration) |
| Load and replicate into a schema that's already installed (DDL promoted to UAT/PROD, or applied by a DBA pipeline) | [3. Data only](#3-data-only-schema-already-installed) |
| Replicate changes only: the target already holds the data up to a known point in time | [4. CDC only](#4-cdc-only-data-already-loaded) |

Entry points 2–4 then share the same operations: [operating CDC](#operating-cdc), [cutover](#cutover) and [re-running and recovery](#re-running-and-recovery). How each CockroachDB feature without a direct Spanner equivalent is handled: [How incompatibilities are handled](#how-incompatibilities-are-handled).

### 1. Assess

Read-only; nothing is created anywhere.

```bash
crdb2spanner assess -c $CFG       # -> assessment.md / .json: blockers, findings, remedies; catalog.json
crdb2spanner convert -c $CFG      # optional: the DDL and mapping it would generate, to review
# many databases at once
crdb2spanner wave --template examples/wave.template.yaml --databases-file dbs.txt --steps assess,convert
```

### 2. Full migration

The tool generates the Spanner schema from the live CockroachDB catalog and applies it in three phases, each at the point where it's cheapest and safe:

```bash
crdb2spanner assess  -c $CFG
crdb2spanner convert -c $CFG                                   # ddl_tables / ddl_indexes / ddl_post.sql + mapping.json
crdb2spanner schema apply -c $CFG --phase tables --create-database   # sequences, tables, keys, shadow tables

crdb2spanner snapshot -c $CFG                                  # picks T0; EXPORT ... AS OF SYSTEM TIME T0
crdb2spanner load     -c $CFG -- <dataflow options>           # Parquet -> Spanner
crdb2spanner validate -c $CFG --as-of <T0>                     # exact compare at T0 (T0 is in snapshot.json)
crdb2spanner schema apply -c $CFG --phase indexes             # after the load: each index built once

crdb2spanner changefeed create -c $CFG                         # one per table, cursor = T0: no gap, no overlap
crdb2spanner replicate -c $CFG --source gcs_notify -- <dataflow options>   # streaming; see Operating CDC
crdb2spanner validate -c $CFG                                  # any time while replicating

# cutover (see Cutover), then
crdb2spanner schema apply -c $CFG --phase post                # foreign keys, CHECK constraints, TTL
```

Foreign keys go in last because the load and CDC write tables in parallel, so a child row can arrive before its parent. The generated DDL files are the ones to promote to other environments (entry point 3).

### 3. Data only (schema already installed)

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

### 4. CDC only (data already loaded)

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

### How incompatibilities are handled

What the tool does when a CockroachDB feature has no direct Spanner equivalent. `assess` reports each case it finds; `convert` applies the handling below. Per-type detail is in [docs/type-mapping.md](docs/type-mapping.md); replication behaviour (replays, out-of-order files, bad messages, source schema changes) is under [Operating CDC](#operating-cdc).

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

## Operations

### Operating CDC

`changefeed create` starts one CockroachDB changefeed per table at `cursor = T0` (`WITH diff` for tables keyed by a natural key). `replicate` applies the changes to Spanner:

| `--source` | Reads | Use |
|---|---|---|
| `gcs_notify` | Changefeed files in Cloud Storage, announced by bucket notifications on one Pub/Sub subscription (`cdc.notify_subscription`) | Dataflow streaming. The usual choice on GCP |
| `files` | Changefeed files (`gs://` or a local directory). Without `--follow`: one batch pass over what exists. With `--follow`: keeps picking up new files | Locally, `--follow` polls every few seconds; on Dataflow it is a streaming job |
| `pubsub` | One Pub/Sub topic per table (changefeed sink `gcpubsub://`) | When the changefeeds write to Pub/Sub instead of files |

- **Safe to replay and restart.** In strict mode (default), the newest change per row wins on the CockroachDB timestamp, and that's recorded in Spanner, so files can be read again, out of order, or after a crash or restart without harm.
- **Lag:** `crdb2spanner changefeed list -c $CFG` shows each changefeed's lag; `validate` shows whether Spanner has caught up.
- **Pause / resume:** on CockroachDB, `PAUSE JOB <id>` / `RESUME JOB <id>` (IDs from `changefeed list`). Changes made meanwhile are emitted on resume. Stop the Dataflow job with **drain**, not cancel, to finish in-flight work.
- **Bad messages** go to the dead-letter queue (`apply.dlq_path`); replication carries on.
- **Source schema change:** the affected changefeed stops (`schema_change_policy=stop`), the others keep running. Apply the equivalent change on Spanner, then restart that table from where it stopped:
  ```bash
  crdb2spanner changefeed cancel -c $CFG -t <table>
  crdb2spanner changefeed create -c $CFG -t <table> --cursor <high_water_timestamp>   # SHOW CHANGEFEED JOB <id>
  ```

### Cutover

1. Stop application writes to CockroachDB.
2. Note the freeze point: `SELECT cluster_logical_timestamp();` on CockroachDB.
3. Wait until every changefeed's lag is near zero (`changefeed list`) and the replicate job has no backlog.
4. `crdb2spanner validate -c $CFG --as-of <freeze point>` until every table is `OK`.
5. `crdb2spanner sequences sync -c $CFG`: skip ranges from the final source values.
6. Drain the replicate job; cancel the changefeeds (`changefeed cancel`).
7. Switch the application to Spanner.
8. `schema apply --phase post` (full migration) or `--phase fk_readd` (data only, CDC only).

Downtime is the write freeze in steps 1–7, usually minutes.

### Re-running and recovery

```bash
crdb2spanner changefeed cancel -c $CFG [-t <table>]          # stop changefeeds (all or some tables)
crdb2spanner truncate-target   -c $CFG [-t <table>] --yes    # empty Spanner tables (and their shadow tables)
crdb2spanner count             -c $CFG [-t <table>]          # source vs target row counts
crdb2spanner status            -c $CFG                       # job phase, T0, changefeeds
```

- **Start again:** cancel the changefeeds, `truncate-target`, then `snapshot` (new T0), `load`, `changefeed create`.
- **One table:** limit the job to it with `tables: [<table>]` in the job YAML (`snapshot` and `load` follow the YAML; most other commands also take `-t`), then the same sequence.
- A snapshot must be taken and its changefeeds created within the source's garbage-collection window (`gc.ttlseconds`); `snapshot` warns when it is short.

## Command reference

```bash
crdb2spanner assess   -c $CFG                                     # catalog.json, assessment.md/.json
crdb2spanner convert  -c $CFG                                     # ddl_tables/indexes/post.sql, mapping.json
crdb2spanner schema apply -c $CFG --phase tables|indexes|post|delta|fk_readd [--create-database]
crdb2spanner schema check -c $CFG                                 # existing schema vs mapping -> ddl_delta / ddl_fk_readd
crdb2spanner sequences sync -c $CFG [--dry-run]                   # widen SKIP RANGE to current source values
crdb2spanner snapshot -c $CFG [--t0 <HLC>]                        # EXPORT AS OF SYSTEM TIME T0 -> Parquet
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

**Runners.** Anything after `--` goes to Beam. On GCP: `--runner DataflowRunner --project P --region R --temp_location gs://... --service_account_email ...`, plus `--subnetwork` / `--no_use_public_ips` as the network needs ([runbook](docs/gcp-runbook.md)). Workers get the code as a wheel built from the installed tool, or from a pre-built image when `C2S_WORKER_IMAGE` is set. Without `--runner`, local batch runs use Beam's FnApiRunner (`C2S_LOCAL_RUNNER=PrismRunner` overrides), and `replicate --follow` polls for new files every few seconds.

## Prerequisites

- CockroachDB **v23.1+** (tested: v24.3) with `kv.rangefeed.enabled = true`, and changefeed licensing in place.
- A **read-only** migration user: `SELECT`, `CHANGEFEED` and `EXTERNALIOIMPLICITACCESS`, no `CREATE` ([exact grants](docs/gcp-runbook.md#source-cockroachdb-user-least-privilege)).
- Network egress from CockroachDB to Cloud Storage (changefeeds and `EXPORT` push data out). Dataflow never connects to CockroachDB ([network paths](docs/gcp-runbook.md#network-paths)).
- A Spanner instance with a **PostgreSQL-dialect** database.
- A GCP project with Dataflow, Pub/Sub and Cloud Storage enabled, plus service accounts and roles (`scripts/gcp_setup.sh`, [Spanner roles](docs/gcp-runbook.md#spanner-roles)).
- No source schema changes are required. Tables without a primary key (hidden `rowid`) are migrated with a bit-reversed key on Spanner, or with a natural key set in `primary_key_overrides`. Tables that use `diff`-dependent features (natural-key overrides) need their changefeed created `WITH diff`, which `changefeed create` does automatically.

## Known limitations (v0.1)

- One CockroachDB database → one Spanner database per job (use `wave` for many). `REGIONAL BY ROW` keeps the region as an ordinary column; Spanner placement policy is a per-case design decision.
- Foreign keys, CHECK constraints and TTL policies are added **after** cutover (`--phase post`), not during load and CDC. Strict interleaving isn't generated.
- Column families have no Spanner equivalent and are flattened; very wide tables with large families are flagged by `assess`.
- Spanner can't index `jsonb`, `numeric`, `real` or array columns. Such indexes are skipped and reported by `convert`.
- Schema changes on the source during replication aren't propagated automatically. They need a pause-and-apply procedure.

## Repository layout

```
crdbtospanner/
├── README.md · ARCHITECTURE.md · PROVENANCE.md
├── docker-compose.yml           # CockroachDB + movr, Spanner emulator, Pub/Sub emulator
├── docs/
│   ├── test-environment.md
│   └── type-mapping.md
├── examples/                    # job.local.yaml, job.gcp.yaml, wave.template.yaml
├── scripts/                     # local_e2e.sh, e2e_torture.sh, e2e_multiregion.sh, replay_to_pubsub.py
├── src/crdb2spanner/
│   ├── cli/main.py              # Typer CLI
│   ├── config.py
│   ├── control/                 # job state, Pub/Sub admin, waves
│   ├── crdb/                    # catalog introspection, changefeeds, snapshot
│   ├── assess/                  # rules + report
│   ├── schema/                  # type map, value transforms, converter, mapping, SMT bridge
│   ├── spanner/                 # PG-dialect DB create, DDL apply, counts, truncate
│   ├── pipelines/
│   │   ├── bulk_load.py         # Beam batch: Parquet -> Spanner
│   │   ├── cdc_apply.py         # Beam batch/streaming: changefeed -> Spanner
│   │   └── common/              # envelope/HLC, LWW DoFn, ops, Spanner sink, DLQ
│   ├── validate/compare.py
│   ├── packaging.py             # wheel of the installed tool for Dataflow; worker image build
│   └── resources/               # job.yaml template (init), Dockerfile.worker
├── templates/                   # Dataflow Flex Template scaffold
└── tests/                       # pytest (unit + Beam) and e2e/ (torture + multi-region suites)
```

## Test status

`scripts/e2e_torture.sh` builds a schema of 11 tables designed to break a migration. It loads it, runs 10 CDC scenarios and validates source against target after every step (details in [tests/e2e/README.md](tests/e2e/README.md)).

| Step | State |
|---|---|
| Seed, assessment (all expected findings), convert checks, schema apply on the emulator (uuid, bit-reversed sequences, generated columns) | Passing |
| Bulk load + validation as of T0 | Passing, all 11 tables exact |
| CDC scenarios 01–10, duplicate replay, pause/resume, poison message → DLQ, schema change stops the changefeed | Passing, all 11 tables exact after every scenario |
| Secondary indexes, post-cutover FKs + CHECK constraints | Passing |
| Streaming apply (`--follow`) killed and restarted mid-load | Passing |
| Data only (`e2e_torture.sh` step 3b): schema applied beforehand from promoted DDL, `convert`, `schema check` (0 blockers), delta (FK drops), load + validation, `sequences sync` (3 sequences widened), FK re-add | Passing |
| Probes: geospatial | Passing (changefeed GeoJSON converted to the EWKB that `EXPORT` writes) |
| Probes: column families | Known gap: CockroachDB requires `split_column_families`, which emits one partial event per family |
| Multi-region (`scripts/e2e_multiregion.sh`): 3 regions, `REGIONAL BY ROW` / `GLOBAL` / `REGIONAL BY TABLE`, rows moving region | Passing |
| Real Spanner + Dataflow (`scripts/e2e_gcp.sh`, [docs/gcp-runbook.md](docs/gcp-runbook.md)) | Passing on a Spanner free trial instance: schema (all 31 DDL statements, incl. native `uuid`, bit-reversed sequences, generated columns); `EXPORT` to Cloud Storage; Dataflow bulk load; streaming CDC (changefeeds → Cloud Storage → bucket notifications → streaming Dataflow → Spanner) validated exact on all 11 tables after each of scenarios 01, 02, 03, 05, 06, 07, 10 (converged in 30 s; 210 s for the 20,000-row transaction); secondary indexes; FKs, CHECK and TTL after cutover |
| Data only on real Spanner + Dataflow (`tests/e2e/job.torture-uat.gcp.yaml`) | Passing: promoted DDL installed first, `schema check` (caught drift against an out-of-date DDL; 0 blockers once regenerated), FK drop, Dataflow bulk load validated exact at T0, `sequences sync`, streaming CDC validated exact; Dataflow workers on the pre-built image |

## Implementation status

| Area | Module | Status |
|---|---|---|
| Job config (YAML, env/Secret Manager) | `config.py` | Implemented |
| Catalog introspection | `crdb/catalog.py` | Implemented, passing in e2e |
| Assessment report | `assess/rules.py` | Implemented (initial rule set) |
| Schema conversion → PG DDL + mapping | `schema/converter.py`, `types.py`, `values.py` | Implemented, unit-tested |
| SMT bridge (CockroachDB DDL → PG DDL for SMT) | `schema/smt_bridge.py` | Implemented; importing into SMT not yet checked |
| SMT session file → mapping import | - | Not built |
| Snapshot (`EXPORT ... AS OF SYSTEM TIME`) | `crdb/snapshot.py` | Implemented |
| Changefeed create/list/cancel | `crdb/changefeed.py` | Implemented |
| Bulk load (Beam) | `pipelines/bulk_load.py` | Implemented |
| CDC apply (Beam, Pub/Sub or files; LWW; strict/fast) | `pipelines/cdc_apply.py`, `pipelines/common/*` | Implemented, convergence-tested with shuffled and duplicated events |
| Validation (counts + bucketed hashes) | `validate/compare.py` | Implemented (single process) |
| Mutation-aware commits, commit delay/timeout, transaction tags | `pipelines/common/spanner_sink.py` | Implemented |
| Multi-region sources (`REGIONAL BY ROW` region kept as a column, region moves) | `schema/converter.py`, `scripts/e2e_multiregion.sh` | Implemented, passing in e2e |
| Spanner client wire format: BYTES as base64 (decoded on read), `numeric` as exact text (any scale, NaN) | `schema/values.py` (`wire`, `from_wire`) | Implemented |
| Pub/Sub admin, `count`, `truncate-target` | `control/pubsub_admin.py`, `spanner/data.py` | Implemented |
| Identifier renames, database-wide names, sequences, `unique_rowid()` → sequence defaults, native `uuid`, expression / duplicate indexes, CHECK, TTL, natural-key overrides | `schema/converter.py` | Implemented, passing in e2e |
| Many databases at once (`wave`) | `control/wave.py`, `examples/wave.template.yaml` | Implemented |
| Data only into an installed schema: `schema check` (mapping vs live Spanner), `ddl_delta.sql` / `ddl_fk_readd.sql` | `spanner/check.py` | Passing (unit tests and `e2e_torture.sh` step 3b) |
| `sequences sync`: skip ranges from the current source values (cutover, promoted schemas) | `spanner/sequences.py` | Passing (unit tests and `e2e_torture.sh` step 3b) |
| Cutover gating (watermarks, lag thresholds), metadata DB, dashboards, Terraform | - | Not built |
| Pre-built Dataflow worker image (workers without PyPI access) | `crdb2spanner worker-image build`, `resources/Dockerfile.worker`, `C2S_WORKER_IMAGE` | Working on GCP (built with local docker, Dataflow jobs ran on it). Now built from the installed tool instead of the checkout: not yet re-run on GCP |\n| Installable command (`pipx install`, `init`, per-command logs, `C2S_WORK_DIR`) | `packaging.py`, `resources/job.yaml` | Unit-tested; installed from a wheel and run outside the checkout. Not yet used for a GCP run |
| Flex Templates | `templates/Dockerfile`, `templates/flex_main.py` | Scaffold, not yet exercised |

## Licensing and provenance

Licensed under the [Apache License 2.0](LICENSE). See also [NOTICE](NOTICE).

This project is built from public CockroachDB, Spanner, Dataflow and Apache Beam documentation, and from Apache-2.0 Google components (SMT, DataflowTemplates, DVT, PGAdapter). See [PROVENANCE.md](PROVENANCE.md).

## Why Python

The work is I/O-bound: CockroachDB export and changefeed emission, reading Cloud Storage files and Spanner commit latency. Throughput comes from parallel commits across Dataflow workers and shards, and from Spanner node count, not from per-row CPU. The Beam Python SDK also has the more mature Dataflow features (Flex Templates, streaming, stateful processing). If a table turns out to be CPU-bound, raise `num_shards` and the worker count, or vectorise the hot transform with pyarrow.

## Comparison with storj/spanner-migration

While looking for existing CockroachDB → Spanner tooling we found [storj/spanner-migration](https://github.com/storj/spanner-migration) (Go, AGPL-3.0), which one company built to move its own CockroachDB databases to Spanner. It is a separate, independent project; this table compares the two as documented, based on its public repository as of its last commit (April 2025).

| | storj/spanner-migration | crdb2spanner |
|---|---|---|
| Language / runtime | Go, one process per table | Python, Apache Beam on Dataflow |
| Licence | AGPL-3.0 | Apache-2.0 |
| Target dialect | GoogleSQL | PostgreSQL |
| Scope | Built for one company's databases: table list, type changes and expected schema differences are built in | Any database, driven by job YAML; `wave` runs many databases |
| Assessment | None | `assess`: incompatibility report with severities and remedies |
| Schema conversion | Hand-written DDL for its own tables | Generated from the live catalog (`convert`) |
| Initial load | Changefeed initial scan through Pub/Sub | `EXPORT … AS OF SYSTEM TIME T0` to Parquet, Dataflow bulk load, CDC from `cursor = T0` |
| CDC transport | Pub/Sub topic per table | Cloud Storage files + bucket notifications (`gcs_notify`), Pub/Sub, or local files |
| Ordering guard | Newest timestamp per key, kept in memory (lost on restart) | Newest HLC per row in Spanner shadow tables (survives restarts) |
| Bad messages | Invalid message or checkpoint stops the process; a failing batch is retried whole | Dead-letter queue; the rest of the batch commits |
| Commit size | Fixed batch size | Batches split by mutation count, including index entries (80,000 limit) |
| Types beyond integers, floats, bytes, JSON | Passed through unchanged | Typed conversion per column (NUMERIC, arrays, INET, intervals, timestamps, UUID, geospatial, ...) |
| CockroachDB features | Hidden `rowid`, `unique_rowid()` / sequences, partial indexes | Also hash-sharded keys, `REGIONAL BY ROW` (incl. rows moving region), expression indexes, ENUM, TTL, CHECK, name collisions, UUID-native keys |
| Source changes | One deliberate column type change for its own schema | None |
| Validation | Counts; full key-ordered diff with per-column detail; random sampling; mismatch CSV + revalidation; cross-engine schema diff | Counts; order-independent bucketed hashes at an exact HLC with drill-down to keys and columns. Schema and aggregate checks: Google's Data Validation Tool (DVT) |
| Operator tooling | Live backlog metric, message peek, Pub/Sub purge | Changefeed lag, `status`, Dataflow metrics, GCP setup/teardown scripts |
| Performance / scaling | One Go process per table; parallel writers inside it (24 by default), 2,500-row batches, up to 300 ms commit delay; scale = more processes | One Dataflow job for all tables; workers autoscale; parallelism = `num_shards` commit streams, mutation-aware batches, configurable commit delay; bulk load reads Parquet files in parallel instead of streaming every row through Pub/Sub. Not yet benchmarked: functional runs only so far (Spanner free trial instance) |
