# crdb2spanner

[![tests](https://github.com/sudsk/crdb2spanner/actions/workflows/tests.yml/badge.svg)](https://github.com/sudsk/crdb2spanner/actions/workflows/tests.yml)
[![python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![status](https://img.shields.io/badge/status-alpha-orange)](docs/status.md)
[![source](https://img.shields.io/badge/source-CockroachDB%20v24.3-6933FF?logo=cockroachlabs&logoColor=white)](docs/status.md)
[![target](https://img.shields.io/badge/target-Spanner%20%28PostgreSQL%29-4285F4?logo=googlecloud&logoColor=white)](docs/gcp-runbook.md)
[![runner](https://img.shields.io/badge/runner-Dataflow%20%2F%20Apache%20Beam-E25A1C?logo=apache&logoColor=white)](docs/usage.md)

**Minimal-downtime migration from CockroachDB to Cloud Spanner (PostgreSQL dialect), built on Python and Dataflow.**

![crdb2spanner flow: CockroachDB changefeeds write the snapshot (as of T0) and the changes after T0 to Cloud Storage; Dataflow loads the snapshot and streams the changes into Spanner](docs/img/gcp-runbook-flow.svg)

> **Status: v0.1 (alpha).** The full migration, data-only and CDC paths pass end to end against CockroachDB v24.3, on the Spanner emulator and on real GCP (Cloud Storage, Dataflow, Spanner PostgreSQL dialect). Not yet tested at production scale or used in production. Details: [docs/status.md](docs/status.md).

## Why this exists

Google Cloud has a guided, minimal-downtime path to Spanner for MySQL and PostgreSQL (Spanner Migration Tool with Datastream and Dataflow), but **none for CockroachDB**: Datastream has no CockroachDB source. `crdb2spanner` fills that gap, working like a "DMS for CockroachDB":

- **One job YAML per database** (source, target, locations), driving the phases *assess → convert → load → replicate → validate → cut over*
- **Consistent initial load:** every table written by CockroachDB to Cloud Storage as of one timestamp (T0), by scan-only changefeeds (or `EXPORT`), then loaded into Spanner by a Dataflow batch job
- **CDC from T0:** CockroachDB changefeeds → Cloud Storage → Pub/Sub notifications → a streaming Dataflow job, with no gap or overlap with the load; safe to replay and restart
- **Schema conversion** from the live catalog, applied in phases (tables, indexes after the load, foreign keys after cutover), or a check against a schema promoted from another environment
- **Validation:** an exact source-versus-target compare at a chosen timestamp
- **No changes to the source database:** a read-only user; CockroachDB-specific constructs (hidden `rowid`, `unique_rowid()`, hash-sharded keys, `REGIONAL BY ROW`, expression indexes) are handled on the Spanner side

## Install

Install the command once; keep job YAMLs, state and logs in any folder you like. Needs Python 3.10+ and `git` (pip fetches the tool from GitHub).

**Shared VM or jumpbox** (an admin, once):

```bash
sudo apt-get install -y python3-venv git                        # Debian/Ubuntu
sudo python3 -m venv /opt/crdb2spanner
sudo /opt/crdb2spanner/bin/pip install git+https://github.com/sudsk/crdb2spanner
sudo ln -sf /opt/crdb2spanner/bin/crdb2spanner /usr/local/bin/crdb2spanner
crdb2spanner version                                            # tool, Python and Beam versions
```

To upgrade, re-run the `pip install` with `--upgrade --force-reinstall`; add `@<tag or commit>` to the URL to pin a version.

**Your own machine, or no sudo on the VM** (installs under your home folder only):

```bash
python3 -m venv ~/.crdb2spanner
~/.crdb2spanner/bin/pip install git+https://github.com/sudsk/crdb2spanner
mkdir -p ~/.local/bin && ln -sf ~/.crdb2spanner/bin/crdb2spanner ~/.local/bin/crdb2spanner
# if ~/.local/bin isn't on PATH yet: echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc && . ~/.bashrc
```

`pipx install git+https://github.com/sudsk/crdb2spanner` does the same in one step where pipx is available. If `python3 -m venv` fails because the `python3-venv` package is missing and you can't install it, use [uv](https://docs.astral.sh/uv/) (a single binary in your home folder, no sudo): `curl -LsSf https://astral.sh/uv/install.sh | sh`, then `uv tool install git+https://github.com/sudsk/crdb2spanner`.

**Then, each user:**

```bash
gcloud auth application-default login       # or rely on the VM's service account
crdb2spanner init ~/migrations/uat          # writes a commented job.yaml to fill in
cd ~/migrations/uat
export SPANNER_PROJECT=... SPANNER_INSTANCE=... BUCKET=...   # used by ${...} in job.yaml
crdb2spanner assess -c job.yaml             # state and logs: ./.local/jobs/<job_id>/
```

- **GCP environment** (identities, CockroachDB access, network, target databases; a checklist for the platform team): [GCP runbook](docs/gcp-runbook.md). This includes the Spanner databases (PostgreSQL dialect) and, per job, a bucket notification for its CDC folder.
- **Where state goes:** `<work_dir>/<job_id>/` holds the mapping, DDL, `snapshot.json` (T0), `state.json` (changefeed IDs) and `logs/` (one log file per command run). `work_dir` defaults to `./.local/jobs` under the folder you run from; set it in the job YAML, or with `C2S_WORK_DIR`, to keep state elsewhere. Keep this folder: it is how later steps find T0 and the changefeeds.
- **Dataflow workers** get the tool from the installation that submits the job (a wheel built on the fly), or from a pre-built image: `crdb2spanner worker-image build`, then `export C2S_WORKER_IMAGE=<printed URI>`. The workers' Python and Beam versions must match the installation's, which the image tag records.
- The repository checkout is only needed to develop the tool or run the test suites ([development](docs/development.md)).

## Usage

Pick the entry point that matches your starting position ([docs/usage.md](docs/usage.md) has each one in full):

| You want to | Entry point |
|---|---|
| See what a database needs before migrating it | [1. Assess](docs/usage.md#1-assess) |
| Migrate a database, creating the Spanner schema (first environment, e.g. DEV) | [2. Full migration](docs/usage.md#2-full-migration) |
| Load and replicate into a schema that's already installed (DDL promoted to UAT/PROD) | [3. Data only](docs/usage.md#3-data-only-schema-already-installed) |
| Replicate changes only: the target already holds the data up to a known point in time | [4. CDC only](docs/usage.md#4-cdc-only-data-already-loaded) |

A full migration in brief:

```bash
crdb2spanner assess  -c job.yaml                                  # findings, blockers, remedies
crdb2spanner convert -c job.yaml                                  # Spanner DDL + mapping
crdb2spanner schema apply -c job.yaml --phase tables                # into the existing PostgreSQL-dialect database
crdb2spanner snapshot -c job.yaml                                 # every table as of T0 -> Cloud Storage
crdb2spanner load     -c job.yaml -- <dataflow options>           # Dataflow batch: Parquet -> Spanner
crdb2spanner validate -c job.yaml --as-of <T0>
crdb2spanner schema apply -c job.yaml --phase indexes
crdb2spanner changefeed create -c job.yaml                        # cursor = T0
crdb2spanner replicate -c job.yaml --source gcs_notify -- <dataflow options>   # streaming CDC
# cutover, then
crdb2spanner schema apply -c job.yaml --phase post                # foreign keys, CHECK, TTL
```

## Prerequisites

- CockroachDB **v23.1+** (tested: v24.3) with `kv.rangefeed.enabled = true`, and changefeed licensing in place.
- A **read-only** migration user: `SELECT`, `CHANGEFEED` and `EXTERNALIOIMPLICITACCESS`, no `CREATE` ([exact grants](docs/gcp-runbook.md#a1-cockroachdb-migration-user-and-cluster-settings)).
- Network egress from CockroachDB to Cloud Storage (changefeeds and `EXPORT` push data out). Dataflow never connects to CockroachDB ([network paths](docs/gcp-runbook.md#a6-network)).
- A Spanner instance with a **PostgreSQL-dialect** database (the dialect can't be changed later; check databases created by someone else).
- A GCP project with Dataflow, Pub/Sub and Cloud Storage enabled, plus three identities: the CockroachDB migration user, the operator, and the Dataflow worker service account ([identities and access](docs/gcp-runbook.md#a5-service-accounts-and-iam), including a checklist for a platform team; `scripts/gcp_setup.sh` sets up a [test project](docs/test-project.md)).
- No source schema changes are required. Tables without a primary key (hidden `rowid`) are migrated with a bit-reversed key on Spanner, or with a natural key set in `primary_key_overrides`. Tables that use `diff`-dependent features (natural-key overrides) need their changefeed created `WITH diff`, which `changefeed create` does automatically.

## Known limitations (v0.1)

- One CockroachDB database → one Spanner database per job (use `wave` for many). `REGIONAL BY ROW` keeps the region as an ordinary column; Spanner placement policy is a per-case design decision.
- Foreign keys, CHECK constraints and TTL policies are added **after** cutover (`--phase post`), not during load and CDC. Strict interleaving isn't generated.
- Tables with column families are not supported yet: exclude them from the job (`assess` flags them).
- Spanner can't index `jsonb`, `numeric`, `real` or array columns. Such indexes are skipped and reported by `convert`.
- Schema changes on the source during replication aren't propagated automatically. They need a pause-and-apply procedure.
- The snapshot uses scan-only changefeeds at T0 (`initial_scan = 'only'`), Cockroach Labs' recommended replacement for `EXPORT`. `EXPORT ... AS OF SYSTEM TIME` remains available as `snapshot.method: export` ([usage](docs/usage.md#snapshot-method)), and is needed for tables with several column families, which changefeeds cannot scan without `split_column_families`.

## Documentation

| | |
|---|---|
| [Usage](docs/usage.md) | Entry points in full, command reference |
| [Operations](docs/operations.md) | Operating CDC, cutover, re-running and recovery |
| [How incompatibilities are handled](docs/incompatibilities.md) | Keys, sequences, types, columns, indexes, constraints, table options |
| [Type mapping](docs/type-mapping.md) | CockroachDB → Spanner types and value conversions |
| [GCP runbook](docs/gcp-runbook.md) | Running in an organisation's environment: platform-team checklist, identities, CockroachDB access, network, worker image, first run, troubleshooting |
| [Test project on GCP](docs/test-project.md) | Our scripted end-to-end test on a throwaway project (`gcp_setup.sh`, `e2e_gcp.sh`) |
| [Performance test](docs/perf-test.md) | Bulk load and CDC throughput on GCP: scripts, steps, results |
| [Architecture](ARCHITECTURE.md) | Design: T0, changefeeds, strict mode, pipelines |
| [Status](docs/status.md) | Test status and implementation status |
| [Development and self-test](docs/development.md) | Local demo, test suites, repository layout |
| [Comparison with storj/spanner-migration](docs/comparison.md) | Another open-source CockroachDB → Spanner tool, compared |

## Licensing and provenance

Licensed under the [Apache License 2.0](LICENSE). See also [NOTICE](NOTICE).

This project is built from public CockroachDB, Spanner, Dataflow and Apache Beam documentation, and from Apache-2.0 Google components (SMT, DataflowTemplates, DVT, PGAdapter). See [PROVENANCE.md](PROVENANCE.md).

## Why Python

The work is I/O-bound (CockroachDB export, Cloud Storage reads, Spanner commits), so throughput comes from parallel Dataflow workers and shards and from Spanner node count, not per-row CPU. The Beam Python SDK also has mature Dataflow support (streaming, stateful processing, Flex Templates).
