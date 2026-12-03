# GCP runbook: migrating an existing CockroachDB cluster

How to set up and run crdb2spanner in an organisation's Google Cloud environment: an existing
CockroachDB cluster, Spanner databases and networks managed by a platform team, organisation
policies (no external IPs, no default VPC, restricted service account keys). For our own throwaway
test project, see [test-project.md](test-project.md).

```
                     operator machine (jumpbox) ── crdb2spanner CLI ── SQL :26257 ──► CockroachDB
                                                                                         │ (nodes write
 CockroachDB nodes ──EXPORT AS OF T0──► gs://BUCKET/<job>/snapshot ──Dataflow batch──────► Spanner
                   ──changefeeds──────► gs://BUCKET/<job>/cdc ──notification──► Pub/Sub   │
                                                    └──────────Dataflow streaming────────► Spanner
```

Nothing in Google Cloud connects to CockroachDB except the operator machine. The CockroachDB nodes
push files to Cloud Storage; Dataflow reads those files and writes to Spanner.

## 1. Checklist for the platform team

| # | Item | Notes |
|---|---|---|
| 1 | CockroachDB migration user and grants | [§3](#3-source-cockroachdb-user) |
| 2 | `kv.rangefeed.enabled = true`; changefeed licence in place | cluster setting, set by a CockroachDB admin |
| 3 | Where the CockroachDB nodes run | GCE / GKE: `AUTH=implicit` ([§2](#cockroachdb-nodes-writing-to-cloud-storage)); elsewhere: `AUTH=specified` |
| 4 | Cloud Storage bucket in the Spanner region | snapshot, change files, Dataflow temp, dead-letter queue |
| 5 | Dataflow worker service account and its roles | [§2](#2-identities-and-access) |
| 6 | Operator identity and its roles; the tool installed on the operator machine | [§2](#2-identities-and-access), [§6](#6-install-and-first-run) |
| 7 | Network: operator → CockroachDB `:26257` (and the cluster's CA certificate); CockroachDB nodes → Cloud Storage | [§4](#4-network) |
| 8 | Dataflow subnetwork with Private Google Access, worker firewall rule (TCP 12345-12346), Cloud NAT **or** an Artifact Registry repository for the worker image | [§4](#4-network) |
| 9 | Spanner databases in the **PostgreSQL dialect**, one per source database | [§5](#5-target-spanner-databases) |

## 2. Identities and access

Three identities take part, and only one of them is a CockroachDB login:

| Identity | Used by | Needs |
|---|---|---|
| **CockroachDB migration user** (SQL login) | the CLI: `assess`, `snapshot` (EXPORT), `changefeed create/cancel`, `validate`, `sequences sync` | read-only grants ([§3](#3-source-cockroachdb-user)); TLS with the cluster's CA certificate, plus a password or client certificate |
| **Operator** (the jumpbox's service account, or a user via `gcloud auth application-default login`) | the CLI: schema apply, job submission, `validate`, `notify create` | `roles/spanner.databaseAdmin` on the target databases (or instance); `roles/dataflow.developer` on the project; `roles/iam.serviceAccountUser` on the worker service account; `roles/storage.objectAdmin` on the bucket; for `notify create`: `roles/pubsub.editor` and `storage.buckets.update` on the bucket, or a platform admin runs the commands that `notify create --dry-run` prints |
| **Dataflow worker service account** | the load and replicate jobs; never connects to CockroachDB | `roles/dataflow.worker`; `roles/spanner.databaseUser` on the target databases (or a DML-only custom role, below); `roles/storage.objectAdmin` on the bucket; `roles/pubsub.subscriber` on the notification subscription; `roles/artifactregistry.reader` when using the worker image |

**DML-only role for the workers** (optional; `databaseUser` also allows DDL):

```bash
gcloud iam roles create c2sSpannerDml --project P --title "crdb2spanner Spanner DML (no DDL)" \
  --permissions spanner.databases.beginOrRollbackReadWriteTransaction,spanner.databases.beginReadOnlyTransaction,spanner.databases.read,spanner.databases.select,spanner.databases.write,spanner.databases.get,spanner.sessions.create,spanner.sessions.delete,spanner.sessions.get,spanner.sessions.list,spanner.instances.get
```

The operator machine needs the `cloud-platform` access scope if it uses its VM service account
(otherwise `ACCESS_TOKEN_SCOPE_INSUFFICIENT`); IAM roles then decide what it can do.

### CockroachDB nodes writing to Cloud Storage

`EXPORT` and changefeeds are run by the CockroachDB nodes, so the nodes' identity writes the files.

**Nodes on GCE VMs (or GKE) — `AUTH=implicit`**, the usual case:

1. The nodes' service account gets `roles/storage.objectAdmin` on the bucket.
2. **The VMs' access scopes must allow writing to Cloud Storage.** GCE's default scopes give Cloud
   Storage *read-only*, so `EXPORT` and changefeeds fail with a permission error even when the IAM
   role is right. Check:
   ```bash
   gcloud compute instances describe NODE --zone Z --format='value(serviceAccounts[0].scopes)'
   ```
   It needs `cloud-platform` or `devstorage.read_write`. Scopes can only be changed while a VM is
   stopped: plan a rolling change, one node at a time, so the cluster stays available
   (`gcloud compute instances set-service-account NODE --zone Z --service-account SA --scopes cloud-platform`).
3. The nodes' subnet needs Private Google Access if the nodes have no external IP.
4. The migration user needs `EXTERNALIOIMPLICITACCESS` ([§3](#3-source-cockroachdb-user)).
5. Job YAML: `?AUTH=implicit` on `snapshot.export_uri` and `cdc.files_sink_uri`.

**Nodes outside Google Cloud — `AUTH=specified`:** a service account key, base64-encoded, in
`cdc.sink_credentials_b64`. Many organisations block service account keys; agree this early.

## 3. Source CockroachDB user

The tool only reads the source: no tables, temp tables or schema objects are created there.

```sql
CREATE USER c2s_migrator WITH PASSWORD '...';                    -- or certificate auth
GRANT CONNECT ON DATABASE app_db TO c2s_migrator;                -- each source database
USE app_db;
GRANT USAGE ON SCHEMA public TO c2s_migrator;
GRANT SELECT ON TABLE public.* TO c2s_migrator;                  -- assess, EXPORT, validate
GRANT SELECT ON SEQUENCE public.* TO c2s_migrator;               -- current values for sequences sync
GRANT CHANGEFEED ON TABLE public.* TO c2s_migrator;              -- CREATE CHANGEFEED
GRANT SYSTEM EXTERNALIOIMPLICITACCESS TO c2s_migrator;           -- AUTH=implicit only
GRANT SYSTEM VIEWCLUSTERSETTING TO c2s_migrator;                 -- optional: assess reads kv.rangefeed.enabled
```

- A CockroachDB admin enables rangefeeds once: `SET CLUSTER SETTING kv.rangefeed.enabled = true;`.
- The user can cancel its own changefeeds; `CONTROLJOB` is only needed for someone else's.
- DSN in the job YAML, with the password from an environment variable or Secret Manager:
  `postgresql://c2s_migrator:${CRDB_PASSWORD}@HOST:26257/app_db?sslmode=verify-full&sslrootcert=ca.crt`,
  or `dsn_secret: projects/P/secrets/NAME/versions/latest`.
- The snapshot and the changefeeds must be created within the source's garbage-collection window
  (`gc.ttlseconds`); `snapshot` warns when it is short.

## 4. Network

| From | To | Port | Why |
|---|---|---|---|
| CockroachDB nodes | `storage.googleapis.com` | 443 | `EXPORT` snapshot files and changefeed files |
| Operator machine | CockroachDB SQL endpoint (load balancer or a node) | 26257 | `assess`, `snapshot`, `changefeed create`, `validate`, `sequences sync` |
| Operator machine | Google APIs (Spanner, Dataflow, Storage, Pub/Sub) | 443 | schema apply, job submission, `validate` |
| Dataflow workers | Google APIs (Storage, Pub/Sub, Spanner, Artifact Registry) | 443 | through Private Google Access when workers have no external IP |
| Dataflow workers | Dataflow workers | 12345-12346 | worker-to-worker traffic, needed by every Dataflow job |

### Dataflow networking

Dataflow puts workers on the network called `default` unless told otherwise:

| Project network | Dataflow options | Also needed |
|---|---|---|
| No `default` VPC (common in organisation projects) | `--subnetwork regions/<region>/subnetworks/<subnet>` | - |
| External IPs not allowed (org policy `compute.vmExternalIpAccess`) | `--subnetwork <url> --no_use_public_ips` | Private Google Access on the subnet, and either Cloud NAT (workers install dependencies from PyPI) **or** the [worker image](#worker-image-no-pypi-access) |
| Shared VPC (the subnet is in a host project) | `--subnetwork https://www.googleapis.com/compute/v1/projects/HOST/regions/R/subnetworks/S` | `roles/compute.networkUser` on the subnet for the Dataflow service agent (`service-<project number>@dataflow-service-producer-prod.iam.gserviceaccount.com`) and the worker service account |

### Worker image (no PyPI access)

Without external IPs or Cloud NAT, workers can't install packages at startup. Build an image with
the tool and its dependencies once per tool version, from the operator machine:

```bash
crdb2spanner worker-image build --project P --region R            # Cloud Build -> Artifact Registry repo "c2s"
crdb2spanner worker-image build --project P --region R --local-docker   # or with docker on the operator machine
export C2S_WORKER_IMAGE=<printed image URI>
```

- The image matches the Python and Apache Beam versions of the installation that builds it
  (`crdb2spanner version`); submit jobs from that same installation.
- With `C2S_WORKER_IMAGE` set, every Dataflow job runs on the image; nothing is staged for workers
  to install.
- Organisations that restrict Cloud Build's default service account may need `--local-docker`.

## 5. Target Spanner databases

- **PostgreSQL dialect** — it cannot be changed after creation. Check databases created by someone
  else:
  ```bash
  gcloud spanner databases describe DB --instance I --project P --format='value(databaseDialect)'
  ```
  `GOOGLE_STANDARD_SQL` means recreating it with `--database-dialect=POSTGRESQL` (while it is empty).
- Databases that already exist: run `schema apply --phase tables` **without** `--create-database`.
- One job YAML per source database: its own `job_id`, `source.database`, `target.database` and
  bucket paths.
- Schema promoted from another environment (DDL generated in DEV): use the
  [data-only path](usage.md#3-data-only-schema-already-installed) (`schema check`, delta, `sequences sync`).

## 6. Install and first run

On the operator machine ([install options](../README.md#install), including without sudo):

```bash
pipx install git+https://github.com/sudsk/crdb2spanner      # or a venv; see the README
crdb2spanner init ~/migrations/<env>                        # starter job.yaml
cd ~/migrations/<env>                                       # one YAML per source database
```

Per shell:

```bash
export GCP_PROJECT=P REGION=R SPANNER_INSTANCE=I BUCKET=B CRDB_PASSWORD=...
CFG=job.yaml
DF=(--runner DataflowRunner --project $GCP_PROJECT --region $REGION
    --temp_location gs://$BUCKET/dataflow/tmp --staging_location gs://$BUCKET/dataflow/staging
    --service_account_email WORKER_SA_EMAIL
    --subnetwork regions/$REGION/subnetworks/SUBNET --no_use_public_ips)
export C2S_WORKER_IMAGE=...                                 # if workers have no PyPI access
```

Then a full migration:

```bash
crdb2spanner assess  -c $CFG                                # read-only; check blockers first
crdb2spanner convert -c $CFG
crdb2spanner schema apply -c $CFG --phase tables            # + --create-database if it doesn't exist yet
crdb2spanner notify create -c $CFG                          # once per job: bucket notification -> Pub/Sub
crdb2spanner snapshot -c $CFG                               # EXPORT AS OF T0 (T0 saved in the job folder)
crdb2spanner load     -c $CFG -- "${DF[@]}" --job_name c2s-<db>-load
crdb2spanner validate -c $CFG --as-of <T0>
crdb2spanner schema apply -c $CFG --phase indexes
crdb2spanner changefeed create -c $CFG                      # cursor = T0
crdb2spanner replicate -c $CFG --source gcs_notify -- "${DF[@]}" --job_name c2s-<db>-cdc \
  --enable_streaming_engine --max_num_workers N
crdb2spanner validate -c $CFG                               # any time while replicating
```

Cutover and recovery: [operations.md](operations.md). State and per-command logs are in
`.local/jobs/<job_id>/` under the folder you run from; keep it.

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ACCESS_TOKEN_SCOPE_INSUFFICIENT` on the operator machine | VM created with default access scopes | Stop the VM, set scope `cloud-platform`, start it |
| `EXPORT` or changefeed fails writing `gs://` (permission or credentials) | CockroachDB nodes' service account lacks the bucket role, or their VM scopes are read-only for Storage; or the user lacks `EXTERNALIOIMPLICITACCESS` | [§2 nodes writing to Cloud Storage](#cockroachdb-nodes-writing-to-cloud-storage) |
| `x509` / certificate errors connecting to CockroachDB | DSN without the cluster CA, or wrong host name | `sslmode=verify-full&sslrootcert=ca.crt` with the host name in the certificate |
| `Network default is not accessible to Dataflow Service account or does not exist` | No `default` VPC | `--subnetwork` ([§4](#dataflow-networking)) |
| Dataflow workers stuck installing packages, `pip` timeouts in worker logs | No external IP and no Cloud NAT | Cloud NAT, or the [worker image](#worker-image-no-pypi-access) |
| Dataflow rejects the Python version, or workers fail to start with the image | Submitting Python/Beam differ from the workers' | Submit from the installation that built the image (`crdb2spanner version`), or rebuild it |
| `notify create` fails with permission denied | Operator can't create Pub/Sub resources or update the bucket | `notify create --dry-run`; a platform admin runs the printed commands |
| `schema apply` fails on PostgreSQL syntax | The database is GoogleSQL dialect | Recreate it as PostgreSQL ([§5](#5-target-spanner-databases)) |
| `replicate --source gcs_notify` gets no messages | Notification created after the changefeeds, or a different folder | Notifications only cover new files: replay existing files with a batch `replicate --source files`; check `cdc.files_read_path` matches the notification prefix |

## Notes

- **Ordering and replays.** Change files can be read in any order and more than once: strict mode
  applies the newest change per row (CockroachDB HLC) and records it in the shadow tables.
- **Sizing.** Scale Spanner up for the bulk load and down afterwards; set `apply.num_shards` and the
  Dataflow `--max_num_workers` against the instance size, and measure on a representative database
  before the real waves.
