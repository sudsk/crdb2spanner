# GCP runbook: migrating an existing CockroachDB cluster to Spanner

For an organisation's Google Cloud environment: an existing CockroachDB cluster, Spanner databases
and networks managed by a platform team, organisation policies (no external IPs, no default VPC,
restricted service account keys). Our own scripted test project is in [test-project.md](test-project.md).

## 0. Overview

crdb2spanner copies each CockroachDB database to a Spanner (PostgreSQL dialect) database: a
consistent snapshot as of one timestamp (T0), then every change made after T0, until cutover.

![crdb2spanner on GCP: CockroachDB nodes write snapshot and change files to Cloud Storage; Dataflow loads and replicates them into Spanner](img/gcp-runbook-flow.svg)

Nothing in Google Cloud connects to CockroachDB except the operator machine. The CockroachDB nodes
push files to Cloud Storage; Dataflow reads them and writes to Spanner.

| Who | Does | Section |
|---|---|---|
| Platform team (GCP, network, CockroachDB admins) | one-off setup, each item verified | [Part A](#part-a-prepare-platform-team) |
| Migration operator | runs the tool, phase by phase | [Part B](#part-b-run-operator) |

### Environment values

Fill these in once. Each name is used as it is throughout this runbook: in the commands, in the
`export` line ([B1](#b1-configure)) and in `job.yaml`. The resources can sit in different projects;
when they are all in one, use the same project everywhere.

**Shell variables**: exported in every shell that runs the tool ([B1](#b1-configure)).

| Name | What | Value |
|---|---|---|
| `SPANNER_PROJECT` | project of the Spanner instance | |
| `SPANNER_INSTANCE` | Spanner instance | |
| `REGION` | the Spanner instance's region; the bucket and Dataflow jobs should be in it too | |
| `DATAFLOW_PROJECT` | project the Dataflow jobs run in (`--project`) | |
| `BUCKET` | migration bucket | |
| `WORKER_SA` | Dataflow worker service account (`--service_account_email`) | |
| `SUBNET` | Dataflow subnetwork name (`--subnetwork`), in `REGION`; in `DATAFLOW_PROJECT` or the Shared VPC host | |
| `CRDB_PASSWORD` | the migration user's password (from a secret store; don't write it here) | n/a |
| `C2S_WORKER_IMAGE` | worker image URI, printed by `crdb2spanner worker-image build` (B1); if workers have no PyPI access | set by the operator in B1 |

**Job YAML values**: set once per job in `job.yaml` ([B1](#b1-configure)).

| Name | What (where in `job.yaml`) | Value |
|---|---|---|
| `SOURCE_DB` | CockroachDB database to migrate, one job per database (`source.database`, and in `source.dsn`) | |
| `TARGET_DB` | its Spanner database, PostgreSQL dialect (`target.database`) | |
| `CRDB_HOST` | CockroachDB SQL endpoint, load balancer or node, port 26257 (host in `source.dsn`) | |
| `CRDB_USER` | CockroachDB migration user (user in `source.dsn`) | |
| `CA_CERT` | path to the cluster's CA certificate on the operator machine (`sslrootcert` in `source.dsn`) | |
| `PUBSUB_PROJECT` | project of the job's notification topic and subscription (`cdc.notify_subscription`, [A8](#a8-cdc-notification-per-job)) | |

**Environment inventory**: for reference; no command reads these directly.

| Name | What | Value |
|---|---|---|
| `BUCKET_PROJECT` | project that owns the migration bucket | |
| `NODE1`, `NODE2`, ..., `NODE_SA` | CockroachDB node VMs: names, project, zones; `NODE_SA` is their service account ([A3](#a3-cockroachdb-nodes-write-access-to-cloud-storage)) | |
| operator machine | where the tool runs (jumpbox): name, project, zone | |
| `OPERATOR_SA` | the operator machine's service account, which runs the tool and gets the operator roles ([A5](#a5-service-accounts-and-iam)); or the operator's user account, if they use `gcloud auth application-default login` | |
| worker packages | Cloud NAT on the subnet, or the worker image | |
| `AR_REPO` | Artifact Registry Docker repository for the worker image, in `DATAFLOW_PROJECT` and `REGION` (if the worker image is used) | |

## Part A: Prepare (platform team)

Each item lists what to set up and how to verify it. Record progress in the
[readiness checklist](#appendix-readiness-checklist).

### A1. CockroachDB: migration user and cluster settings

*Who: CockroachDB admin.* The tool only reads the source: it creates no tables, temp tables or
schema objects there.

```sql
CREATE USER CRDB_USER WITH PASSWORD '...';                    -- or certificate auth
GRANT CONNECT ON DATABASE SOURCE_DB TO CRDB_USER;                -- for each source database:
USE SOURCE_DB;
GRANT USAGE ON SCHEMA public TO CRDB_USER;
GRANT SELECT ON TABLE public.* TO CRDB_USER;                  -- assess, EXPORT, validate; also covers sequences (sequences sync)
GRANT CHANGEFEED ON TABLE public.* TO CRDB_USER;              -- CREATE CHANGEFEED
GRANT SYSTEM EXTERNALIOIMPLICITACCESS TO CRDB_USER;           -- write to gs:// with AUTH=implicit
GRANT SYSTEM VIEWCLUSTERSETTING TO CRDB_USER;                 -- optional: assess checks rangefeeds
SET CLUSTER SETTING kv.rangefeed.enabled = true;                 -- once per cluster
```

- `public.*` covers every object in the schema, sequences included; `GRANT ... ON SEQUENCE public.*` fails
  ("is not a sequence"), so it is not used. The `CHANGEFEED` grant prints a harmless notice for each
  sequence ("some privileges have no effect on sequences").
- Changefeeds need the cluster's licence to cover them. A new, unlicensed cluster may run them for a
  grace period only; don't rely on that for a migration that runs for weeks.
- The user can cancel its own changefeeds; `CONTROLJOB` is only needed for someone else's.
- The garbage-collection window (`gc.ttlseconds`) must be longer than the time between taking the
  snapshot and creating the changefeeds.

**Done when** (as an admin):

```sql
USE SOURCE_DB;
SHOW GRANTS FOR CRDB_USER;                            -- SELECT and CHANGEFEED per table, USAGE, CONNECT
SHOW SYSTEM GRANTS FOR CRDB_USER;                     -- EXTERNALIOIMPLICITACCESS, VIEWCLUSTERSETTING
SHOW CLUSTER SETTING kv.rangefeed.enabled;            -- true
SHOW ZONE CONFIGURATION FROM DATABASE SOURCE_DB;      -- note gc.ttlseconds
SHOW CLUSTER SETTING enterprise.license;              -- the licence that covers changefeeds
```

`SHOW GRANTS FOR` only lists grants in the current database, hence the `USE` first. As the migration
user, `SELECT last_value FROM <a sequence>;` confirms sequences are readable.

### A2. Cloud Storage bucket

*Who: GCP platform team.* One bucket in the Spanner region for the snapshot, change files,
Dataflow temp files and the dead-letter queue. Each job uses its own folder in it.

**Done when:** `gcloud storage buckets describe gs://BUCKET --format='value(location)'` shows the
Spanner region.

### A3. CockroachDB nodes: write access to Cloud Storage

*Who: GCP platform team.* `EXPORT` and changefeeds run on **every** CockroachDB node, and each node
writes its own files to the bucket ([A2](#a2-cloud-storage-bucket)) with its own identity. For nodes on GCE VMs (`AUTH=implicit`),
on **every node VM**:

1. Its service account has `roles/storage.objectUser` on the bucket (create, read, list and delete
   objects; no permission management).
2. Its access scopes allow writing to Cloud Storage: `devstorage.read_write` (`storage-rw` in `gcloud`)
   or `cloud-platform`.
   GCE's default scopes give Storage **read-only**, and then `EXPORT` and changefeeds fail even with
   the right IAM role. Scopes can only be changed while a VM is stopped: change them one node at a
   time so the cluster stays available:
   ```bash
   gcloud compute instances set-service-account NODE1 --zone Z --service-account NODE_SA \
     --scopes storage-rw,logging-write,monitoring-write    # keep any other scopes the node needs
   ```
3. Its subnet has Private Google Access if the node has no external IP.

Nodes outside Google Cloud use `AUTH=specified` instead: a service account key, base64-encoded, in
`cdc.sink_credentials_b64` (many organisations block keys; agree this early).

**Done when:**

```bash
for n in NODE1 NODE2 NODE3; do                                   # every node
  gcloud compute instances describe $n --zone Z --format='value(serviceAccounts[0].email,serviceAccounts[0].scopes)'
done                                                             # scopes include cloud-platform or devstorage.read_write
```

and, as the migration user, a test write succeeds (it proves the role, the scope and
`EXTERNALIOIMPLICITACCESS` together):
`EXPORT INTO CSV 'gs://BUCKET/c2s-check?AUTH=implicit' FROM SELECT 1;` (then delete the file).
CockroachDB prints a notice that `EXPORT` may be deprecated in future; it is still supported.

### A4. Spanner instance and databases

*Who: GCP platform team.* One database per source database, in the **PostgreSQL dialect** — it
cannot be changed after creation; a GoogleSQL database has to be recreated (while still empty).
The tool expects the databases to exist and checks the dialect before applying any schema. Optionally,
it can create a missing database itself (`schema apply --create-database`) if the operator has
`roles/spanner.databaseAdmin` on the instance.

**Done when**, for each database:

```bash
gcloud spanner databases describe TARGET_DB --instance SPANNER_INSTANCE --project SPANNER_PROJECT --format='value(databaseDialect)'   # POSTGRESQL
```

### A5. Service accounts and IAM

*Who: GCP platform team.* Grant each role in the project that owns the resource: Spanner roles in
`SPANNER_PROJECT`, Dataflow roles in `DATAFLOW_PROJECT`, bucket roles on the bucket (in
`BUCKET_PROJECT`), Pub/Sub roles in `PUBSUB_PROJECT`. If the notification topic is not in the bucket's
project, `BUCKET_PROJECT`'s Cloud Storage service agent
(`service-<BUCKET_PROJECT number>@gs-project-accounts.iam.gserviceaccount.com`) needs
`roles/pubsub.publisher` on the topic ([A8](#a8-cdc-notification-per-job)).

| Identity | Used by | Roles |
|---|---|---|
| **Operator** (`OPERATOR_SA`: the operator machine's service account, or a user via `gcloud auth application-default login`) | the CLI: schema, job submission, `validate` | `roles/spanner.databaseAdmin` on the target databases (or instance) · `roles/dataflow.developer` on `DATAFLOW_PROJECT` · `roles/iam.serviceAccountUser` on the worker service account · `roles/storage.objectAdmin` on the bucket · if the worker image is used: `roles/artifactregistry.writer` on `AR_REPO`, plus Docker on the operator machine (`--local-docker`) or `roles/cloudbuild.builds.editor` |
| **Dataflow worker service account** (`WORKER_SA`) | the load and replicate jobs; never connects to CockroachDB | `roles/dataflow.worker` · `roles/spanner.databaseUser` on the target databases (or the DML-only role below) · `roles/storage.objectAdmin` on the bucket · `roles/pubsub.subscriber` on the job's notification subscription · `roles/artifactregistry.reader` if the worker image is used |

Optional DML-only role for the workers (`databaseUser` also allows DDL):

```bash
gcloud iam roles create c2sSpannerDml --project SPANNER_PROJECT --title "crdb2spanner Spanner DML (no DDL)" \
  --permissions spanner.databases.beginOrRollbackReadWriteTransaction,spanner.databases.beginReadOnlyTransaction,spanner.databases.read,spanner.databases.select,spanner.databases.write,spanner.databases.get,spanner.sessions.create,spanner.sessions.delete,spanner.sessions.get,spanner.sessions.list,spanner.instances.get
```

**Done when:** the pre-flight in [B2](#b2-pre-flight) passes and a first Dataflow job starts.

### A6. Network

*Who: network team.*

| From | To | Port | Why |
|---|---|---|---|
| CockroachDB nodes | `storage.googleapis.com` | 443 | snapshot and change files |
| Operator machine | CockroachDB SQL endpoint (load balancer or a node) | 26257 | `assess`, `snapshot`, `changefeed`, `validate`, `sequences sync` |
| Operator machine | Google APIs | 443 | Spanner, Dataflow, Storage, Pub/Sub |
| Dataflow workers | Google APIs | 443 | through Private Google Access (workers have no external IP) |
| Dataflow workers | Dataflow workers | 12345-12346 | worker-to-worker traffic, every Dataflow job |

Dataflow workers run in a subnet you name (`--subnetwork`), in the Spanner region, with Private
Google Access on. They need Python packages at startup, so provide **one** of:

- Cloud NAT on the subnet (workers install from PyPI), or
- an Artifact Registry Docker repository for the pre-built worker image ([B1](#b1-configure)); no
  PyPI access needed.

Shared VPC: use the subnet's full URL, and grant `roles/compute.networkUser` on it to the Dataflow
service agent (`service-<DATAFLOW_PROJECT number>@dataflow-service-producer-prod.iam.gserviceaccount.com`) and
the worker service account.

**Done when:**

```bash
nc -vz CRDB_HOST 26257                                            # from the operator machine
gcloud compute networks subnets describe SUBNET --region REGION --format='value(privateIpGoogleAccess)'   # True
```

### A7. Operator machine

*Who: GCP platform team, then the operator.*

- Python 3.10+, `git`, the `gcloud` CLI; access scope `cloud-platform` if it uses its VM service account.
- The CockroachDB cluster's CA certificate (for `sslmode=verify-full`).
- If the worker image is used: Docker, to build it on this machine (`worker-image build --local-docker`), or Cloud Build permission ([A5](#a5-service-accounts-and-iam)).
- Install the tool ([options](../README.md#install), including without sudo):
  ```bash
  pipx install git+https://github.com/sudsk/crdb2spanner
  ```

**Done when:** `crdb2spanner version` prints the tool, Python and Beam versions.

### A8. CDC notification per job

*Who: GCP platform team.* The streaming job learns about each new change file from a Cloud Storage
bucket notification on a Pub/Sub subscription. Create one per job, for the job's CDC folder
(`cdc.files_read_path`), **before** its changefeeds are created: notifications only cover new files.

```bash
gcloud storage buckets notifications create gs://BUCKET --topic projects/PUBSUB_PROJECT/topics/c2s-<job>-cdc \
  --event-types OBJECT_FINALIZE --object-prefix <job>/cdc/ --payload-format json
gcloud pubsub subscriptions create c2s-<job>-cdc --topic c2s-<job>-cdc --project PUBSUB_PROJECT \
  --ack-deadline 120 --message-retention-duration 7d
```

The notification command creates the topic if it doesn't exist and lets the bucket project's Cloud
Storage service agent publish to it. Create each notification once: a duplicate makes every file
announced twice (harmless, but wasteful). Grant the
worker service account `roles/pubsub.subscriber` on the subscription ([A5](#a5-service-accounts-and-iam)),
and put the subscription in the job YAML as `cdc.notify_subscription`
(`projects/PUBSUB_PROJECT/subscriptions/c2s-<job>-cdc`).

**Done when:** `gcloud storage buckets notifications list gs://BUCKET` shows the topic with the
job's `<job>/cdc/` prefix.

## Part B: Run (operator)

One job YAML per source database. Run every command from the job's folder: state (T0,
changefeed IDs) and a log per command are kept in `.local/jobs/<job_id>/` under it — keep that folder.

### B1. Configure

```bash
crdb2spanner init ~/migrations/<env>          # writes a commented job.yaml
cd ~/migrations/<env>
```

In `job.yaml`, set `job_id`, `source.database`, `source.dsn` (or `dsn_secret`), `target.project` / `target.instance` / `target.database`, `cdc.notify_subscription` (`projects/PUBSUB_PROJECT/subscriptions/...`), and
the job's folder in the bucket in `snapshot.*`, `cdc.*` and `apply.dlq_path`. Keep `?AUTH=implicit` on
`snapshot.export_uri` and `cdc.files_sink_uri`. Example DSN:
`postgresql://CRDB_USER:${CRDB_PASSWORD}@CRDB_HOST:26257/SOURCE_DB?sslmode=verify-full&sslrootcert=CA_CERT`.

Per shell:

```bash
export SPANNER_PROJECT=... SPANNER_INSTANCE=... REGION=... BUCKET=... CRDB_PASSWORD=...
export DATAFLOW_PROJECT=... WORKER_SA=... SUBNET=...         # DATAFLOW_PROJECT = SPANNER_PROJECT if one project
CFG=job.yaml
DF=(--runner DataflowRunner --project $DATAFLOW_PROJECT --region $REGION
    --temp_location gs://$BUCKET/dataflow/tmp --staging_location gs://$BUCKET/dataflow/staging
    --service_account_email $WORKER_SA
    --subnetwork regions/$REGION/subnetworks/$SUBNET --no_use_public_ips)
```

Without Cloud NAT, build the worker image once per tool version (into `AR_REPO`) and use it for every job:

```bash
crdb2spanner worker-image build --project $DATAFLOW_PROJECT --region $REGION --repo AR_REPO   # or --local-docker
export C2S_WORKER_IMAGE=<printed image URI>
```

### B2. Pre-flight

```bash
crdb2spanner version            # Python and Beam must match the worker image, if used
crdb2spanner assess -c $CFG     # read-only: connects, reads the catalog, writes assessment.md
```

**Check:** 0 blockers in `assessment.md`. Fix blockers first (remedies are in the report).

### B3. Schema

```bash
crdb2spanner convert -c $CFG                                  # Spanner DDL + mapping
crdb2spanner schema apply -c $CFG --phase tables              # checks the database exists and is PostgreSQL dialect
```

Optional: `--create-database` creates the database if the platform team hasn't (needs
`roles/spanner.databaseAdmin` on the instance).

Schema already installed from another environment (DDL promoted from DEV)? Use the
[data-only path](usage.md#3-data-only-schema-already-installed) instead: `schema check`, `--phase delta`, then B4 onwards, plus
`sequences sync`.

### B4. Initial load

```bash
crdb2spanner snapshot -c $CFG                                  # every table as of T0; T0 is printed and saved
crdb2spanner load     -c $CFG -- "${DF[@]}" --job_name c2s-<db>-load
crdb2spanner validate -c $CFG --as-of <T0>
crdb2spanner schema apply -c $CFG --phase indexes
```

**Check:** `validate` shows every table `OK` at T0.

The snapshot uses scan-only changefeeds at T0 by default ([usage](usage.md#snapshot-method)):
`snapshot` waits until every scan has finished, and the scans protect T0 from garbage collection
while they run. Set `snapshot.method: export` to use `EXPORT ... AS OF T0` instead (needed for
tables with several column families).

### B5. Change sync

Needs the job's bucket notification ([A8](#a8-cdc-notification-per-job)) in place first.

```bash
crdb2spanner changefeed create -c $CFG                         # cursor = T0: no gap, no overlap
crdb2spanner replicate -c $CFG --source gcs_notify -- "${DF[@]}" --job_name c2s-<db>-cdc \
  --enable_streaming_engine --max_num_workers 4
```

**Check:** `crdb2spanner changefeed list -c $CFG` shows each changefeed's lag; the Dataflow job is
Running.

### B6. Validate while replicating

```bash
crdb2spanner validate -c $CFG                                  # any time
```

**Check:** every table `OK` once the lag is near zero.

### B7. Cutover

Freeze writes, note the freeze timestamp, wait for lag ≈ 0, check the DLQ is empty
(`gcloud storage ls -r gs://$BUCKET/<job>/dlq/`), `validate --as-of <freeze>`,
`sequences sync`, drain the replicate job, cancel the changefeeds, switch the application, then
`schema apply --phase post` (foreign keys, CHECK constraints, TTL). Full steps: [operations](operations.md#cutover).

### B8. Clean up

```bash
crdb2spanner changefeed cancel -c $CFG
gcloud storage rm -r gs://$BUCKET/<job>/                       # snapshot and change files, when no longer needed
```

The platform team removes the job's bucket notification, topic and subscription (A8).

## Part C: Reference

### Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ACCESS_TOKEN_SCOPE_INSUFFICIENT` on the operator machine | VM created with default access scopes | Stop the VM, set scope `cloud-platform`, start it ([A7](#a7-operator-machine)) |
| `EXPORT` or changefeed fails writing `gs://` | a node's service account lacks the bucket role, its scopes are Storage read-only, or the user lacks `EXTERNALIOIMPLICITACCESS` | [A3](#a3-cockroachdb-nodes-write-access-to-cloud-storage) on **every** node; [A1](#a1-cockroachdb-migration-user-and-cluster-settings) |
| `x509` / certificate errors connecting to CockroachDB | DSN without the cluster CA, or a host name not in the certificate | `sslmode=verify-full&sslrootcert=CA_CERT`, host name as in the certificate |
| `Network default is not accessible to Dataflow Service account or does not exist` | no `default` VPC | `--subnetwork` ([A6](#a6-network)) |
| Dataflow workers stuck installing packages, `pip` timeouts in worker logs | no external IP and no Cloud NAT | Cloud NAT, or the worker image ([B1](#b1-configure)) |
| Dataflow rejects the Python version, or workers fail to start with the image | submitting Python/Beam differ from the workers' | submit from the installation that built the image (`crdb2spanner version`), or rebuild it |
| `schema apply`: database does not exist, or is not PostgreSQL dialect | not created yet, or created as GoogleSQL | create it in the PostgreSQL dialect, or recreate it while empty ([A4](#a4-spanner-instance-and-databases)); or use the optional `--create-database` |
| `replicate --source gcs_notify` gets no messages | notification created after the changefeeds, or for a different folder | notifications only cover new files: replay existing files with a batch `replicate --source files`; check `cdc.files_read_path` matches the notification prefix |

### Notes

- **Ordering and replays.** Change files can be read in any order and more than once: strict mode
  applies the newest change per row (CockroachDB HLC) and records it in shadow tables.
- **Unique indexes during CDC.** When a unique value moves from one row to another, the insert can
  arrive before the delete; it is retried for `apply.constraint_retry_s` (default 600 s) before the
  DLQ. Check the DLQ is empty before cutover (B7); replay with a batch `replicate --source files` if not.
- **Several nodes, one bucket.** Every node writes its own files with unique names into the same
  folders; the load and the streaming job read all of them.
- **Sizing.** Scale Spanner up for the bulk load and down afterwards; set `apply.num_shards` and
  `--max_num_workers` against the instance size, and measure on a representative database first.

## Appendix: readiness checklist

| Item | Owner | Status | Date / notes |
|---|---|---|---|
| A1 CockroachDB user, grants, rangefeeds, licence | | | |
| A2 Bucket in the Spanner region | | | |
| A3 Every CockroachDB node can write to the bucket | | | |
| A4 Spanner databases (PostgreSQL dialect) | | | |
| A5 Operator and worker service accounts, roles | | | |
| A6 Network: operator → CockroachDB, Dataflow subnet, NAT or image | | | |
| A7 Operator machine: tool installed, CA certificate | | | |
| A8 CDC notification for each job | | | |

