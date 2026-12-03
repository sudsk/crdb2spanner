# Test project on GCP (scripted)

Our own end-to-end test on real GCP: the torture test database in a CockroachDB container on one VM,
migrated to a Cloud Spanner (PostgreSQL dialect) instance, with Dataflow doing the bulk load and the
streaming CDC apply. Scripts set up a throwaway project. For an organisation's environment (existing
cluster, platform team, organisation policies), use the [GCP runbook](gcp-runbook.md) instead.

```
CockroachDB ──EXPORT AS OF T0──► gs://BUCKET/torture/snapshot ──Dataflow (batch)──────► Spanner
            ──changefeeds──────► gs://BUCKET/torture/cdc ──bucket notification──► Pub/Sub
                                                          ──Dataflow (streaming, reads each new file)──► Spanner
```

There is no Datastream source for CockroachDB, so changefeeds write newline-delimited JSON files to
Cloud Storage. Cloud Storage announces each new file on a Pub/Sub subscription, and the streaming
Dataflow job (`replicate --source gcs_notify`) reads exactly those files. Nothing lists or polls the
bucket.

## 0. Prerequisites

| What | Why |
|---|---|
| The test VM with the docker compose stack (`docker compose up -d cockroach`) | Source CockroachDB |
| VM access scope **cloud-platform** | CockroachDB writes to Cloud Storage with the VM identity (`AUTH=implicit`). The default scopes only allow reading from Cloud Storage. Stop the VM, then `gcloud compute instances set-service-account VM --zone Z --scopes cloud-platform` |
| `gcloud` authenticated as someone who can create IAM bindings | `scripts/gcp_setup.sh`. Easiest from Cloud Shell as yourself (see 1) |
| Python 3.10–3.12 virtualenv on the VM | Dataflow workers run the same Python minor version as the machine that submits the job. If Dataflow rejects your Python version (3.13/3.14 may not have Dataflow worker images yet), create a 3.12 venv: `uv venv -p 3.12 .venv312 && . .venv312/bin/activate && uv pip install -e .` |
| A VPC subnet in the region for Dataflow workers | See [Networking for Dataflow workers](#networking-for-dataflow-workers) |

## 1. One-off setup (idempotent)

The setup script lives in the repository (the installed command doesn't need it), so clone it wherever you run the setup:

```bash
git clone https://github.com/sudsk/crdb2spanner && cd crdb2spanner
export GCP_PROJECT=my-project REGION=europe-west2 BUCKET=my-project-c2s SPANNER_INSTANCE=c2s-test
./scripts/gcp_setup.sh                       # on the VM, if its service account may change IAM (rare)
VM_SA=<n>-compute@developer.gserviceaccount.com ./scripts/gcp_setup.sh   # from Cloud Shell, as yourself
```

Running it from Cloud Shell is the usual case: the VM's default service account can't create IAM
bindings. `VM_SA` names the VM's service account so the script grants it the roles below; the VM's
access scopes still have to be fixed on the VM itself (Prerequisites).

This creates:
- the bucket
- the Spanner instance: 100 processing units, regional, around $0.10–0.15 an hour; delete it afterwards
- the Pub/Sub topic and subscription `c2s-torture-cdc-files`, plus a bucket notification for `torture/cdc/` (for the test suites; for your own jobs run `crdb2spanner notify create -c job.yaml`, which does the same for the job's `cdc.files_read_path` and `cdc.notify_subscription`)
- the Dataflow worker service account `c2s-dataflow`, with roles `dataflow.worker`, `spanner.databaseUser`, `pubsub.subscriber` and object admin on the bucket
- roles for the VM's service account: `spanner.databaseAdmin`, `dataflow.developer`, object admin on the bucket, and permission to run jobs as the worker service account

**Free trial instance.** A Spanner free trial instance (90 days, 10 GB, a tenth of a node) is enough
for this functional test. It supports PostgreSQL-dialect databases and regional configurations. Create
it in the console and set `SPANNER_INSTANCE` to its ID; `gcp_setup.sh` then leaves it alone. It is not
meant for performance testing, and a project gets only one, so tear down with `KEEP_SPANNER=1`.

## 2. Run the whole thing

```bash
./scripts/e2e_gcp.sh          # ~30-45 min; results in .local/e2e/gcp-results.txt
./scripts/gcp_teardown.sh     # stop paying for Spanner
```

## 3. Or step by step

```bash
CFG=tests/e2e/job.torture.gcp.yaml
WORKER_SA=c2s-dataflow@$GCP_PROJECT.iam.gserviceaccount.com
DF="--runner DataflowRunner --project $GCP_PROJECT --region $REGION \
    --temp_location gs://$BUCKET/dataflow/tmp --staging_location gs://$BUCKET/dataflow/staging \
    --service_account_email $WORKER_SA"

crdb2spanner assess  -c $CFG
crdb2spanner convert -c $CFG
crdb2spanner schema apply -c $CFG --phase tables --create-database

crdb2spanner snapshot -c $CFG                         # EXPORT ... AS OF T0 -> gs://BUCKET/torture/snapshot
crdb2spanner load -c $CFG -- $DF --job_name c2s-torture-load
crdb2spanner validate -c $CFG --as-of "$(jq -r .t0 .local/jobs/torture-gcp/snapshot.json)"

crdb2spanner changefeed create -c $CFG                # cursor = T0, files -> gs://BUCKET/torture/cdc
crdb2spanner replicate -c $CFG --source gcs_notify -- $DF --job_name c2s-torture-cdc \
    --enable_streaming_engine --max_num_workers 2     # returns once the streaming job is submitted
crdb2spanner changefeed list -c $CFG                  # lag per changefeed
crdb2spanner validate -c $CFG                         # source AS OF now-ish vs Spanner

# cutover: stop writes on the source, wait for changefeed lag ~0 and a green validate, then
gcloud dataflow jobs drain JOB_ID --region $REGION
crdb2spanner schema apply -c $CFG --phase indexes
crdb2spanner schema apply -c $CFG --phase post        # FKs, CHECK constraints, TTL
crdb2spanner changefeed cancel -c $CFG
```

How the workers get the code: with `C2S_WORKER_IMAGE` set, they run on that pre-built image
(see the [GCP runbook](gcp-runbook.md#worker-image-no-pypi-access)). Otherwise the tool builds a
wheel of the installed package and adds `--extra_package`, and the workers install its dependencies
from PyPI at startup. Passing your own `--extra_package`,
`--setup_file` or `--sdk_container_image` turns both off.

## Networking for Dataflow workers

The options for each kind of network (no `default` VPC, no external IPs, Shared VPC) are in the
[GCP runbook](gcp-runbook.md#dataflow-networking); the worker image is described
[there too](gcp-runbook.md#worker-image-no-pypi-access).

Find the VM's subnet, and whether it has an external IP (Cloud Shell):

```bash
gcloud compute instances describe VM --zone Z \
  --format='value(networkInterfaces[0].subnetwork,networkInterfaces[0].accessConfigs[0].natIP)'
```

For `e2e_gcp.sh`, pass the options in `DF_EXTRA`, e.g. `DF_EXTRA="--subnetwork regions/europe-west2/subnetworks/S"`.
Step by step, add them after `$DF`: `crdb2spanner load -c $CFG -- $DF --subnetwork regions/europe-west2/subnetworks/S --job_name c2s-torture-load`.

## Troubleshooting (seen on real projects)

| Symptom | Cause | Fix |
|---|---|---|
| `ACCESS_TOKEN_SCOPE_INSUFFICIENT` from `gcloud` or the tool on the VM | VM created with default access scopes | Stop the VM; Edit → API and identity management → **Allow full access to all Cloud APIs** (= `cloud-platform`); start it. IAM roles then decide access |
| `Service account c2s-dataflow@… does not exist` right after it was created | IAM propagation delay | `gcp_setup.sh` retries for up to 2 minutes; otherwise re-run it (idempotent) |
| `PERMISSION_DENIED … pubsub.subscriptions.consume` on `subscriptions seek` | VM service account had only viewer access to the subscription | Re-run `gcp_setup.sh` (now grants subscriber on that subscription), or skip the seek on a first run |
| CockroachDB `EXPORT` / changefeed: permission or credential errors writing `gs://` | VM scopes, or no bucket role for the VM service account | Fix scopes (above); re-run `gcp_setup.sh` with `VM_SA` |
| Dataflow: `Network default is not accessible to Dataflow Service account or does not exist` | Project has no `default` VPC | `--subnetwork <url>` ([GCP runbook](gcp-runbook.md#dataflow-networking)) |
| Dataflow workers stuck installing packages, or `pip` timeouts in worker logs | Workers without external IPs and no Cloud NAT | Cloud NAT on the subnet, or a [pre-built worker image](gcp-runbook.md#worker-image-no-pypi-access) |
| Dataflow rejects the job's Python version | No worker image for the submitting Python version | Submit from a Python 3.12 venv (Prerequisites) |
| Warning: temp bucket has soft-delete enabled | Cost notice only | Optionally turn off soft delete on the bucket |
| Warning: `.whl … must be binary-compatible with the worker runtime` | The package is pure Python | Ignore |

## Notes

- **Notifications only cover new files.** `gcp_setup.sh` creates the notification before the
  changefeeds. To replay existing files, run a batch `replicate --source files -- $DF`.
- Other notes (ordering, sizing, credentials) are in the [GCP runbook](gcp-runbook.md#notes).
