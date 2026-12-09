# Performance test

Measures the bulk load (changefeed scan + Dataflow) and CDC throughput on real GCP, with one
table of ~300-byte rows. Record the results with the configuration: they mean nothing without it.

Files: `tests/perf/perf_schema.sql`, `scripts/perf_seed.sh`, `scripts/perf_writes.sh`, `tests/perf/job.perf.yaml`.

## 0. Spanner instance

Use a paid instance with room to scale (a free trial instance is fixed at 100 processing units
and has a storage cap). Delete it afterwards.

```bash
gcloud spanner instances create c2s-perf --project $SPANNER_PROJECT \
  --config regional-europe-west2 --processing-units 1000 --description "crdb2spanner perf test"
export SPANNER_INSTANCE=c2s-perf
```

Scale up for the load if needed (`gcloud spanner instances update c2s-perf --processing-units 2000`);
watch CPU in the instance's monitoring page (keep it below ~65% for a fair rate).

## 1. Source table and data (CockroachDB VM)

```bash
export CSQL="cockroach sql --certs-dir=/var/lib/cockroach/certs --host=$IP"
curl -fsSL https://raw.githubusercontent.com/sudsk/crdb2spanner/main/tests/perf/perf_schema.sql | $CSQL
curl -fsSL -o perf_seed.sh   https://raw.githubusercontent.com/sudsk/crdb2spanner/main/scripts/perf_seed.sh
curl -fsSL -o perf_writes.sh https://raw.githubusercontent.com/sudsk/crdb2spanner/main/scripts/perf_writes.sh
chmod +x perf_*.sh
# fast: generate CSV into the node's extern folder (<store>/extern), then IMPORT INTO (a few minutes)
curl -fsSL -o perf_gen_csv.py https://raw.githubusercontent.com/sudsk/crdb2spanner/main/scripts/perf_gen_csv.py
python3 perf_gen_csv.py --rows 10000000 --files 8 --out <store>/extern/perf   # prints the IMPORT statement
$CSQL -e "<the printed IMPORT INTO statement>"
# slow alternative (~3,000 rows/s on one 4-vCPU node): ./perf_seed.sh 10000000
$CSQL -e "SELECT count(*), pg_size_pretty(sum(range_size)) FROM perf.public.items, [SHOW RANGES FROM TABLE perf.public.items WITH DETAILS]" 2>/dev/null || true
```

## 2. Job, schema and the CDC notification (operator VM)

```bash
mkdir -p ~/migrations/perf && cd ~/migrations/perf
curl -fsSL -o job.yaml https://raw.githubusercontent.com/sudsk/crdb2spanner/main/tests/perf/job.perf.yaml
# set source.dsn like your other job (host, sslrootcert), then:
export CFG=job.yaml
gcloud storage buckets notifications create gs://$BUCKET --topic projects/$SPANNER_PROJECT/topics/c2s-perf-cdc \
  --event-types OBJECT_FINALIZE --object-prefix perf/cdc/ --payload-format json
gcloud pubsub subscriptions create c2s-perf-cdc --topic c2s-perf-cdc --project $SPANNER_PROJECT \
  --ack-deadline 120 --message-retention-duration 7d
crdb2spanner assess -c $CFG && crdb2spanner convert -c $CFG
crdb2spanner schema apply -c $CFG --phase tables --create-database
```

## 3. Bulk load (record each time)

```bash
time crdb2spanner snapshot -c $CFG                        # changefeed scan as of T0
gcloud storage du -s gs://$BUCKET/perf/snapshot; gcloud storage ls -r gs://$BUCKET/perf/snapshot | grep -c ndjson
time crdb2spanner load -c $CFG -- "${DF[@]}" --job_name c2s-perf-load \
  --machine_type n2-standard-4 --max_num_workers 10
time crdb2spanner validate -c $CFG --as-of <T0>
time crdb2spanner schema apply -c $CFG --phase indexes
```

From the Dataflow job page: elapsed time, workers used, and the throughput of the `Apply` step.

## 4. CDC throughput

```bash
crdb2spanner changefeed create -c $CFG
crdb2spanner replicate -c $CFG --source gcs_notify -- "${DF[@]}" --job_name c2s-perf-cdc \
  --enable_streaming_engine --machine_type n2-standard-4 --max_num_workers 10
```

When it is running, on the CockroachDB VM, one step at a time:

```bash
./perf_writes.sh 500 300       # 500 rows/s for 5 minutes
./perf_writes.sh 2000 300
./perf_writes.sh 5000 300
```

For each step note the job's data freshness (lag) at the end: flat means it keeps up at that rate.
The rate CockroachDB actually achieved is in its DB Console (SQL statements per second). After the
last step, wait for the lag to settle, then `crdb2spanner validate -c $CFG`.

## 5. Clean up

Drain the streaming job, `crdb2spanner changefeed cancel -c $CFG`, delete the notification and
subscription, and `gcloud spanner instances delete c2s-perf`.

## Results

| Date | Source | Spanner | Dataflow | Rows / size | Scan | Load | Validate | CDC |
|---|---|---|---|---|---|---|---|---|
| 2026-12-09 | CockroachDB v24.3, 1 node, e2-standard-4, SSD | 1,000 PU, regional | n2-standard-4, autoscaling (3 for load, 1 to 4 for CDC) | 10M rows, 4.9 GB JSON in 286 files | 7 min 32 s (~22,000 rows/s) | 22 min 53 s (~15,000 rows/s writing) | counts 10M = 10M at T0 | ~490 rows/s of updates for 10 min; all 292,447 applied, caught up ~5 min after writes stopped |
