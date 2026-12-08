# Operations

Shared by the full migration, data-only and CDC-only paths ([usage](usage.md)).

## Operating CDC

`changefeed create` starts one CockroachDB changefeed per table at `cursor = T0` (`WITH diff` for tables keyed by a natural key). `replicate` applies the changes to Spanner:

| `--source` | Reads | Use |
|---|---|---|
| `gcs_notify` | Changefeed files in Cloud Storage, announced by bucket notifications on one Pub/Sub subscription (`cdc.notify_subscription`) | Dataflow streaming. The usual choice on GCP. Needs a bucket notification for the job's CDC folder ([GCP runbook A8](gcp-runbook.md#a8-cdc-notification-per-job)) |
| `files` | Changefeed files (`gs://` or a local directory). Without `--follow`: one batch pass over what exists. With `--follow`: keeps picking up new files | Locally, `--follow` polls every few seconds; on Dataflow it is a streaming job |
| `pubsub` | One Pub/Sub topic per table (changefeed sink `gcpubsub://`) | When the changefeeds write to Pub/Sub instead of files |

- **Safe to replay and restart.** In strict mode (default), the newest change per row wins on the CockroachDB timestamp, and that's recorded in Spanner, so files can be read again, out of order, or after a crash or restart without harm.
- **Lag:** `crdb2spanner changefeed list -c $CFG` shows each changefeed's lag; `validate` shows whether Spanner has caught up.
- **Pause / resume:** on CockroachDB, `PAUSE JOB <id>` / `RESUME JOB <id>` (IDs from `changefeed list`). Changes made meanwhile are emitted on resume. Stop the Dataflow job with **drain**, not cancel, to finish in-flight work.
- **Bad messages** go to the dead-letter queue (`apply.dlq_path`); replication carries on.
- **Unique values changing hands.** When a row takes over a unique value from another (a primary-key change, or a delete and re-insert with the same email), the delete and the insert can reach Spanner in either order. If the insert comes first, Spanner's unique index rejects it until the delete commits. The insert is set aside and retried with backoff in a separate stage (so other writes, including that delete, keep flowing) for `apply.constraint_retry_s` (default 600 s) before it goes to the DLQ. The window must cover the longest replication lag the job may see (a large transaction, a restart backlog); raise it for sources with long batch jobs. The `spanner/ops_constraint_retried` and `ops_constraint_cleared` counters in the Dataflow job show how often this happens.
- **Before cutover, check the DLQ is empty.** Anything in it is missing from Spanner. Once the cause is fixed, replay the change files with a batch `replicate --source files` (safe, see above) and validate again.
- **Source schema change:** the affected changefeed stops (`schema_change_policy=stop`), the others keep running. Apply the equivalent change on Spanner, then restart that table from where it stopped:
  ```bash
  crdb2spanner changefeed cancel -c $CFG -t <table>
  crdb2spanner changefeed create -c $CFG -t <table> --cursor <high_water_timestamp>   # SHOW CHANGEFEED JOB <id>
  ```

## Cutover

1. Stop application writes to CockroachDB.
2. Note the freeze point: `SELECT cluster_logical_timestamp();` on CockroachDB.
3. Wait until every changefeed's lag is near zero (`changefeed list`) and the replicate job has no backlog.
4. `crdb2spanner validate -c $CFG --as-of <freeze point>` until every table is `OK`.
5. `crdb2spanner sequences sync -c $CFG`: skip ranges from the final source values.
6. Drain the replicate job; cancel the changefeeds (`changefeed cancel`).
7. Switch the application to Spanner.
8. `schema apply --phase post` (full migration) or `--phase fk_readd` (data only, CDC only).

Downtime is the write freeze in steps 1–7, usually minutes.

## Re-running and recovery

```bash
crdb2spanner changefeed cancel -c $CFG [-t <table>]          # stop changefeeds (all or some tables)
crdb2spanner truncate-target   -c $CFG [-t <table>] --yes    # empty Spanner tables (and their shadow tables)
crdb2spanner count             -c $CFG [-t <table>]          # source vs target row counts
crdb2spanner status            -c $CFG                       # job phase, T0, changefeeds
```

- **Start again:** cancel the changefeeds, `truncate-target`, then `snapshot` (new T0), `load`, `changefeed create`.
- **One table:** limit the job to it with `tables: [<table>]` in the job YAML (`snapshot` and `load` follow the YAML; most other commands also take `-t`), then the same sequence.
- A snapshot must be taken and its changefeeds created within the source's garbage-collection window (`gc.ttlseconds`); `snapshot` warns when it is short.
