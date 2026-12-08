# Status

## Test status

`scripts/e2e_torture.sh` builds a schema of 11 tables designed to break a migration. It loads it, runs 10 CDC scenarios and validates source against target after every step (details in [tests/e2e/README.md](../tests/e2e/README.md)).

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
| Real Spanner + Dataflow (`scripts/e2e_gcp.sh`, [docs/test-project.md](test-project.md)) | Passing on a Spanner free trial instance: schema (all 31 DDL statements, incl. native `uuid`, bit-reversed sequences, generated columns); `EXPORT` to Cloud Storage; Dataflow bulk load; streaming CDC (changefeeds → Cloud Storage → bucket notifications → streaming Dataflow → Spanner) validated exact on all 11 tables after each of scenarios 01, 02, 03, 05, 06, 07, 10 (converged in 30 s; 210 s for the 20,000-row transaction); secondary indexes; FKs, CHECK and TTL after cutover |
| Changefeed-based snapshot (`snapshot.method: changefeed`, the default; `export` stays available) | Passing on GCP (secure CockroachDB VM): 11 scan changefeeds at T0, Dataflow load validated exact at T0. The first run found that `updated` is rejected with `initial_scan = 'only'`, and that JSONB values with non-integer numbers failed to write (CDC too); both fixed |
| Data only on real Spanner + Dataflow (`tests/e2e/job.torture-uat.gcp.yaml`) | Passing: promoted DDL installed first, `schema check` (caught drift against an out-of-date DDL; 0 blockers once regenerated), FK drop, Dataflow bulk load validated exact at T0, `sequences sync`, streaming CDC validated exact; Dataflow workers on the pre-built image |
| Separate CockroachDB VM, secure, least privilege (operator on another VM, installed tool) | Passing: TLS with `verify-full` and a read-only password user; the node's own service account with only `storage.objectUser` and the `devstorage.read_write` scope writes the `EXPORT` and changefeed files (`AUTH=implicit`); per-job bucket notification; Dataflow load validated exact at T0; streaming CDC validated exact after scenarios 01, 02, 03, 05, 06, 07, 10, then `sequences sync`, changefeeds cancelled, post-cutover DDL. Found: in scenario 02, 52 of 111 primary-key changes on `customers` went to the DLQ because the new row's insert reached Spanner before the old row's delete (unique `email` index); recovered by a batch file replay. A first fix retried in place, and on the re-run 6 of 111 still reached the DLQ: two shards each waited for a delete queued behind the other. Now such writes are retried in a separate stage (streaming: per-shard state and timers; batch: after all other writes), so no shard waits: re-run on GCP, all 111 primary-key changes applied, validated exact, DLQ empty. A batch replay also hit a Spanner client bug (a failed session checkout leaves the thread marked as in a transaction, so later writes fail with "nested transactions"); worked around, and the replay then recovered the rows. Torture suite: 0 failures after these changes |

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
