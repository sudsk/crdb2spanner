# Development and self-test

## Try it locally (demo and self-test)

Runs the whole flow on one machine against throwaway databases in Docker: a sample CockroachDB and the Spanner emulator. Use it to see how the tool works, or to check a change to the tool before using it on real databases. It costs nothing and touches no GCP resources. For real migrations, see [Usage](usage.md) and the [GCP runbook](gcp-runbook.md).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest -q                      # unit + DirectRunner tests, no containers needed
./scripts/local_e2e.sh         # CockroachDB (movr) -> Spanner emulator, full flow + validation
./scripts/e2e_torture.sh       # incompatibilities schema + CDC failure scenarios (tests/e2e/README.md)
./scripts/e2e_multiregion.sh   # 3-region CockroachDB: REGIONAL BY ROW / GLOBAL / BY TABLE
```

See [test-environment.md](test-environment.md) for the machine setup and the sample databases.

## Repository layout

```
crdb2spanner/
├── README.md · ARCHITECTURE.md · PROVENANCE.md
├── docker-compose.yml           # CockroachDB + movr, Spanner emulator, Pub/Sub emulator
├── docs/                        # usage, operations, incompatibilities, type-mapping, gcp-runbook, test-project,
│                                # status, development, comparison, test-environment
├── examples/                    # job.local.yaml, job.gcp.yaml, wave.template.yaml
├── scripts/                     # local_e2e.sh, e2e_torture.sh, e2e_multiregion.sh, e2e_gc_window.sh,
│                                # e2e_gcp.sh, gcp_setup.sh / gcp_teardown.sh, replay_to_pubsub.py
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
