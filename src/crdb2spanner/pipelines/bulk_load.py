"""Bulk load: the T0 snapshot -> Spanner.

``snapshot.method: export``      Parquet from EXPORT ... AS OF SYSTEM TIME T0
``snapshot.method: changefeed``  JSON files from scan-only changefeeds at cursor T0 (parsed and
                                 converted exactly like CDC files)

Run locally (DirectRunner) or on Dataflow:

    crdb2spanner load --config job.yaml -- --runner DataflowRunner --project P \
        --region europe-west2 --temp_location gs://bkt/tmp --extra_package dist/crdb2spanner-*.tar.gz
"""

from __future__ import annotations

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions

from ..config import JobConfig
from ..schema.mapping import MappingSpec
from .common.io import ShardAndBatch, WriteDlq, pick_local_runner, ship_package
from .common.ops import DLQ, RowToOp
from .common.spanner_sink import SpannerApply


def build(p: beam.Pipeline, cfg: JobConfig, mapping: MappingSpec, read_path: str, tables: list[str]):
    mapping_json = mapping.to_json()
    dlqs = []
    for table in tables:
        if cfg.snapshot.method == "changefeed":
            from .cdc_apply import RESOLVED, ParseMessage, _read_files_table
            from .common.ops import EventToOp

            lines = _read_files_table(p, read_path, table, follow=False, interval_s=0)
            parsed = lines | f"Parse[{table}]" >> beam.ParDo(
                ParseMessage(table, default_ts="0")).with_outputs(DLQ, RESOLVED, main="events")
            dlqs.append(parsed[DLQ])
            ops = parsed.events | f"ToOp[{table}]" >> beam.ParDo(EventToOp(mapping_json)).with_outputs(DLQ, main="ops")
        else:
            pattern = f"{read_path.rstrip('/')}/{table}/*.parquet"  # EXPORT writes export<id>-n<node>.<n>.parquet
            rows = p | f"Read[{table}]" >> beam.io.ReadFromParquet(pattern)
            ops = rows | f"ToOp[{table}]" >> beam.ParDo(RowToOp(mapping_json, table)).with_outputs(DLQ, main="ops")
        dlqs.append(ops[DLQ])
        written = (
            ops.ops
            | f"Batch[{table}]" >> ShardAndBatch(cfg.apply.num_shards, cfg.apply.batch_size)
            | f"Write[{table}]" >> beam.ParDo(SpannerApply(
                cfg.target.project, cfg.target.instance, cfg.target.database, mapping_json,
                mode="bulk", emulator_host=cfg.target.emulator_host,
                max_commit_delay_ms=cfg.apply.max_commit_delay_ms, commit_timeout_s=cfg.apply.commit_timeout_s,
                max_mutations=cfg.apply.max_mutations_per_commit,
                transaction_tag=f"c2s-{cfg.job_id}",
                constraint_retry_s=0)).with_outputs(DLQ, main="ok")  # a snapshot duplicate is real
        )
        dlqs.append(written[DLQ])
    (dlqs | "FlattenDlq" >> beam.Flatten() | "Dlq" >> WriteDlq(cfg.apply, "bulk", streaming=False))


def run(cfg: JobConfig, mapping: MappingSpec, read_path: str, tables: list[str], beam_args: list[str]):
    beam_args = ship_package(beam_args)
    opts = PipelineOptions(beam_args, save_main_session=False)
    pick_local_runner(opts, streaming=False)
    with beam.Pipeline(options=opts) as p:
        build(p, cfg, mapping, read_path, tables)
