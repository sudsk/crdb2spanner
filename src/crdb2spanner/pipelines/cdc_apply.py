"""CDC apply: CockroachDB changefeed messages -> Spanner.

Sources
  pubsub      one subscription per table (streaming)
  files       changefeed cloud-storage sink output (gs:// or local nodelocal dir);
              batch replay by default, ``follow=True`` to watch for new files
  gcs_notify  changefeed files in Cloud Storage, announced by bucket notifications on one
              Pub/Sub subscription (streaming; no listing/polling of the bucket)

Flow (ARCHITECTURE.md 4.6)
  parse -> [resolved -> watermark metrics]
        -> data -> latest-per-key (stateful LWW in streaming / CombinePerKey in batch)
        -> mapping transform -> shard + batch -> SpannerApply(strict|fast) -> DLQ
"""

from __future__ import annotations

import json
import logging
import os

import apache_beam as beam
from apache_beam.io import fileio
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from ..config import JobConfig
from ..schema.mapping import MappingSpec
from .common.envelope import ChangeEvent, EnvelopeError, ResolvedEvent, parse_message
from .common.io import ShardAndBatch, WriteDlq, pick_local_runner, shard_key, ship_package
from .common.lww import LatestWinsDoFn
from .common.ops import DLQ, EventToOp, dlq_record
from .common.spanner_sink import RETRY, ConstraintRetry, SpannerApply

log = logging.getLogger(__name__)
RESOLVED = "resolved"


class ParseMessage(beam.DoFn):
    """``table=None``: elements are (table, line) pairs (gcs_notify source)."""

    def __init__(self, table: str | None, topic_prefix: str = "", default_ts: str | None = None):
        self.table, self.topic_prefix, self.default_ts = table, topic_prefix, default_ts
        self.bad = Metrics.counter("cdc", "parse_errors")

    def process(self, data):
        table = self.table
        if table is None:
            table, data = data
        try:
            ev = parse_message(data, table=table, topic_prefix=self.topic_prefix, default_ts=self.default_ts)
        except EnvelopeError as e:
            self.bad.inc()
            yield beam.pvalue.TaggedOutput(DLQ, dlq_record(
                "parse", data.decode("utf-8", "replace") if isinstance(data, bytes) else data, e))
            return
        if isinstance(ev, ResolvedEvent):
            yield beam.pvalue.TaggedOutput(RESOLVED, ev)
        else:
            yield ev


class TrackResolved(beam.DoFn):
    """Exports per-table resolved timestamp (ms) as a gauge; M2 persists it for cutover gating."""

    def process(self, ev: ResolvedEvent):
        Metrics.gauge("cdc_resolved_ms", ev.table).set(ev.hlc.wall // 1_000_000)
        log.info("resolved %s %s", ev.table, ev.hlc)
        yield ev


def readable(path: str) -> bool:
    """Local files written by a container may still be root-only; object stores are always readable."""
    if "://" in path and not path.startswith("file://"):
        return True
    return os.access(path.replace("file://", "", 1), os.R_OK)


class SkipUnreadable(beam.DoFn):
    """Drop files the pipeline user cannot read yet (written after the flush point; the next replay
    or the watcher picks them up) instead of failing the whole run."""

    def __init__(self):
        self.skipped = Metrics.counter("cdc", "files_skipped_unreadable")

    def process(self, md):
        if readable(md.path):
            yield md
        else:
            self.skipped.inc()
            # RESOLVED files only carry a checkpoint timestamp (no rows) and are written
            # continuously, so a just-created one is routine; only data files merit a warning
            level = logging.DEBUG if md.path.endswith(".RESOLVED") else logging.WARNING
            log.log(level, "skipping unreadable CDC file (will be picked up later): %s", md.path)


def _latest(events):
    events = list(events)
    # same HLC: an upsert beats a delete (see envelope.supersedes)
    return max(events, key=lambda e: (e.hlc, not e.is_delete)) if events else None


def notified_file(attributes: dict, base: str, tables: set[str]):
    """Cloud Storage notification attributes -> (table, gs:// path) for a changefeed file under
    ``base`` (gs://bucket/prefix), or None (other events, other prefixes, other tables)."""
    if attributes.get("eventType") != "OBJECT_FINALIZE":
        return None
    path = f"gs://{attributes.get('bucketId')}/{attributes.get('objectId', '')}"
    root = base.rstrip("/") + "/"
    if not path.startswith(root) or not path.endswith((".ndjson", ".json", ".RESOLVED")):
        return None
    table = path[len(root):].split("/", 1)[0]
    return (table, path) if table in tables else None


def resolved_from_name(path: str) -> str | None:
    """A changefeed ``<YYYYMMDDHHMMSS><9-digit ns><10-digit logical>.RESOLVED`` file holds only
    ``{"resolved": "<hlc>"}`` and its name encodes the same HLC, so there is no need to open it.
    Returns that line, or None if the name is not in that form."""
    name = path.rsplit("/", 1)[-1]
    if not name.endswith(".RESOLVED"):
        return None
    stem = name[: -len(".RESOLVED")]
    if len(stem) != 33 or not stem.isdigit():
        return None
    import calendar
    import time as _time

    try:
        secs = calendar.timegm(_time.strptime(stem[:14], "%Y%m%d%H%M%S"))
    except ValueError:
        return None
    return json.dumps({"resolved": f"{secs * 10**9 + int(stem[14:23])}.{stem[23:]}"})


def file_lines(path: str) -> list[str]:
    """Non-empty lines of a changefeed file (RESOLVED files are read from their name)."""
    synth = resolved_from_name(path)
    if synth is not None:
        return [synth]
    from apache_beam.io.filesystems import FileSystems

    with FileSystems.open(path) as f:
        return [ln for ln in f.read().decode("utf-8").splitlines() if ln.strip()]


class ReadNotifiedFile(beam.DoFn):
    """(table, path) -> (table, line) for every line of the changefeed file."""

    def __init__(self):
        self.files = Metrics.counter("cdc", "notified_files")
        self.resolved = Metrics.counter("cdc", "resolved_from_name")

    def process(self, item):
        table, path = item
        self.files.inc()
        if path.endswith(".RESOLVED") and resolved_from_name(path) is not None:
            self.resolved.inc()
        for ln in file_lines(path):
            yield table, ln


def _read_notified(p, cfg: JobConfig, tables: list[str]):
    from apache_beam.io.gcp.pubsub import ReadFromPubSub

    if not cfg.cdc.notify_subscription:
        raise ValueError("cdc.notify_subscription is required for source=gcs_notify")
    if not (cfg.cdc.files_read_path or "").startswith("gs://"):
        raise ValueError("source=gcs_notify needs cdc.files_read_path = gs://bucket/prefix")
    base, wanted = cfg.cdc.files_read_path, set(tables)
    return (
        p
        | "Notifications" >> ReadFromPubSub(subscription=cfg.cdc.notify_subscription, with_attributes=True)
        | "ToFile" >> beam.Map(lambda m: notified_file(m.attributes or {}, base, wanted))
        | "OnlyChangefeedFiles" >> beam.Filter(lambda x: x is not None)
        # a reshuffle spreads big batches of new files across workers before reading them
        | "SpreadFiles" >> beam.Reshuffle()
        | "ReadFile" >> beam.ParDo(ReadNotifiedFile())
    )


def _read_files_table(p, base: str, table: str, follow: bool, interval_s: int, paths: list[str] | None = None):
    """Changefeed cloud-storage sink: <base>/<table>/[YYYY-MM-DD/]<ts>-...-<topic>-<n>.ndjson
    plus <ts>.RESOLVED files. ``paths`` restricts the read to an explicit file list (local follow)."""
    root = f"{base.rstrip('/')}/{table}"
    patterns = [f"{root}/*", f"{root}/*/*"]
    matches = []
    if paths is not None:
        matches.append(p | f"Files[{table}]" >> beam.Create(sorted(paths)) | f"MatchAll[{table}]" >> fileio.MatchAll())
        patterns = []
    for i, pat in enumerate(patterns):
        if follow:
            m = p | f"Watch[{table}/{i}]" >> fileio.MatchContinuously(pat, interval=interval_s)
        else:
            m = p | f"Match[{table}/{i}]" >> fileio.MatchFiles(pat, empty_match_treatment=fileio.EmptyMatchTreatment.ALLOW)
        matches.append(m)
    return (
        matches
        | f"FlatMatches[{table}]" >> beam.Flatten()
        | f"OnlyCdcFiles[{table}]" >> beam.Filter(
            lambda md: md.path.endswith(".ndjson") or md.path.endswith(".RESOLVED")
            or md.path.endswith(".json"))
        | f"Readable[{table}]" >> beam.ParDo(SkipUnreadable())
        | f"Paths[{table}]" >> beam.Map(lambda md: md.path)
        # the match yields one bundle of file names; spread it so files are read in parallel
        # (and autoscaling has work to hand to new workers)
        | f"Spread[{table}]" >> beam.Reshuffle()
        | f"Lines[{table}]" >> beam.FlatMap(file_lines)
    )


def build(p: beam.Pipeline, cfg: JobConfig, mapping: MappingSpec, tables: list[str], *,
          source: str, streaming: bool, follow: bool = False, poll_interval_s: int = 10,
          paths: dict[str, list[str]] | None = None):
    mapping_json = mapping.to_json()
    events, dlqs, resolved = [], [], []

    if source == "gcs_notify":
        parsed = _read_notified(p, cfg, tables) | "Parse" >> beam.ParDo(
            ParseMessage(None, cfg.cdc.topic_prefix)).with_outputs(DLQ, RESOLVED, main="events")
        events.append(parsed.events)
        dlqs.append(parsed[DLQ])
        resolved.append(parsed[RESOLVED])
        tables = []

    for table in tables:
        if source == "pubsub":
            from apache_beam.io.gcp.pubsub import ReadFromPubSub

            sub = (f"projects/{cfg.cdc.pubsub_project}/subscriptions/"
                   f"{cfg.cdc.topic_prefix}{table}{cfg.cdc.subscription_suffix}")
            raw = p | f"PubSub[{table}]" >> ReadFromPubSub(subscription=sub)
        elif source == "files":
            if not cfg.cdc.files_read_path:
                raise ValueError("cdc.files_read_path is required for source=files")
            raw = _read_files_table(p, cfg.cdc.files_read_path, table, follow, poll_interval_s,
                                    None if paths is None else paths.get(table, []))
        else:
            raise ValueError(source)

        parsed = raw | f"Parse[{table}]" >> beam.ParDo(
            ParseMessage(table, cfg.cdc.topic_prefix)).with_outputs(DLQ, RESOLVED, main="events")
        events.append(parsed.events)
        dlqs.append(parsed[DLQ])
        resolved.append(parsed[RESOLVED])

    _ = (resolved | "FlattenResolved" >> beam.Flatten() | "TrackResolved" >> beam.ParDo(TrackResolved()))

    all_events = events | "FlattenEvents" >> beam.Flatten()
    keyed = all_events | "KeyByPk" >> beam.Map(lambda e: (e.key_id(), e))
    if streaming:
        latest = keyed | "LatestWins" >> beam.ParDo(LatestWinsDoFn())
    else:
        latest = (keyed | "GroupPk" >> beam.GroupByKey()
                  | "PickLatest" >> beam.Map(lambda kv: _latest(kv[1]))
                  | "NotNone" >> beam.Filter(lambda e: e is not None))

    ops = latest | "ToOps" >> beam.ParDo(EventToOp(mapping_json)).with_outputs(DLQ, main="ops")
    dlqs.append(ops[DLQ])

    sink_args = (cfg.target.project, cfg.target.instance, cfg.target.database, mapping_json)
    sink_kw = dict(mode=cfg.apply.mode, emulator_host=cfg.target.emulator_host,
                   max_commit_delay_ms=cfg.apply.max_commit_delay_ms, commit_timeout_s=cfg.apply.commit_timeout_s,
                   max_mutations=cfg.apply.max_mutations_per_commit, transaction_tag=f"c2s-{cfg.job_id}",
                   constraint_retry_s=cfg.apply.constraint_retry_s)
    written = (
        ops.ops
        | "ShardBatch" >> ShardAndBatch(cfg.apply.num_shards, cfg.apply.batch_size,
                                        cfg.apply.max_batch_latency_s if streaming else None)
        | "Apply" >> beam.ParDo(SpannerApply(*sink_args, **sink_kw, defer_constraint=True))
        .with_outputs(DLQ, RETRY, main="ok")
    )
    dlqs.append(written[DLQ])
    # writes rejected by a unique index (a value moving between rows, its delete not yet applied):
    # retried away from the main stage so no shard waits for another
    n = cfg.apply.num_shards
    keyed_retry = written[RETRY] | "RetryKey" >> beam.Map(lambda op: (shard_key(op, n), op))
    if streaming:
        retried = keyed_retry | "Retry" >> beam.ParDo(ConstraintRetry(*sink_args, **sink_kw)).with_outputs(DLQ, main="ok")
    else:  # batch: the GroupByKey waits for every other write, then the retry may still wait in place
        retried = (keyed_retry | "RetryAfterAll" >> beam.GroupByKey()
                   | "Retry" >> beam.ParDo(SpannerApply(*sink_args, **sink_kw)).with_outputs(DLQ, main="ok"))
    dlqs.append(retried[DLQ])
    _ = dlqs | "FlattenDlq" >> beam.Flatten() | "Dlq" >> WriteDlq(cfg.apply, "cdc", streaming)


def list_cdc_files(base: str, tables: list[str], settle_s: float = 0) -> dict[str, list[str]]:
    """Readable changefeed files per table; ``settle_s`` skips files modified in the last few seconds
    (possibly still being written)."""
    import time

    from apache_beam.io.filesystems import FileSystems

    now = time.time()
    out = {}
    for t in tables:
        root = f"{base.rstrip('/')}/{t}"
        res = FileSystems.match([f"{root}/*", f"{root}/*/*"])
        out[t] = sorted(
            m.path for r in res for m in r.metadata_list
            if m.path.endswith((".ndjson", ".json", ".RESOLVED")) and readable(m.path)
            and (not settle_s or not m.last_updated_in_seconds or now - m.last_updated_in_seconds >= settle_s))
    return out


def follow_locally(cfg: JobConfig, mapping: MappingSpec, tables: list[str], beam_args: list[str], *,
                   poll_interval_s: float = 5, settle_s: float = 2, max_rounds: int | None = None):
    """``--follow`` on a local runner: poll for new changefeed files and apply each new set with a
    short batch pipeline.

    Beam's local streaming runners are unreliable with continuously-matched files (version-dependent
    failures in Watch/GroupByKey replacement), so locally we poll instead. Re-applying a file is safe
    (strict mode keeps last-writer-wins across rounds and restarts), so a restarted follower simply
    starts from the beginning. Dataflow uses the real streaming pipeline.
    """
    import time

    seen: set[str] = set()
    rounds = 0
    print(f"following {cfg.cdc.files_read_path} every {poll_interval_s}s (local polling mode)", flush=True)
    while max_rounds is None or rounds < max_rounds:
        rounds += 1
        found = list_cdc_files(cfg.cdc.files_read_path, tables, settle_s)
        new = {t: [f for f in fs if f not in seen] for t, fs in found.items()}
        n = sum(len(v) for v in new.values())
        if n:
            opts = PipelineOptions(beam_args, save_main_session=False)
            pick_local_runner(opts, streaming=False)
            p = beam.Pipeline(options=opts)
            build(p, cfg, mapping, tables, source="files", streaming=False, paths=new)
            p.run().wait_until_finish()
            for v in new.values():
                seen.update(v)
            print(f"round {rounds}: applied {n} new file(s)", flush=True)
        time.sleep(poll_interval_s)


def _local_runner(beam_args: list[str]) -> bool:
    from .common.io import LOCAL_RUNNERS

    runner = PipelineOptions(beam_args).view_as(StandardOptions).runner
    return runner in LOCAL_RUNNERS or runner in ("FnApiRunner", "PrismRunner", "BundleBasedDirectRunner")


def count_cdc_files(base: str, tables: list[str]) -> dict[str, int]:
    """Number of changefeed files visible to the pipeline, per table (files source)."""
    from apache_beam.io.filesystems import FileSystems

    out = {}
    for t in tables:
        root = f"{base.rstrip('/')}/{t}"
        pats = [f"{root}/*", f"{root}/*/*"]
        res = FileSystems.match(pats)
        out[t] = sum(1 for r in res for m in r.metadata_list
                     if m.path.endswith((".ndjson", ".json", ".RESOLVED")) and readable(m.path))
    return out


def run(cfg: JobConfig, mapping: MappingSpec, tables: list[str], beam_args: list[str], *,
        source: str, follow: bool = False):
    if source == "files" and follow and _local_runner(beam_args) and not os.environ.get("C2S_LOCAL_STREAMING"):
        return follow_locally(cfg, mapping, tables, beam_args)
    if source == "files" and not follow:
        counts = count_cdc_files(cfg.cdc.files_read_path, tables)
        log.info("CDC files per table: %s", counts)
        print("CDC files per table: " + ", ".join(f"{t}={n}" for t, n in counts.items()))
        if sum(counts.values()) == 0:
            raise RuntimeError(
                f"no changefeed files found under {cfg.cdc.files_read_path} - check the changefeeds are "
                "running and that this user can read the directory (files written by a container may be "
                "root-only)")
    beam_args = ship_package(beam_args)
    opts = PipelineOptions(beam_args, save_main_session=False)
    if source == "gcs_notify":
        follow = False  # always streaming; the notifications drive it
    streaming = source in ("pubsub", "gcs_notify") or follow
    if streaming:
        opts.view_as(StandardOptions).streaming = True
    pick_local_runner(opts, streaming)
    p = beam.Pipeline(options=opts)
    build(p, cfg, mapping, tables, source=source, streaming=streaming, follow=follow)
    result = p.run()
    if not streaming or opts.view_as(StandardOptions).runner in (None, "DirectRunner", "FnApiRunner", "PrismRunner"):
        result.wait_until_finish()
    elif hasattr(result, "job_id"):
        print(f"streaming job submitted: {result.job_id()}", flush=True)
    return result


__all__ = ["build", "run", "ChangeEvent"]
