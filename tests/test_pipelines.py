"""Pipeline correctness: duplicates, reordering and deletes must converge to the source's
final state. Spanner is replaced by an in-memory fake that applies ops with the same
semantics, so these run on DirectRunner with no cloud dependencies."""

import json
import random
import threading

import apache_beam as beam
import pytest
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to

from crdb2spanner.config import ApplyConfig, CdcConfig, JobConfig, SourceConfig, TargetConfig
from crdb2spanner.pipelines import cdc_apply
from crdb2spanner.pipelines.common import spanner_sink
from crdb2spanner.pipelines.common.envelope import HLC, ChangeEvent
from crdb2spanner.pipelines.common.lww import LatestWinsDoFn
from crdb2spanner.pipelines.common.ops import Op
from crdb2spanner.schema.converter import convert
from crdb2spanner.validate.compare import Side

# ------------------------------------------------------------------------------ fakes
STORE: dict = {}
LOCK = threading.Lock()


class FakeSpannerApply(beam.DoFn):
    """Applies batches to STORE with fast-mode semantics (in-batch dedupe, blind write)."""

    def __init__(self, *a, **kw):
        pass

    def process(self, element):
        _, ops = element
        with LOCK:
            for op in spanner_sink.dedupe(ops):
                k = (op.target_table, op.key)
                if op.kind == "delete":
                    STORE.pop(k, None)
                else:
                    STORE[k] = op.row
        return []


def _line(key, after, hlc):
    return json.dumps({"after": after, "key": key, "updated": str(hlc)})


@pytest.fixture
def job(tmp_path, movr_catalog):
    cfg = JobConfig(
        job_id="t", source=SourceConfig(database="movr", dsn="postgresql://x"),
        target=TargetConfig(project="p", instance="i", database="d"),
        cdc=CdcConfig(sink="files", files_read_path=str(tmp_path / "cdc")),
        apply=ApplyConfig(mode="fast", num_shards=4, batch_size=3, dlq_path=str(tmp_path / "dlq")),
        work_dir=str(tmp_path / "jobs"),
    )
    mapping = convert(movr_catalog, strict_shadow=False).mapping
    return cfg, mapping, tmp_path


def test_cdc_files_replay_converges(job, monkeypatch):
    cfg, mapping, tmp = job
    monkeypatch.setattr(cdc_apply, "SpannerApply", FakeSpannerApply)
    STORE.clear()

    u = lambda i: f"00000000-0000-0000-0000-{i:012d}"  # noqa: E731
    lines, expected = [], {}
    for i in range(30):
        key = ["rome", u(i)]
        versions = [{"id": u(i), "city": "rome", "name": f"v{v}"} for v in range(3)]
        for v, after in enumerate(versions):
            lines.append(_line(key, after, HLC(1000 + v, i)))
        if i % 5 == 0:  # deleted at the end
            lines.append(_line(key, None, HLC(2000, i)))
        else:
            expected[("users", ("rome", u(i)))] = "v2"
    lines += lines[:20]  # duplicates
    random.Random(7).shuffle(lines)  # out of order
    lines.append(json.dumps({"after": {"x": 1}, "key": "oops", "updated": "1.0"}))  # poison

    d = tmp / "cdc" / "users" / "2026-10-25"
    d.mkdir(parents=True)
    (d / "202610251200000000000000000-a-users-1.ndjson").write_text("\n".join(lines[:60]) + "\n")
    (d / "202610251200100000000000000-b-users-1.ndjson").write_text("\n".join(lines[60:]) + "\n")
    (tmp / "cdc" / "users" / "202610251200200000000000000.RESOLVED").write_text('{"resolved":"3000.0000000000"}')

    with TestPipeline() as p:
        cdc_apply.build(p, cfg, mapping, ["users"], source="files", streaming=False)

    got = {k: v["name"] for k, v in STORE.items()}
    assert got == expected
    dlq = list((tmp / "dlq").glob("cdc*.jsonl"))
    assert dlq and "no key array" in dlq[0].read_text()


def test_lww_streaming_drops_stale_and_duplicates():
    def ev(v, hlc):
        return ChangeEvent("users", ("rome", "a"), {"name": v}, HLC(hlc))

    stream = (TestStream()
              .add_elements([("k", ev("new", 5))])
              .add_elements([("k", ev("old", 3)), ("k", ev("new", 5))])  # stale + duplicate
              .add_elements([("k", ev("newer", 9))])
              .advance_watermark_to_infinity())
    with TestPipeline(options=beam.options.pipeline_options.PipelineOptions(streaming=True)) as p:
        out = (p | stream | beam.ParDo(LatestWinsDoFn()) | beam.Map(lambda e: e.after["name"]))
        assert_that(out, equal_to(["new", "newer"]))


def test_dedupe_keeps_newest_and_bulk_last():
    a = Op("t", "t", "upsert", (1,), {"id": 1, "v": "a"}, HLC(5))
    b = Op("t", "t", "upsert", (1,), {"id": 1, "v": "b"}, HLC(3))
    c = Op("t", "t", "delete", (1,), None, HLC(7))
    assert spanner_sink.dedupe([a, b]) == [a]
    assert spanner_sink.dedupe([b, c, a]) == [c]
    x = Op("t", "t", "upsert", (2,), {"id": 2}, None)
    y = Op("t", "t", "upsert", (2,), {"id": 2, "v": 1}, None)
    assert spanner_sink.dedupe([x, y]) == [y]


class FakeTxn:
    def __init__(self, shadow_rows):
        self.shadow_rows, self.writes, self.deletes = shadow_rows, [], []

    def read(self, table, columns, keyset):
        return [r for r in self.shadow_rows if list(r[:-3]) in keyset.keys]

    def insert_or_update(self, table, columns, values):
        self.writes.append((table, columns, values))

    def delete(self, table, keyset):
        self.deletes.append((table, keyset.keys))


def test_strict_mode_skips_ops_older_than_shadow():
    from google.cloud import spanner

    sink = spanner_sink.SpannerApply("p", "i", "d", "{}", mode="strict")
    sink._spanner = spanner
    sink.shadow = {"users": ("c2s_shadow_users", ["city", "id"])}
    sink.skipped = sink.applied = type("C", (), {"inc": lambda *a: None})()
    # shadow: (rome,a) last applied at HLC 10; (rome,d) deleted at HLC 12
    txn = FakeTxn([["rome", "a", 10, 0, False], ["rome", "d", 12, 0, True]])
    ops = [
        Op("users", "users", "upsert", ("rome", "a"), {"city": "rome", "id": "a", "name": "stale"}, HLC(8)),
        Op("users", "users", "upsert", ("rome", "b"), {"city": "rome", "id": "b", "name": "fresh"}, HLC(9)),
        Op("users", "users", "delete", ("rome", "c"), None, HLC(11)),
        # same HLC as the delete: a region move re-inserting the row - must be applied
        Op("users", "users", "upsert", ("rome", "d"), {"city": "rome", "id": "d", "name": "moved"}, HLC(12)),
    ]
    sink._strict_txn(txn, ops)
    data = [w for w in txn.writes if w[0] == "users"]
    shadow = [w for w in txn.writes if w[0] == "c2s_shadow_users"][0]
    assert data == [("users", ["city", "id", "name"], [["rome", "b", "fresh"], ["rome", "d", "moved"]])]
    assert txn.deletes == [("users", [["rome", "c"]])]
    assert shadow[1] == ["city", "id", "c2s_hlc_wall", "c2s_hlc_logical", "c2s_deleted"]
    assert sorted(shadow[2]) == [["rome", "b", 9, 0, False], ["rome", "c", 11, 0, True], ["rome", "d", 12, 0, False]]


def test_validation_buckets_are_order_independent():
    rows = [((i,), [i, f"v{i}"]) for i in range(100)]
    a, b = Side(), Side()
    for k, r in rows:
        a.add(k, r, 16, None)
    for k, r in reversed(rows):
        b.add(k, r, 16, None)
    assert a.bucket_sum == b.bucket_sum and a.rows == b.rows == 100
    c = Side()
    for k, r in rows[:-1] + [((99,), [99, "changed"])]:
        c.add(k, r, 16, None)
    assert sum(1 for x in a.bucket_sum if a.bucket_sum[x] != c.bucket_sum.get(x)) == 1


def test_replicate_fails_loudly_when_no_cdc_files(job):
    cfg, mapping, tmp = job
    with pytest.raises(RuntimeError, match="no changefeed files found"):
        cdc_apply.run(cfg, mapping, ["users"], [], source="files")


def test_count_cdc_files(job):
    cfg, mapping, tmp = job
    d = tmp / "cdc" / "users" / "2026-11-21"
    d.mkdir(parents=True)
    (d / "a-users-1.ndjson").write_text("{}\n")
    (tmp / "cdc" / "users" / "1.RESOLVED").write_text("{}")
    (d / "ignore.tmp").write_text("")
    assert cdc_apply.count_cdc_files(cfg.cdc.files_read_path, ["users", "rides"]) == {"users": 2, "rides": 0}


def test_unreadable_cdc_files_are_skipped_not_fatal(job, monkeypatch):
    import os

    cfg, mapping, tmp = job
    monkeypatch.setattr(cdc_apply, "SpannerApply", FakeSpannerApply)
    STORE.clear()
    d = tmp / "cdc" / "users" / "2026-11-21"
    d.mkdir(parents=True)
    uid = "00000000-0000-0000-0000-000000000001"
    (d / "a-users-1.ndjson").write_text(_line(["rome", uid], {"id": uid, "city": "rome", "name": "ok"}, HLC(5)) + "\n")
    locked = d / "b.RESOLVED"
    locked.write_text('{"resolved":"9.0"}')
    locked.chmod(0)
    try:
        if os.access(locked, os.R_OK):  # running as root: permissions are not enforced
            pytest.skip("permissions not enforced for this user")
        assert not cdc_apply.readable(str(locked)) and cdc_apply.readable("gs://bkt/x")
        with TestPipeline(runner="FnApiRunner") as p:  # in-process: FakeSpannerApply writes to STORE
            cdc_apply.build(p, cfg, mapping, ["users"], source="files", streaming=False)
        assert [v["name"] for v in STORE.values()] == ["ok"]
    finally:
        locked.chmod(0o644)


def test_local_follow_polls_and_applies_new_files(job, monkeypatch):
    cfg, mapping, tmp = job
    U1, U2 = "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"
    monkeypatch.setattr(cdc_apply, "SpannerApply", FakeSpannerApply)
    STORE.clear()
    d = tmp / "cdc" / "users" / "2026-11-21"
    d.mkdir(parents=True)
    (d / "a-users-1.ndjson").write_text(_line(["rome", U1], {"id": U1, "city": "rome", "name": "v1"}, HLC(5)) + "\n")

    def sleep(_):  # a new file lands between rounds: newer version of u1 and a new row u2
        f = d / "b-users-1.ndjson"
        if not f.exists():
            f.write_text(_line(["rome", U1], {"id": U1, "city": "rome", "name": "v2"}, HLC(6)) + "\n"
                         + _line(["rome", U2], {"id": U2, "city": "rome", "name": "new"}, HLC(7)) + "\n")

    monkeypatch.setattr("time.sleep", sleep)
    monkeypatch.delenv("C2S_LOCAL_RUNNER", raising=False)
    assert cdc_apply._local_runner([]) and not cdc_apply._local_runner(["--runner", "DataflowRunner"])
    cdc_apply.follow_locally(cfg, mapping, ["users"], [], settle_s=0, max_rounds=3)
    assert {k: v["name"] for k, v in STORE.items()} == {("users", ("rome", U1)): "v2", ("users", ("rome", U2)): "new"}


def test_gcs_notification_routing_and_file_reading(tmp_path):
    base = "gs://bkt/torture/cdc"
    ev = {"eventType": "OBJECT_FINALIZE", "bucketId": "bkt"}
    assert cdc_apply.notified_file({**ev, "objectId": "torture/cdc/users/2026-11-21/a-users-1.ndjson"}, base,
                                   {"users"}) == ("users", "gs://bkt/torture/cdc/users/2026-11-21/a-users-1.ndjson")
    assert cdc_apply.notified_file({**ev, "objectId": "torture/cdc/users/1.RESOLVED"}, base, {"users"})
    assert cdc_apply.notified_file({**ev, "objectId": "torture/cdc/rides/x.ndjson"}, base, {"users"}) is None
    assert cdc_apply.notified_file({**ev, "objectId": "torture/snapshot/users/x.parquet"}, base, {"users"}) is None
    assert cdc_apply.notified_file({**ev, "objectId": "torture/cdc/users/.tmp"}, base, {"users"}) is None
    assert cdc_apply.notified_file({"eventType": "OBJECT_DELETE", "bucketId": "bkt",
                                    "objectId": "torture/cdc/users/a.ndjson"}, base, {"users"}) is None

    f = tmp_path / "a.ndjson"
    f.write_text('{"a":1}\n\n{"b":2}\n')
    assert list(cdc_apply.ReadNotifiedFile().process(("users", str(f)))) == [("users", '{"a":1}'), ("users", '{"b":2}')]


def test_parse_accepts_table_line_pairs():
    line = _line(["rome", "00000000-0000-0000-0000-000000000001"],
                 {"id": "00000000-0000-0000-0000-000000000001", "city": "rome"}, HLC(5))
    out = list(cdc_apply.ParseMessage(None).process(("users", line)))
    assert len(out) == 1 and out[0].table == "users"


def test_bulk_load_from_changefeed_scan_files(job, monkeypatch):
    """snapshot.method changefeed: the scan's JSON files load like CDC files, in bulk mode."""
    from crdb2spanner.config import SnapshotConfig
    from crdb2spanner.pipelines import bulk_load

    cfg, mapping, tmp = job
    cfg.snapshot = SnapshotConfig(method="changefeed", read_path=str(tmp / "snapshot"))
    seen_modes = []

    class _Sink(FakeSpannerApply):
        def __init__(self, *a, mode=None, **kw):
            seen_modes.append(mode)

    monkeypatch.setattr(bulk_load, "SpannerApply", _Sink)
    STORE.clear()
    u = lambda i: f"00000000-0000-0000-0000-{i:012d}"  # noqa: E731
    d = tmp / "snapshot" / "users" / "2026-12-07"
    d.mkdir(parents=True)
    # scan rows have no "updated" (CockroachDB refuses it with initial_scan = 'only')
    lines = [json.dumps({"after": {"id": u(i), "city": "rome", "name": f"n{i}"}, "key": ["rome", u(i)]})
             for i in range(25)]
    (d / "202612072200000000000000000-a-users-1.ndjson").write_text("\n".join(lines[:10]) + "\n")
    (d / "202612072200000000000000000-a-users-2.ndjson").write_text("\n".join(lines[10:] + lines[:3]) + "\n")
    (tmp / "snapshot" / "users" / "notes.txt").write_text("ignored")

    with TestPipeline(runner="FnApiRunner") as p:
        bulk_load.build(p, cfg, mapping, cfg.snapshot.read_path, ["users"])

    assert set(seen_modes) == {"bulk"}
    assert {k: v["name"] for k, v in STORE.items()} == {("users", ("rome", u(i))): f"n{i}" for i in range(25)}


class _UniqueDb:
    """Spanner fake for the sink (module level: Beam pickles DoFns, so state must live here).
    Rejects the insert of NEW twice with a unique-index violation (the old row's delete not yet
    committed), as the main stage's chunk and single-op attempts would see it."""

    NEW = "00000000-0000-0000-0000-000000000002"
    rejected = 0

    def batch(self, **kw):
        return _UniqueBatch()


class _UniqueBatch:
    def __enter__(self):
        self.ops = []
        return self

    def __exit__(self, exc_type, *a):
        if exc_type:
            return False
        with LOCK:
            if any(k == "u" and v[1] == _UniqueDb.NEW for k, _, v in self.ops) and _UniqueDb.rejected < 2:
                _UniqueDb.rejected += 1
                from google.api_core.exceptions import AlreadyExists
                raise AlreadyExists("Unique index violation on index users_name_key")
            for k, t, v in self.ops:
                if k == "u":
                    STORE[(t, tuple(v))] = True
                else:
                    STORE.pop((t, tuple(v)), None)

    def insert_or_update(self, table, columns, values):
        for v in values:
            self.ops.append(("u", table, [v[columns.index("city")], v[columns.index("id")]]))

    def delete(self, table, keyset):
        for k in keyset.keys:
            self.ops.append(("d", table, list(k)))


def _unique_db_setup(self):
    from google.cloud import spanner

    self._spanner, self.db, self.index_count, self._commit_kw, self.shadow = spanner, _UniqueDb(), {}, {}, {}


def test_batch_replay_retries_unique_violations_after_all_writes(job, monkeypatch):
    """A row taking over another's unique value: its insert is rejected until the old row's delete
    commits. The main stage hands it on instead of waiting; the retry after the GroupByKey applies it."""
    from crdb2spanner.pipelines.common import spanner_sink as sink_mod

    cfg, mapping, tmp = job
    STORE.clear()
    _UniqueDb.rejected = 0
    monkeypatch.setattr(sink_mod.SpannerApply, "setup", _unique_db_setup)
    monkeypatch.setattr(sink_mod.time, "sleep", lambda s: None)
    old, new = "00000000-0000-0000-0000-000000000001", _UniqueDb.NEW
    STORE[("users", ("rome", old))] = True
    d = tmp / "cdc" / "users" / "2026-12-08"
    d.mkdir(parents=True)
    (d / "a-users-1.ndjson").write_text("\n".join([
        _line(["rome", old], None, HLC(10)),                                          # old key deleted
        _line(["rome", new], {"id": new, "city": "rome", "name": "moved"}, HLC(10)),  # new key inserted
    ]) + "\n")

    with TestPipeline(runner="FnApiRunner") as p:
        cdc_apply.build(p, cfg, mapping, ["users"], source="files", streaming=False)

    assert _UniqueDb.rejected == 2
    assert set(STORE) == {("users", ("rome", new))}
    assert not any("spanner_write" in f.read_text() for f in (tmp / "dlq").glob("*.jsonl"))


def test_resolved_files_are_read_from_their_name(tmp_path):
    """RESOLVED files carry only the HLC that their name encodes; reading them costs a file open
    each (thousands per hour per table), so the name is used instead."""
    from crdb2spanner.pipelines.cdc_apply import file_lines, resolved_from_name

    # real name and content from a GCP run: 45 bytes, {"resolved":"1796740567117503932.0000000000"}
    name = "202612081436071175039320000000000.RESOLVED"
    assert json.loads(resolved_from_name(f"gs://b/j/cdc/customers/2026-12-08/{name}")) == {
        "resolved": "1796740567117503932.0000000000"}
    assert file_lines(f"/nonexistent/{name}") == [resolved_from_name(name)]  # never opened
    for odd in ("1.RESOLVED", "2026120814360711750393200000000xx.RESOLVED", "a-users-1.ndjson"):
        assert resolved_from_name(odd) is None
    data = tmp_path / "a-users-1.ndjson"
    data.write_text('{"a": 1}\n\n{"b": 2}\n')
    assert file_lines(str(data)) == ['{"a": 1}', '{"b": 2}']
