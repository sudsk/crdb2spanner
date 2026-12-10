"""Commit sizing/settings, enriched envelopes, multi-region keys, non-keyable index columns,
and the source-version advisory rule."""

import datetime as dt

from crdb2spanner.assess.rules import assess, crdb_version
from crdb2spanner.crdb.catalog import Catalog, Column, Index, Table
from crdb2spanner.pipelines.common import spanner_sink
from crdb2spanner.pipelines.common.envelope import HLC, parse_message
from crdb2spanner.pipelines.common.ops import Op
from crdb2spanner.schema.converter import convert
from crdb2spanner.schema.types import map_type


# --- mutation-aware chunking --------------------------------------------------------
def _op(i, ncols=10, kind="upsert"):
    row = {f"c{j}": j for j in range(ncols)} | {"id": i}
    return Op("t", "t", kind, (i,), None if kind == "delete" else row, HLC(i + 1))


def test_op_weight_counts_columns_indexes_and_shadow():
    up = _op(1, ncols=9)  # 10 columns incl. id
    assert spanner_sink.op_weight(up, index_count=0, strict=False) == 10
    assert spanner_sink.op_weight(up, index_count=2, strict=False) == 30
    assert spanner_sink.op_weight(up, index_count=0, strict=True) == 10 + 1 + 3
    assert spanner_sink.op_weight(_op(2, kind="delete"), index_count=2, strict=False) == 3


def test_chunk_by_mutations_respects_limit():
    ops = [_op(i, ncols=99) for i in range(50)]  # 100 mutations each
    chunks = spanner_sink.chunk_by_mutations(ops, {"t": 0}, strict=False, max_mutations=1000)
    assert [len(c) for c in chunks] == [10, 10, 10, 10, 10]
    assert sum(len(c) for c in chunks) == 50
    # a single op larger than the limit still goes alone (Spanner will reject it -> DLQ)
    big = spanner_sink.chunk_by_mutations([_op(1, ncols=5000)], {}, strict=False, max_mutations=1000)
    assert len(big) == 1


class _FakeBatch:
    def __init__(self, log, kw):
        self.log, self.kw = log, kw

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.log.append(("commit", self.kw))

    def insert_or_update(self, table, columns, values):
        self.log.append(("upsert", table, len(values)))

    def delete(self, table, keyset):
        self.log.append(("delete", table, len(keyset.keys)))


class _FakeDb:
    def __init__(self):
        self.log = []

    def batch(self, **kw):
        return _FakeBatch(self.log, kw)


def test_sink_splits_commits_and_passes_commit_settings():
    from google.cloud import spanner

    sink = spanner_sink.SpannerApply("p", "i", "d", "{}", mode="fast", max_commit_delay_ms=200,
                                     commit_timeout_s=45, max_mutations=500)
    sink._spanner, sink.db, sink.index_count = spanner, _FakeDb(), {"t": 0}
    sink._commit_kw = {"timeout_secs": 45, "max_commit_delay": dt.timedelta(milliseconds=200)}
    out = list(sink.process(("t|0", [_op(i, ncols=99) for i in range(12)])))  # 1,200 mutations
    commits = [e for e in sink.db.log if e[0] == "commit"]
    assert out == [] and len(commits) == 3  # 5 + 5 + 2 rows
    assert commits[0][1] == {"timeout_secs": 45, "max_commit_delay": dt.timedelta(milliseconds=200)}
    assert sum(e[2] for e in sink.db.log if e[0] == "upsert") == 12


def test_commit_delay_must_be_in_spanner_range():
    import pytest

    with pytest.raises(AssertionError):
        spanner_sink.SpannerApply("p", "i", "d", "{}", max_commit_delay_ms=900)


# --- enriched envelope ---------------------------------------------------------------
def test_enriched_envelope_upsert_and_delete():
    up = parse_message('{"after": {"id": 1, "v": "x"}, "key": [1], "op": "u", '
                       '"source": {"ts_hlc": "1795220532601888664.0000000003", "ts_ns": 1}}', table="t")
    assert up.hlc == HLC(1795220532601888664, 3) and up.after == {"id": 1, "v": "x"}
    de = parse_message('{"after": {"id": 1}, "key": [1], "op": "d", "source": {"ts_hlc": "5.0000000001"}}',
                       table="t")
    assert de.is_delete and de.hlc == HLC(5, 1)


# --- multi-region (REGIONAL BY ROW) ---------------------------------------------------
def _rbr_catalog():
    cols = [
        Column("id", "UUID", nullable=False, ordinal=1),
        Column("name", "STRING", ordinal=2),
        Column("crdb_region", "public.crdb_internal_region", nullable=False, hidden=True,
               default="default_to_database_primary_region(gateway_region())", ordinal=3),
    ]
    t = Table("accounts", cols, ["id"], implicit_key=["crdb_region"],
              create_statement="CREATE TABLE accounts (...) LOCALITY REGIONAL BY ROW")
    return Catalog("mr", tables=[t], settings={"kv.rangefeed.enabled": "true"})


def test_regional_by_row_keeps_region_as_column_not_key():
    res = convert(_rbr_catalog())
    ddl = res.render("tables")
    assert "crdb_region varchar(64) NOT NULL" in ddl and "PRIMARY KEY (id)" in ddl
    tm = res.mapping.table("accounts")
    assert tm.primary_key == ["id"] and tm.source_key == ["crdb_region", "id"]
    u = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    assert tm.convert_key(["europe-west2", u]) == (u,)       # changefeed key carries the region
    assert tm.convert_key([u]) == (u,)
    row = tm.convert_row({"name": "x"}, key=["europe-west2", u])
    assert row == {"name": "x", "id": u, "crdb_region": "europe-west2"}
    msgs = " ".join(i.message for i in res.issues)
    assert "REGIONAL BY ROW" in msgs and "implicit key columns" in msgs


def test_crdb_internal_region_type():
    m = map_type("public.crdb_internal_region")
    assert m.spanner_type == "varchar(64)" and m.severity == "info"


# --- Spanner PG cannot index jsonb / numeric / real / arrays ----------------------------
def test_indexes_on_non_keyable_or_unmigrated_columns_are_skipped():
    cols = [
        Column("id", "INT8", nullable=False, ordinal=1),
        Column("doc", "JSONB", ordinal=2),
        Column("amount", "DECIMAL(10,2)", ordinal=3),
        Column("v", "INT8", generated="id * 2", virtual=True, ordinal=4),
        Column("name", "STRING", ordinal=5),
    ]
    t = Table("t", cols, ["id"], indexes=[
        Index("by_amount", ["amount"]), Index("by_doc", ["doc"]), Index("by_v", ["v"]),
        Index("by_name", ["name"], storing=["amount", "v"]),
    ])
    res = convert(Catalog("db", tables=[t]))
    assert res.index_ddl == ["CREATE INDEX by_name ON t (name) INCLUDE (amount)"]
    assert res.mapping.table("t").index_count == 1
    msgs = " ".join(i.message for i in res.issues)
    assert "by_amount skipped" in msgs and "by_doc skipped" in msgs and "by_v skipped" in msgs


def test_non_keyable_pk_is_a_blocker():
    t = Table("t", [Column("k", "DECIMAL", nullable=False, ordinal=1)], ["k"])
    res = convert(Catalog("db", tables=[t]))
    assert any(i.severity == "blocker" and "cannot be a Spanner key" in i.message for i in res.issues)


# --- source version advisory -----------------------------------------------------------
def test_crdb_version_parsing_and_advisory_rule():
    assert crdb_version("CockroachDB CCL v24.3.37 (x86_64-pc-linux-gnu)") == (24, 3, 37)
    affected = Catalog("db", version="CockroachDB CCL v23.2.5", settings={"kv.rangefeed.enabled": "true"})
    fixed = Catalog("db", version="CockroachDB CCL v24.1.4", settings={"kv.rangefeed.enabled": "true"})
    assert any(f.rule == "CRDB_OUT_OF_ORDER_ADVISORY" for f in assess(affected))
    assert not any(f.rule == "CRDB_OUT_OF_ORDER_ADVISORY" for f in assess(fixed))


def test_bytes_are_base64_encoded_for_the_spanner_client():
    import base64

    from crdb2spanner.pipelines.common.spanner_sink import _group_mutations, wire

    raw = bytes(range(256))
    assert base64.b64decode(wire(raw)) == raw
    assert wire(b"") == b""
    assert wire([b"ab", None]) == [base64.b64encode(b"ab"), None]
    assert wire("text") == "text" and wire(5) == 5
    ops = [Op("t", "t", "upsert", (b"\x00k",), {"id": b"\x00k", "payload": b"\xff\xfe"}, None),
           Op("t", "t", "delete", (b"\x01",), None, None)]
    ups, dels = _group_mutations(ops)
    assert ups[("t", ("id", "payload"))] == [[base64.b64encode(b"\x00k"), base64.b64encode(b"\xff\xfe")]]
    assert dels["t"] == [[base64.b64encode(b"\x01")]]


def test_local_batch_runs_pin_fnapi_runner(monkeypatch):
    from apache_beam.options.pipeline_options import PipelineOptions

    from crdb2spanner.pipelines.common.io import pick_local_runner

    monkeypatch.delenv("C2S_LOCAL_RUNNER", raising=False)
    assert pick_local_runner(PipelineOptions([]), streaming=False) == "FnApiRunner"
    assert pick_local_runner(PipelineOptions([]), streaming=True) is None
    assert pick_local_runner(PipelineOptions(["--runner", "DataflowRunner"]), streaming=False) == "DataflowRunner"
    monkeypatch.setenv("C2S_LOCAL_RUNNER", "PrismRunner")
    assert pick_local_runner(PipelineOptions([]), streaming=False) == "PrismRunner"


def test_from_wire_decodes_bytes_read_back_from_spanner():
    from crdb2spanner.schema.values import from_wire, wire

    raw = b"\x00\x01\xff"
    assert from_wire(wire(raw)) == raw
    assert from_wire([wire(raw), None]) == [raw, None]
    assert from_wire("s") == "s" and from_wire(1) == 1


def test_decimals_go_to_spanner_as_exact_text():
    from decimal import Decimal

    from crdb2spanner.schema.values import wire

    assert wire(Decimal("12345678901234567890.123456789012345")) == "12345678901234567890.123456789012345"
    assert wire(Decimal("NaN")) == "NaN"
    assert wire(Decimal("1E-30")) == "0." + "0" * 29 + "1"
    assert wire([Decimal("1.5"), None]) == ["1.5", None]


def test_validation_rounds_real_columns_to_float32_and_shows_column_diffs():
    from crdb2spanner.schema.mapping import ColumnMap, TableMap
    from crdb2spanner.validate.compare import _column_diff, _normalise, normalisers

    tm = TableMap(source="t", target="t", columns=[ColumnMap("id", "id", "bigint"), ColumnMap("r", "r", "real")],
                  primary_key=["id"])
    norms = normalisers(tm)
    assert _normalise([1, 0.1], norms) == [1, _normalise([1, 0.10000000149011612], norms)[1]]
    assert "r: source=1.0 target=2.0" in _column_diff(tm, ["1", "1.0"], ["1", "2.0"])


def test_region_move_same_hlc_upsert_beats_delete():
    """REGIONAL BY ROW: moving a row's region deletes (old_region, id) and inserts (new_region, id)
    at one HLC; both map to Spanner key (id,). The row must survive in any processing order."""
    from crdb2spanner.pipelines.common.envelope import HLC, supersedes
    from crdb2spanner.pipelines.common.spanner_sink import dedupe

    t = HLC(10, 0)
    assert supersedes(t, False, t, True) and not supersedes(t, True, t, False)
    assert not supersedes(t, False, t, False) and not supersedes(t, True, t, True)  # replays are no-ops
    assert supersedes(HLC(11, 0), True, t, False) and not supersedes(HLC(9, 0), False, t, True)
    up = Op("accounts", "accounts", "upsert", ("a1",), {"id": "a1", "crdb_region": "asia-south1"}, t)
    rm = Op("accounts", "accounts", "delete", ("a1",), None, t)
    assert [o.kind for o in dedupe([up, rm])] == ["upsert"]
    assert [o.kind for o in dedupe([rm, up])] == ["upsert"]


def test_dataflow_worker_image_args(monkeypatch):
    from crdb2spanner.pipelines.common.io import ship_package

    df = ["--runner", "DataflowRunner", "--project", "p"]
    monkeypatch.setenv("C2S_WORKER_IMAGE", "europe-west2-docker.pkg.dev/p/c2s/worker:0.1")
    out = ship_package(df)
    assert out[-4:] == ["--sdk_container_image", "europe-west2-docker.pkg.dev/p/c2s/worker:0.1",
                        "--sdk_location", "container"]
    monkeypatch.delenv("C2S_WORKER_IMAGE")
    own = ship_package([*df, "--sdk_container_image", "img"])
    assert own[-2:] == ["--sdk_location", "container"]
    assert ship_package([*df, "--sdk_container_image", "img", "--sdk_location", "x"])[-1] == "x"
    assert ship_package(["--runner", "DirectRunner"]) == ["--runner", "DirectRunner"]


# --- unique-index violations from out-of-order CDC ---------------------------------
class _ConflictDb:
    """Rejects the insert of email x until the old row's delete has been committed."""

    def __init__(self, conflict_writes=2):
        self.conflict_writes, self.log = conflict_writes, []

    def batch(self, **kw):
        db = self

        class _B:
            def __enter__(self):
                self.ops = []
                return self

            def __exit__(self, exc_type, *a):
                if exc_type:
                    return False
                if any(o == ("upsert", "customers") for o in self.ops) and db.conflict_writes > 0:
                    db.conflict_writes -= 1
                    from google.api_core.exceptions import AlreadyExists
                    raise AlreadyExists("Unique index violation on index customers_email_key")
                db.log.extend(self.ops)

            def insert_or_update(self, table, columns, values):
                self.ops.append(("upsert", table))

            def delete(self, table, keyset):
                self.ops.append(("delete", table))

        return _B()


def _sink(db, retry_s):
    from google.cloud import spanner

    sink = spanner_sink.SpannerApply("p", "i", "d", "{}", mode="fast", constraint_retry_s=retry_s)
    sink._spanner, sink.db, sink.index_count, sink._commit_kw = spanner, db, {}, {}
    return sink


def _new_customer():
    return Op("customers", "customers", "upsert", ("new-id",), {"id": "new-id", "email": "x"}, HLC(5))


def test_unique_violation_is_retried_until_it_clears(monkeypatch):
    """Batch retry stage (after every other write): waits in place until the delete has landed."""
    monkeypatch.setattr(spanner_sink.time, "sleep", lambda s: None)
    db = _ConflictDb(conflict_writes=3)  # batch + single op + first retry fail, then the delete has landed
    out = list(_sink(db, 120).process(("s|1", [_new_customer()])))
    assert out == [] and db.log == [("upsert", "customers")]


def test_unique_violation_goes_to_dlq_after_the_retry_window(monkeypatch):
    clock = iter(range(0, 10_000, 50))
    monkeypatch.setattr(spanner_sink.time, "sleep", lambda s: None)
    monkeypatch.setattr(spanner_sink.time, "monotonic", lambda: next(clock))
    out = list(_sink(_ConflictDb(conflict_writes=10**6), 120).process(("s|1", [_new_customer()])))
    assert len(out) == 1 and out[0].tag == "dlq" and "Unique index" in out[0].value


def test_main_apply_stage_never_waits_on_a_unique_violation(monkeypatch):
    """Two shards each holding an insert that waits for a delete queued behind the other would
    deadlock if the main stage waited in place; it hands the op to the retry output instead."""
    monkeypatch.setattr(spanner_sink.time, "sleep", lambda s: (_ for _ in ()).throw(AssertionError("waited")))
    sink = _sink(_ConflictDb(conflict_writes=2), 120)
    sink.defer_constraint = True
    out = list(sink.process(("s|1", [_new_customer()])))
    assert len(out) == 1 and out[0].tag == spanner_sink.RETRY and out[0].value.key == ("new-id",)


class _Bag:
    def __init__(self):
        self.items = []

    def add(self, x):
        self.items.append(x)

    def read(self):
        return list(self.items)

    def clear(self):
        self.items = []


class _Value:
    def __init__(self):
        self.v = None

    def read(self):
        return self.v

    def write(self, v):
        self.v = v

    def clear(self):
        self.v = None


class _Timer:
    def __init__(self):
        self.at = []

    def set(self, ts):
        self.at.append(ts)


def _retry_fn(db, retry_s=120):
    from google.cloud import spanner

    fn = spanner_sink.ConstraintRetry("p", "i", "d", "{}", mode="fast", constraint_retry_s=retry_s)
    fn._spanner, fn.db, fn.index_count, fn._commit_kw = spanner, db, {}, {}
    return fn


def test_streaming_retry_reapplies_on_timer_with_backoff():
    db = _ConflictDb(conflict_writes=1)  # first timer still conflicts, second succeeds
    fn, bag, delay, timer = _retry_fn(db), _Bag(), _Value(), _Timer()
    fn.process(("customers|3", _new_customer()), bag, delay, timer)
    fn.process(("customers|3", _new_customer()), bag, delay, timer)  # a second op: no second timer
    assert len(timer.at) == 1 and delay.read() == 1.0 and len(bag.read()) == 2
    assert list(fn.retry(bag, delay, timer)) == []          # the first is still blocked by the unique index...
    assert len(bag.read()) == 1 and delay.read() == 2.0 and len(timer.at) == 2  # one landed, one waits again
    assert list(fn.retry(bag, delay, timer)) == []          # ...then the delete has landed
    assert bag.read() == [] and delay.read() is None and db.log == [("upsert", "customers")] * 2


def test_streaming_retry_gives_up_after_the_window():
    fn, bag, delay, timer = _retry_fn(_ConflictDb(conflict_writes=10**6), retry_s=0.0), _Bag(), _Value(), _Timer()
    fn.constraint_retry_s = 0
    fn.process(("customers|3", _new_customer()), bag, delay, timer)
    out = list(fn.retry(bag, delay, timer))
    assert len(out) == 1 and out[0].tag == "dlq" and bag.read() == [] and delay.read() is None


def test_other_errors_go_straight_to_the_dlq(monkeypatch):
    from google.api_core.exceptions import AlreadyExists, InvalidArgument

    monkeypatch.setattr(spanner_sink.time, "sleep", lambda s: (_ for _ in ()).throw(AssertionError("no wait")))
    assert spanner_sink.is_constraint_violation(AlreadyExists("Unique index violation on index x"))
    assert not spanner_sink.is_constraint_violation(InvalidArgument("bad value"))

    class _BadDb(_ConflictDb):
        def batch(self, **kw):
            raise InvalidArgument("bad value")

    out = list(_sink(_BadDb(), 120).process(("s|1", [_new_customer()])))
    assert len(out) == 1 and out[0].tag == "dlq"


def test_strict_write_survives_a_stale_transaction_flag():
    """google-cloud-spanner sets a per-thread "transaction running" flag before checking out a
    session and only clears it if the checkout succeeded; one failed checkout then made every later
    write on that worker thread fail with "nested transactions" (seen on Dataflow)."""
    import threading

    calls = []

    class _Db:
        _local = threading.local()

        def run_in_transaction(self, fn, *a, **kw):
            if getattr(self._local, "transaction_running", False):
                raise RuntimeError("Spanner does not support nested transactions.")
            calls.append(a)

    from google.cloud import spanner

    sink = spanner_sink.SpannerApply("p", "i", "d", "{}", mode="strict")
    sink._spanner, sink.db, sink.index_count, sink._commit_kw = spanner, _Db(), {}, {}
    sink.db._local.transaction_running = True  # left behind by a failed session checkout
    sink._write([_new_customer()])
    assert len(calls) == 1


def test_validate_counts_only_counts_in_each_database():
    from types import SimpleNamespace

    from crdb2spanner.validate.compare import count_table

    seen = []

    class _Cur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql):
            seen.append(sql)

        def fetchone(self):
            return (10,)

    class _Conn:
        def cursor(self):
            return _Cur()

    class _Snap:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute_sql(self, sql):
            seen.append(sql)
            return iter([[9]])

    class _Db:
        def snapshot(self):
            return _Snap()

    cfg = SimpleNamespace(source=SimpleNamespace(database="perf", schema="public"))
    r = count_table(_Conn(), _Db(), cfg, SimpleNamespace(source="items", target="items"), "5.0")
    assert (r.source_rows, r.target_rows, r.ok) == (10, 9, False)
    assert seen == ['SELECT count(*) FROM "perf"."public"."items" AS OF SYSTEM TIME \'5.0\'',
                    'SELECT count(*) FROM "items"']


def test_primary_key_found_by_constraint_not_index_name():
    """Liquibase names its lock table's key pk_databasechangeloglock, not CockroachDB's default
    <table>_pkey; the key used to be missed (NO_PK blocker)."""
    from types import SimpleNamespace

    from crdb2spanner.crdb.catalog import _introspect_table

    D = lambda *n: [SimpleNamespace(name=x) for x in n]  # noqa: E731
    create = ("CREATE TABLE public.databasechangeloglock (\n\tid INT8 NOT NULL,\n\tlocked BOOL NULL,\n"
              "\tCONSTRAINT pk_databasechangeloglock PRIMARY KEY (id ASC)\n)")

    class _Cur:
        description = None

        def execute(self, sql, params=None):
            s = sql.upper()
            if "INFORMATION_SCHEMA.COLUMNS" in s:
                self.rows = [("id", "INT8", "NO", None, "NO", None, 1), ("locked", "BOOL", "YES", None, "NO", None, 2)]
            elif s.startswith("SHOW CREATE"):
                self.rows = [("databasechangeloglock", create)]
            elif "TABLE_CONSTRAINTS" in s:
                self.rows = [("pk_databasechangeloglock",)]
            elif s.startswith("SHOW INDEXES"):
                self.description = D("index_name", "non_unique", "column_name", "direction", "storing", "implicit")
                self.rows = [("pk_databasechangeloglock", False, "id", "ASC", False, False),
                             ("pk_databasechangeloglock", False, "locked", "N/A", True, False)]
            elif s.startswith("SHOW CONSTRAINTS"):
                self.description = D("constraint_name", "constraint_type", "details")
                self.rows = [("pk_databasechangeloglock", "PRIMARY KEY", "PRIMARY KEY (id ASC)")]
            else:
                self.rows = []

        def fetchone(self):
            return self.rows[0] if self.rows else None

        def fetchall(self):
            return self.rows

    t = _introspect_table(_Cur(), "public", "databasechangeloglock")
    assert t.primary_key == ["id"] and t.indexes == []
