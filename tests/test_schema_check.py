"""`schema check` (existing target schema) and `sequences sync` (skip ranges vs current source values)."""

from crdb2spanner.crdb.catalog import Catalog, Column, ForeignKey, Index, Table
from crdb2spanner.schema.converter import ROWID_SKIP_MAX, ConvertOptions, convert
from crdb2spanner.spanner.admin import split_ddl
from crdb2spanner.spanner.check import LiveColumn, LiveSchema, LiveTable, check, type_family
from crdb2spanner.spanner.sequences import alter_statements, live_sequences, plan


def col(name, typ, i, **kw):
    return Column(name=name, sql_type=typ, ordinal=i, **kw)


def catalog():
    parent = Table("customers", [col("id", "UUID", 1, nullable=False), col("email", "STRING", 2)], ["id"],
                   indexes=[Index("customers_email_key", ["email"], unique=True)])
    child = Table("orders", [col("id", "INT8", 1, nullable=False, default="nextval('orders_seq')"),
                             col("customer_id", "UUID", 2), col("note", "STRING", 3)], ["id"],
                  foreign_keys=[ForeignKey("orders_customer_fk", ["customer_id"], "customers", ["id"])])
    keyless = Table("audit", [col("msg", "STRING", 1),
                              col("rowid", "INT8", 2, nullable=False, hidden=True, default="unique_rowid()")],
                    ["rowid"])
    events = Table("events", [col("id", "INT8", 1, nullable=False, default="unique_rowid()"),
                              col("kind", "STRING", 2)], ["id"])
    return Catalog("db", tables=[parent, child, keyless, events], sequences=["orders_seq"],
                   sequence_values={"orders_seq": 120})


def as_live(res, drop=(), alter=None) -> LiveSchema:
    """A live schema exactly as the generated tables DDL would create it (+ the FK), then tweaked."""
    live = LiveSchema()
    for tm in res.mapping.tables:
        lt = LiveTable(tm.target, primary_key=list(tm.target_pk))
        for c in tm.columns:
            lt.columns[c.target.lower()] = LiveColumn(c.target, c.spanner_type, c.nullable)
        live.tables[tm.target.lower()] = lt
        if tm.shadow_table:
            live.tables[tm.shadow_table.lower()] = LiveTable(tm.shadow_table)
    live.tables["orders"].foreign_keys.append("orders_customer_fk")
    live.sequences = live_sequences(split_ddl(res.render("tables")))
    for name in drop:
        live.tables.pop(name.lower(), None)
    for fn in alter or []:
        fn(live)
    return live


def test_converter_records_sequence_sources():
    res = convert(catalog())
    kinds = {s["target"]: s["kind"] for s in res.mapping.sequences}
    assert kinds == {"orders_seq": "sequence", "audit_rowid_seq": "rowid", "events_id_seq": "unique_rowid"}
    assert next(s for s in res.mapping.sequences if s["kind"] == "sequence")["source"] == "orders_seq"


def test_live_sequences_parses_create_and_alter():
    ddl = ["CREATE SEQUENCE orders_seq BIT_REVERSED_POSITIVE SKIP RANGE 1 1000",
           'CREATE SEQUENCE "Mixed_Seq" BIT_REVERSED_POSITIVE', "ALTER SEQUENCE Mixed_x SKIP RANGE 1 99",
           "CREATE TABLE t (id bigint PRIMARY KEY)"]
    assert live_sequences(ddl) == {"orders_seq": 1000, "Mixed_Seq": None, "mixed_x": 99}
    opts = ["CREATE SEQUENCE s OPTIONS (sequence_kind = 'bit_reversed_positive', skip_range_min = 1, "
            "skip_range_max = 5000)"]
    assert live_sequences(opts) == {"s": 5000}


def test_type_family():
    assert type_family("varchar(36)") == ("string", 36)
    assert type_family("character varying") == ("string", None)
    assert type_family("timestamptz") == type_family("timestamp with time zone")
    assert type_family("bigint[]") == ("int64[]", None) == type_family("int8[]")
    assert type_family("double precision") == type_family("float8")


def test_check_clean_schema_drops_fk_for_load_and_readds_after():
    res = convert(catalog())
    out = check(res.mapping, as_live(res), split_ddl(res.render("tables")), split_ddl(res.render("post")))
    assert out.ok
    assert out.delta_ddl == ["ALTER TABLE orders DROP CONSTRAINT orders_customer_fk"]
    assert len(out.fk_readd_ddl) == 1 and "FOREIGN KEY" in out.fk_readd_ddl[0]


def test_check_blockers_and_shadow_delta():
    res = convert(catalog())

    def varchar_uuid(live):
        live.tables["customers"].columns["id"].spanner_type = "character varying(36)"

    def other_pk(live):
        live.tables["orders"].primary_key = ["customer_id", "id"]

    def extra_required(live):
        live.tables["events"].columns["tenant"] = LiveColumn("tenant", "character varying", False, None)

    def short_text(live):
        live.tables["events"].columns["kind"].spanner_type = "character varying(10)"

    shadow = next(t.shadow_table for t in res.mapping.tables if t.source == "orders")
    live = as_live(res, drop=[shadow, "audit"], alter=[varchar_uuid, other_pk, extra_required, short_text])
    live.sequences.pop("orders_seq")
    out = check(res.mapping, live, split_ddl(res.render("tables")), split_ddl(res.render("post")))
    msgs = [(f.severity, f.message) for f in out.findings]
    blockers = " | ".join(m for s, m in msgs if s == "blocker")
    assert not out.ok
    assert "table audit does not exist" in blockers
    assert "uuid_native: false" in blockers
    assert "primary key on Spanner is (customer_id, id)" in blockers
    assert "events.tenant is NOT NULL without a default" in blockers
    assert "sequence orders_seq does not exist" in blockers
    assert any(s == "warning" and "allows 10 characters" in m for s, m in msgs)
    assert out.delta_ddl[0].upper().startswith(f"CREATE TABLE {shadow}".upper())


class FakeConn:
    def __init__(self, values):
        self.values, self.sql = values, []

    def cursor(self):
        conn = self

        class Cur:
            def execute(self, sql):
                conn.sql.append(sql)
                self.v = next(v for k, v in conn.values.items() if k in sql)

            def fetchone(self):
                return (self.v,)

        return Cur()


def test_sequences_sync_only_widens():
    res = convert(catalog())  # orders_seq converted with last_value 120 -> floor 1e9
    live = live_sequences(split_ddl(res.render("tables")))
    assert live["orders_seq"] == ConvertOptions().sequence_skip_floor and live["events_id_seq"] == ROWID_SKIP_MAX
    # PROD has moved on: last_value 50M needs 5e9 (x100); unique_rowid max stays under 2^61
    conn = FakeConn({'"orders_seq"': 50_000_000, 'max("id")': 1 << 60})
    plans = {p.name: p for p in plan(res.mapping, live, conn, "public")}
    assert plans["orders_seq"].change and plans["orders_seq"].required == 5_000_000_000
    assert not plans["events_id_seq"].change and plans["audit_rowid_seq"].required is None
    assert alter_statements(plans.values()) == ["ALTER SEQUENCE orders_seq SKIP RANGE 1 5000000000"]
    # a smaller source value never narrows the range
    small = plan(res.mapping, live, FakeConn({'"orders_seq"': 5, 'max("id")': 7}), "public")
    assert alter_statements(small) == []
