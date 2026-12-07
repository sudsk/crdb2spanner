import pytest

from crdb2spanner.config import CdcConfig
from crdb2spanner.crdb.changefeed import create_statement, sink_uri
from crdb2spanner.crdb.snapshot import export_statement


def test_pubsub_sink_uri():
    cdc = CdcConfig(sink="pubsub", pubsub_project="proj", pubsub_region="europe-west2", topic_prefix="c2s-")
    assert sink_uri(cdc, "users") == "gcpubsub://proj?topic_name=c2s-users&region=europe-west2&AUTH=implicit"


def test_files_sink_uri_keeps_query():
    cdc = CdcConfig(sink="files", files_sink_uri="gs://bkt/cdc?AUTH=implicit")
    assert sink_uri(cdc, "rides") == "gs://bkt/cdc/rides?AUTH=implicit"


def test_create_statement():
    cdc = CdcConfig(sink="files", files_sink_uri="nodelocal://1/cdc")
    sql = create_statement("movr", "public", "users", cdc, "1712345678901234567.0000000000")
    assert sql.startswith('CREATE CHANGEFEED FOR TABLE "movr"."public"."users" INTO \'nodelocal://1/cdc/users\'')
    for opt in ("cursor = '1712345678901234567.0000000000'", "updated", "mvcc_timestamp",
                "resolved = '10s'", "on_error = 'pause'", "schema_change_policy = 'stop'"):
        assert opt in sql


def test_pubsub_requires_project():
    with pytest.raises(ValueError):
        sink_uri(CdcConfig(sink="pubsub"), "t")


def test_export_statement_lists_columns_explicitly():
    sql = export_statement("movr", "public", "events", ["rowid", "kind"], "nodelocal://1/snapshot/events", "5.0")
    assert sql == ('EXPORT INTO PARQUET \'nodelocal://1/snapshot/events\' FROM SELECT "rowid", "kind" '
                   'FROM "movr"."public"."events" AS OF SYSTEM TIME \'5.0\'')


def test_export_casts_decimal_and_text_types_to_string():
    sql = export_statement("db", "public", "t", [("id", "int"), ("amount", "decimal"), ("dur", "to_text"),
                                                ("vals", "array:decimal"), ("doc", "json")], "u", "5.0")
    assert '"amount"::STRING AS "amount"' in sql and '"dur"::STRING AS "dur"' in sql
    assert '"vals"::STRING[] AS "vals"' in sql and '"id", ' in sql and '"doc" FROM' in sql


# --- snapshot.method: changefeed (scan-only changefeeds at cursor T0) ------------------------
def test_scan_statement_scans_as_of_t0_and_ends():
    from crdb2spanner.crdb.snapshot import scan_statement

    sql = scan_statement("db", "public", "Order", "gs://b/j/snapshot/Order?AUTH=implicit", "5.0000000000")
    assert sql.startswith('CREATE CHANGEFEED FOR TABLE "db"."public"."Order" INTO \'gs://b/j/snapshot/Order?AUTH=implicit\'')
    for opt in ("cursor = '5.0000000000'", "initial_scan = 'only'", "format = 'json'"):
        assert opt in sql
    for refused in ("updated", "resolved", "mvcc_timestamp"):  # CockroachDB rejects these with initial_scan = 'only'
        assert refused not in sql


class _Cur:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        self.conn.sql.append(sql)
        self._rows = self.conn.respond(sql, params)

    def fetchone(self):
        return self._rows[0]

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, respond):
        self.sql, self.respond = [], respond

    def cursor(self):
        return _Cur(self)


def _mapping(*tables):
    from types import SimpleNamespace

    return SimpleNamespace(tables=[SimpleNamespace(source=t) for t in tables])


def test_start_scan_one_job_per_table_with_one_t0():
    from crdb2spanner.crdb.snapshot import start_scan

    ids = iter([101, 102])
    conn = _Conn(lambda sql, p: [("7.0000000000",)] if "cluster_logical_timestamp" in sql else [(next(ids),)])
    man = start_scan(conn, "db", "public", _mapping("a", "b"), "gs://bkt/j/snapshot?AUTH=implicit", log=lambda *a: None)
    assert man.method == "changefeed" and not man.complete and man.t0 == "7.0000000000"
    assert man.jobs == {"a": 101, "b": 102}
    assert man.tables == {"a": "gs://bkt/j/snapshot/a", "b": "gs://bkt/j/snapshot/b"}
    scans = [s for s in conn.sql if s.startswith("CREATE CHANGEFEED")]
    assert len(scans) == 2 and all("cursor = '7.0000000000'" in s for s in scans)
    assert "INTO 'gs://bkt/j/snapshot/a?AUTH=implicit'" in scans[0]


def test_wait_scan_polls_until_all_succeed_and_fails_on_error(monkeypatch):
    from crdb2spanner.crdb import snapshot as snap

    monkeypatch.setattr(snap.time, "sleep", lambda s: None)
    polls = iter([[(101, "running", ""), (102, "succeeded", "")],
                  [(101, "succeeded", ""), (102, "succeeded", "")]])
    man = snap.SnapshotManifest(t0="7.0", method="changefeed", jobs={"a": 101, "b": 102}, complete=False)
    assert snap.wait_scan(_Conn(lambda sql, p: next(polls)), man, log=lambda *a: None).complete

    man.complete = False
    failing = _Conn(lambda sql, p: [(101, "failed", "gs: permission denied"), (102, "running", "")])
    with pytest.raises(RuntimeError, match="a \\(job 101\\) failed: gs: permission denied"):
        snap.wait_scan(failing, man, log=lambda *a: None)


def test_manifest_from_before_the_method_field_still_loads(tmp_path):
    from crdb2spanner.crdb.snapshot import SnapshotManifest

    p = tmp_path / "snapshot.json"
    p.write_text('{"t0": "5.0", "tables": {"a": "gs://x/a"}, "rows": {"a": 3}}')
    m = SnapshotManifest.load(p)
    assert m.method == "export" and m.complete
