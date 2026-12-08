"""Consistent snapshot: pick T0 (an HLC timestamp) and write every table as of T0.

Two methods (``snapshot.method``):
  changefeed  (default) ``CREATE CHANGEFEED ... WITH cursor = T0, initial_scan = 'only'``: one scan-only
              changefeed per table, writing JSON files like the CDC changefeeds. Cockroach Labs'
              recommended replacement for EXPORT; the jobs protect T0 from garbage collection
              while they run, and the rows use the same JSON encoding as CDC.
  export      ``EXPORT INTO PARQUET ... AS OF SYSTEM TIME T0`` (synchronous, one statement per table);
              may be deprecated, but works for tables with several column families

The same T0 is later used as the CDC changefeed ``cursor``, so bulk + CDC have no gap/overlap.
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from ..schema.mapping import MappingSpec
from ..schema.values import renders_as_text


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


@dataclass
class SnapshotManifest:
    t0: str
    tables: dict[str, str] = field(default_factory=dict)  # table -> export URI
    rows: dict[str, int] = field(default_factory=dict)
    method: str = "export"
    jobs: dict[str, int] = field(default_factory=dict)    # changefeed method: table -> scan job id
    complete: bool = True

    def save(self, path: Path) -> None:
        path.write_text(json.dumps(asdict(self), indent=2))

    @classmethod
    def load(cls, path: Path) -> "SnapshotManifest":
        return cls(**json.loads(Path(path).read_text()))


def current_hlc(conn) -> str:
    cur = conn.cursor()
    cur.execute("SELECT cluster_logical_timestamp()::STRING")
    return cur.fetchone()[0]


def gc_ttl_seconds(conn, database: str, table: str) -> int | None:
    try:
        cur = conn.cursor()
        cur.execute(f"SHOW ZONE CONFIGURATION FROM TABLE {_q(database)}.public.{_q(table)}")
        raw = cur.fetchone()[1]
        for line in raw.splitlines():
            if "gc.ttlseconds" in line:
                return int(line.split("=")[1].strip().rstrip(","))
    except Exception:  # noqa: BLE001
        return None
    return None


# transforms whose values are exported as text: DECIMAL (Parquet cannot hold unbounded precision
# or NaN) and text-mapped types (INTERVAL, TIME, INET, BIT, ENUM...) so the snapshot renders
# them exactly as the changefeed JSON and the validator (::STRING) do
STRING_EXPORT = {"decimal": "STRING", "to_text": "STRING", "inet": "STRING",
                 "array:decimal": "STRING[]", "array:to_text": "STRING[]", "array:inet": "STRING[]"}


def select_expr(column: str, transform: str | None = None) -> str:
    cast = STRING_EXPORT.get(transform or "") or (
        ("STRING[]" if (transform or "").startswith("array:") else "STRING") if renders_as_text(transform) else None)
    return f"{_q(column)}::{cast} AS {_q(column)}" if cast else _q(column)


def export_statement(database: str, schema: str, table: str, columns: list, uri: str, t0: str) -> str:
    """``columns``: names, or (name, transform) pairs to apply the text casts."""
    exprs = [select_expr(*c) if isinstance(c, tuple) else _q(c) for c in columns]
    cols = ", ".join(exprs)  # explicit list: includes hidden rowid when mapped
    return (
        f"EXPORT INTO PARQUET '{uri}' FROM SELECT {cols} FROM "
        f"{_q(database)}.{_q(schema)}.{_q(table)} AS OF SYSTEM TIME '{t0}'"
    )


def take_snapshot(conn, database: str, schema: str, mapping: MappingSpec, export_uri: str,
                  t0: str | None = None, log=print) -> SnapshotManifest:
    t0 = t0 or current_hlc(conn)
    manifest = SnapshotManifest(t0=t0)
    base, _, qs = export_uri.partition("?")
    cur = conn.cursor()
    for tm in mapping.tables:
        uri = f"{base.rstrip('/')}/{tm.source}"
        uri_full = f"{uri}?{qs}" if qs else uri
        stmt = export_statement(database, schema, tm.source, [(c.source, c.transform) for c in tm.columns],
                                uri_full, t0)
        log(f"EXPORT {tm.source} AS OF {t0} -> {uri}")
        cur.execute(stmt)
        rows = sum(int(r[1]) for r in cur.fetchall())  # (filename, rows, bytes)
        manifest.tables[tm.source] = uri
        manifest.rows[tm.source] = rows
    return manifest


# --- changefeed initial scan ---------------------------------------------------------------
def scan_statement(database: str, schema: str, table: str, uri: str, t0: str) -> str:
    """Scan-only changefeed: every row as of T0, then the job ends (status succeeded)."""
    return (f"CREATE CHANGEFEED FOR TABLE {_q(database)}.{_q(schema)}.{_q(table)} INTO '{uri}' "
            f"WITH cursor = '{t0}', initial_scan = 'only', format = 'json', on_error = 'fail'")
    # no `updated`: CockroachDB rejects it with initial_scan = 'only'; every row is as of T0 anyway


def start_scan(conn, database: str, schema: str, mapping: MappingSpec, sink_uri: str,
               t0: str | None = None, log=print) -> SnapshotManifest:
    """Start one scan-only changefeed per table at T0; returns without waiting (see ``wait_scan``)."""
    t0 = t0 or current_hlc(conn)
    manifest = SnapshotManifest(t0=t0, method="changefeed", complete=False)
    base, _, qs = sink_uri.partition("?")
    cur = conn.cursor()
    for tm in mapping.tables:
        uri = f"{base.rstrip('/')}/{tm.source}"
        cur.execute(scan_statement(database, schema, tm.source, f"{uri}?{qs}" if qs else uri, t0))
        jid = int(cur.fetchone()[0])
        manifest.tables[tm.source] = uri
        manifest.jobs[tm.source] = jid
        log(f"SCAN {tm.source} AS OF {t0} -> {uri}  (changefeed job {jid})")
    return manifest


def scan_status(conn, job_ids: list[int]) -> dict[int, tuple[str, str]]:
    """job id -> (status, error) for the scan changefeeds."""
    if not job_ids:
        return {}
    cur = conn.cursor()
    cur.execute("SELECT job_id, status, coalesce(error, '') FROM [SHOW JOBS] WHERE job_id = ANY(%s)",
                ([int(j) for j in job_ids],))
    return {int(r[0]): (r[1], r[2]) for r in cur.fetchall()}


def wait_scan(conn, manifest: SnapshotManifest, poll_s: float = 10, timeout_s: float | None = None,
              log=print) -> SnapshotManifest:
    """Block until every scan changefeed has succeeded; raise if one failed, was cancelled or paused."""
    start = time.monotonic()
    names = {jid: t for t, jid in manifest.jobs.items()}
    reported: set[int] = set()
    while True:
        st = scan_status(conn, list(names))
        bad = {j: v for j, v in st.items() if v[0] in ("failed", "canceled", "paused", "reverting")}
        if bad:
            detail = "; ".join(f"{names[j]} (job {j}) {s}: {e}" for j, (s, e) in bad.items())
            raise RuntimeError(f"snapshot changefeed did not complete: {detail}")
        missing = set(names) - set(st)
        if missing:
            raise RuntimeError(f"snapshot changefeed jobs not found: {sorted(missing)}")
        for j, (s, _) in st.items():
            if s == "succeeded" and j not in reported:
                reported.add(j)
                log(f"  {names[j]}: scan complete")
        if len(reported) == len(names):
            manifest.complete = True
            return manifest
        if timeout_s is not None and time.monotonic() - start > timeout_s:
            raise TimeoutError(f"{len(names) - len(reported)} snapshot changefeed(s) still running; "
                               "run `snapshot` again to keep waiting")
        time.sleep(poll_s)
