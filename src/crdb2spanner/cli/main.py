"""crdb2spanner CLI.

Every command takes ``--config job.yaml``; artefacts land in ``<work_dir>/<job_id>/``:

    catalog.json  assessment.md/.json  ddl_tables.sql  ddl_indexes.sql  ddl_post.sql
    mapping.json  smt_input.sql  snapshot.json  state.json  logs/<time>-<command>.log

Beam/Dataflow options go after ``--``, e.g.
    crdb2spanner load -c job.yaml -- --runner DataflowRunner --project P --region R ...
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Optional

import typer

from ..config import JobConfig, load_job_config
from ..control.state import JobState

app = typer.Typer(no_args_is_help=True, add_completion=False, help="CockroachDB -> Spanner (PG) migration")
cf_app = typer.Typer(no_args_is_help=True, help="Manage CockroachDB changefeeds")
schema_app = typer.Typer(no_args_is_help=True, help="Apply Spanner DDL")
dev_app = typer.Typer(no_args_is_help=True, help="Local test-environment helpers")
pubsub_app = typer.Typer(no_args_is_help=True, help="Pub/Sub topics and subscriptions for CDC")
app.add_typer(cf_app, name="changefeed")
app.add_typer(schema_app, name="schema")
seq_app = typer.Typer(no_args_is_help=True, help="Spanner sequences vs migrated keys")
app.add_typer(seq_app, name="sequences")
app.add_typer(dev_app, name="dev")
app.add_typer(pubsub_app, name="pubsub")
image_app = typer.Typer(no_args_is_help=True, help="Dataflow worker image")
app.add_typer(image_app, name="worker-image")

ConfigOpt = typer.Option(..., "--config", "-c", help="job YAML", exists=True, dir_okay=False)
BEAM_CTX = {"allow_extra_args": True, "ignore_unknown_options": True}


class _Tee:
    """Copy a stream to the job's log file as well."""

    def __init__(self, stream, log):
        self.stream, self.log = stream, log

    def write(self, data):
        self.log.write(data)
        self.log.flush()
        return self.stream.write(data)

    def flush(self):
        self.stream.flush()

    def __getattr__(self, name):
        return getattr(self.stream, name)


def _start_log(jd: Path) -> None:
    """Every command run against a job leaves a log in <job dir>/logs/."""
    import datetime as dt
    import logging
    import re

    if isinstance(sys.stdout, _Tee):
        return
    cmd = "-".join(a for a in sys.argv[1:3] if not a.startswith("-")) or "run"
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (jd / "logs").mkdir(parents=True, exist_ok=True)
    path = jd / "logs" / f"{stamp}-{re.sub(r'[^A-Za-z0-9_.-]', '_', cmd)}.log"
    log = open(path, "a", encoding="utf-8")  # noqa: SIM115 - kept open for the life of the command
    log.write(f"# crdb2spanner {' '.join(sys.argv[1:])}\n")
    sys.stdout, sys.stderr = _Tee(sys.stdout, log), _Tee(sys.stderr, log)
    handler = logging.StreamHandler(log)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)


def _ctx(config: Path) -> tuple[JobConfig, Path, JobState]:
    cfg = load_job_config(config)
    jd = cfg.job_dir
    try:
        _start_log(jd)
    except OSError:
        pass  # logging is best effort; never block a command
    return cfg, jd, JobState.load(jd, cfg.job_id)


def _mapping(jd: Path):
    from ..schema.mapping import MappingSpec

    p = jd / "mapping.json"
    if not p.exists():
        raise typer.BadParameter(f"{p} not found - run `crdb2spanner convert` first")
    return MappingSpec.load(p)


def _tables(cfg: JobConfig, mapping, table: Optional[list[str]]) -> list[str]:
    names = [t.source for t in mapping.tables if cfg.selects(t.source)]
    if table:
        names = [n for n in names if n in table]
    return names


# --------------------------------------------------------------------------------------
@app.command()
def assess(config: Path = ConfigOpt):
    """Introspect the source and write catalog.json + assessment report."""
    from ..assess.rules import assess as run_rules
    from ..assess.rules import render_json, render_markdown
    from ..crdb import connect
    from ..crdb.catalog import check_key_overrides, introspect

    cfg, jd, st = _ctx(config)
    with connect(cfg.source.resolve_dsn()) as conn:
        cat = introspect(conn, cfg.source.database, cfg.source.schema)
        cat.key_checks = check_key_overrides(conn, cfg.source.schema, cfg.primary_key_overrides)
    (jd / "catalog.json").write_text(cat.to_json())
    findings = run_rules(cat, cfg.tables or None, cfg.exclude_tables)
    (jd / "assessment.md").write_text(render_markdown(cat, findings))
    (jd / "assessment.json").write_text(render_json(findings))
    st.advance(jd, "ASSESSED", tables=len(cat.tables), findings=len(findings))
    blockers = [f for f in findings if f.severity == "blocker"]
    typer.echo(f"{len(cat.tables)} tables, {len(findings)} findings ({len(blockers)} blockers) "
               f"-> {jd / 'assessment.md'}")


@app.command()
def convert(config: Path = ConfigOpt,
            smt: bool = typer.Option(True, help="also write smt_input.sql for the SMT UI"),
            refresh: bool = typer.Option(False, help="re-read the source catalog even if catalog.json exists")):
    """Generate Spanner PG-dialect DDL + mapping.json (built-in converter).

    Uses catalog.json from `assess`; without it (or with --refresh) reads the source catalog itself."""
    from ..crdb.catalog import Catalog
    from ..schema.converter import convert as run_convert
    from ..schema.smt_bridge import crdb_to_pg_ddl

    cfg, jd, st = _ctx(config)
    cat_path = jd / "catalog.json"
    if refresh or not cat_path.exists():
        from ..crdb import connect
        from ..crdb.catalog import check_key_overrides, introspect

        with connect(cfg.source.resolve_dsn()) as conn:
            cat = introspect(conn, cfg.source.database, cfg.source.schema)
            cat.key_checks = check_key_overrides(conn, cfg.source.schema, cfg.primary_key_overrides)
        jd.mkdir(parents=True, exist_ok=True)
        cat_path.write_text(cat.to_json())
        typer.echo(f"read source catalog: {len(cat.tables)} tables -> {cat_path}")
    else:
        cat = Catalog.load(cat_path)
    from ..schema.converter import ConvertOptions

    opts = ConvertOptions(uuid_native=cfg.uuid_native, strict_shadow=(cfg.apply.mode == "strict"),
                          shadow_prefix=cfg.apply.shadow_prefix, rename_columns=cfg.rename_columns,
                          primary_key_overrides=cfg.primary_key_overrides)
    res = run_convert(cat, only=cfg.tables or None, exclude=cfg.exclude_tables,
                      target_database=cfg.target.database, options=opts)
    for phase in ("tables", "indexes", "post"):
        (jd / f"ddl_{phase}.sql").write_text(res.render(phase))
    (jd / "mapping.json").write_text(res.mapping.to_json())
    (jd / "conversion_issues.json").write_text(json.dumps([i.__dict__ for i in res.issues], indent=2))
    if smt:
        src = "\n".join(t.create_statement.rstrip(";") + ";" for t in cat.tables if cfg.selects(t.name))
        (jd / "smt_input.sql").write_text(crdb_to_pg_ddl(src))
    st.advance(jd, "CONVERTED", issues=len(res.issues))
    typer.echo(f"wrote DDL + mapping for {len(res.mapping.tables)} tables, {len(res.issues)} issues -> {jd}")


@schema_app.command("apply")
def schema_apply(config: Path = ConfigOpt,
                 phase: str = typer.Option("tables", help="tables | indexes | post | delta | fk_readd "
                                                          "(delta / fk_readd come from `schema check`)"),
                 create_database: bool = typer.Option(
                     False, help="optional: create the PostgreSQL-dialect database if missing (normally the "
                                 "platform team creates it)")):
    """Apply a DDL phase to Spanner."""
    from ..spanner.admin import apply_ddl, check_database, ensure_database, split_ddl

    cfg, jd, st = _ctx(config)
    if create_database and ensure_database(cfg.target):
        typer.echo(f"created PostgreSQL-dialect database {cfg.target.database}")
    try:
        check_database(cfg.target)
    except RuntimeError as e:
        typer.echo(f"error: {e}", err=True)
        raise typer.Exit(1) from e
    f = jd / f"ddl_{phase}.sql"
    if not f.exists():
        hint = "schema check" if phase in ("delta", "fk_readd") else "convert"
        raise typer.BadParameter(f"{f} not found - run `crdb2spanner {hint}` first")
    apply_ddl(cfg.target, split_ddl(f.read_text()), log=typer.echo)
    next_phase = {"tables": "SCHEMA_APPLIED", "indexes": "INDEXES_APPLIED", "delta": "SCHEMA_APPLIED"
                  }.get(phase, st.phase)
    st.advance(jd, next_phase, ddl_phase=phase)


@schema_app.command("check")
def schema_check(config: Path = ConfigOpt):
    """Compare this job's mapping with an existing Spanner schema (data-only path).

    Writes ddl_delta.sql (missing shadow tables, FK drops - apply before loading) and
    ddl_fk_readd.sql (FKs to add back after cutover). Exit code 1 on blockers."""
    from ..crdb import connect
    from ..spanner.admin import _client, split_ddl
    from ..spanner.check import check, read_live_schema
    from ..spanner.sequences import plan

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    mapping.tables = [t for t in mapping.tables if cfg.selects(t.source)]
    db = _client(cfg.target).instance(cfg.target.instance).database(cfg.target.database)
    if not db.exists():
        raise typer.BadParameter(f"Spanner database {cfg.target.database} does not exist")
    live = read_live_schema(db)
    read = lambda n: split_ddl((jd / n).read_text()) if (jd / n).exists() else []  # noqa: E731
    res = check(mapping, live, read("ddl_tables.sql"), read("ddl_post.sql"), strict=cfg.apply.mode == "strict")
    with connect(cfg.source.resolve_dsn()) as conn:
        for p in plan(mapping, live.sequences, conn, cfg.source.schema):
            if p.change:
                res.add("warning", None, f"sequence {p.name}: skip range up to {p.current} but {p.note} needs "
                        f"{p.required} - run `crdb2spanner sequences sync` (after the load, and at cutover)")
    (jd / "ddl_delta.sql").write_text("".join(s.rstrip(";") + ";\n\n" for s in res.delta_ddl))
    (jd / "ddl_fk_readd.sql").write_text("".join(s.rstrip(";") + ";\n\n" for s in res.fk_readd_ddl))
    order = {"blocker": 0, "warning": 1, "info": 2}
    for f in sorted(res.findings, key=lambda f: (order[f.severity], f.table or "")):
        color = {"blocker": "red", "warning": "yellow"}.get(f.severity)
        typer.secho(f"{f.severity.upper():8} {f.table or '-':24} {f.message}", fg=color)
    n = {s: sum(f.severity == s for f in res.findings) for s in order}
    typer.echo(f"{n['blocker']} blocker(s), {n['warning']} warning(s); ddl_delta.sql: {len(res.delta_ddl)} "
               f"statement(s), ddl_fk_readd.sql: {len(res.fk_readd_ddl)} -> {jd}")
    if not res.ok:
        raise typer.Exit(1)


@seq_app.command("sync")
def sequences_sync(config: Path = ConfigOpt,
                   dry_run: bool = typer.Option(False, "--dry-run", help="show the changes, apply nothing")):
    """Widen each sequence's SKIP RANGE to cover the source's current values (DMS-style sequence step).

    Run after the bulk load in a promoted environment, and at cutover after writes are frozen.
    Only ever widens a range, so it is safe to re-run."""
    from ..crdb import connect
    from ..spanner.admin import _client, current_ddl
    from ..spanner.sequences import alter_statements, live_sequences, plan

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    db = _client(cfg.target).instance(cfg.target.instance).database(cfg.target.database)
    live = live_sequences(current_ddl(db))
    with connect(cfg.source.resolve_dsn()) as conn:
        plans = plan(mapping, live, conn, cfg.source.schema)
    for p in plans:
        action = (f"SKIP RANGE 1 {p.current} -> 1 {p.required}" if p.change
                  else "ok" if p.required is not None else "nothing to do")
        typer.echo(f"{p.name:40} {p.kind:12} {action:45} ({p.note})")
    stmts = alter_statements(plans)
    if not stmts:
        typer.echo("all sequences already clear of the source values")
        return
    if dry_run:
        typer.echo("\n".join(stmts))
        return
    db.update_ddl(stmts).result(600)
    st.advance(jd, st.phase, sequences_synced=len(stmts))
    typer.echo(f"updated {len(stmts)} sequence(s)")


@app.command()
def snapshot(config: Path = ConfigOpt, t0: Optional[str] = typer.Option(None, help="reuse an HLC"),
             wait: bool = typer.Option(True, help="changefeed method: wait for the scans to finish"),
             timeout: Optional[int] = typer.Option(None, help="changefeed method: stop waiting after N seconds")):
    """Pick T0 and write every mapped table as of T0 (snapshot.method: export or changefeed)."""
    from ..crdb import connect
    from ..crdb.snapshot import SnapshotManifest, gc_ttl_seconds, start_scan, take_snapshot, wait_scan

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    mapping.tables = [t for t in mapping.tables if cfg.selects(t.source)]
    mpath = jd / "snapshot.json"
    with connect(cfg.source.resolve_dsn()) as conn:
        if cfg.snapshot.method == "changefeed":
            man = SnapshotManifest.load(mpath) if mpath.exists() else None
            if man is not None and man.method == "changefeed" and not man.complete and not t0:
                typer.echo(f"snapshot already started at T0 = {man.t0}; waiting for its scans")
            else:
                man = start_scan(conn, cfg.source.database, cfg.source.schema, mapping,
                                 cfg.snapshot.export_uri, t0=t0, log=typer.echo)
                man.save(mpath)
                st.t0 = man.t0
                st.save(jd)
                typer.echo(f"T0 = {man.t0}  (scan changefeeds protect T0 from garbage collection while they run)")
            if not wait:
                typer.echo("not waiting: run `snapshot` again to wait for completion before `load`")
                return
            wait_scan(conn, man, timeout_s=timeout, log=typer.echo)
            man.save(mpath)
            st.advance(jd, "SNAPSHOT_TAKEN", t0=man.t0, method="changefeed")
            typer.echo(f"snapshot complete, T0 = {man.t0}")
            return
        for t in mapping.tables:
            ttl = gc_ttl_seconds(conn, cfg.source.database, t.source)
            if ttl is not None and ttl < 3600:
                typer.secho(f"warning: {t.source} gc.ttlseconds={ttl}; snapshot + changefeed start "
                            "must complete inside this window", fg="yellow")
        man = take_snapshot(conn, cfg.source.database, cfg.source.schema, mapping,
                            cfg.snapshot.export_uri, t0=t0, log=typer.echo)
    man.save(mpath)
    st.t0 = man.t0
    st.advance(jd, "SNAPSHOT_TAKEN", t0=man.t0, rows=man.rows)
    typer.echo(f"T0 = {man.t0}  rows = {sum(man.rows.values())}")


@app.command(context_settings=BEAM_CTX)
def load(ctx: typer.Context, config: Path = ConfigOpt,
         table: Optional[list[str]] = typer.Option(None, "--table", "-t")):
    """Dataflow/Beam batch: snapshot Parquet -> Spanner."""
    from ..pipelines import bulk_load

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    tables = _tables(cfg, mapping, table)
    man = jd / "snapshot.json"
    if cfg.snapshot.method == "changefeed" and man.exists():
        from ..crdb.snapshot import SnapshotManifest
        if not SnapshotManifest.load(man).complete:
            raise typer.BadParameter("the snapshot changefeeds have not finished: run `snapshot` to wait for them")
    bulk_load.run(cfg, mapping, cfg.snapshot.read_path, tables, list(ctx.args))
    st.advance(jd, "LOADED", tables=tables)
    typer.echo(f"bulk load finished for {len(tables)} tables")


@cf_app.command("create")
def changefeed_create(config: Path = ConfigOpt,
                      table: Optional[list[str]] = typer.Option(None, "--table", "-t"),
                      cursor: Optional[str] = typer.Option(None, help="defaults to snapshot T0"),
                      dry_run: bool = typer.Option(False, help="print SQL only")):
    """Create one changefeed per table starting at cursor=T0."""
    from ..crdb import connect
    from ..crdb.changefeed import create, create_statement

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    cursor = cursor or st.t0
    if not cursor:
        raise typer.BadParameter("no cursor: run `snapshot` first or pass --cursor")
    tables = _tables(cfg, mapping, table)
    if dry_run:
        for t in tables:
            typer.echo(create_statement(cfg.source.database, cfg.source.schema, t, cfg.cdc, cursor,
                                        diff=mapping.table(t).key_from_row) + ";")
        return
    with connect(cfg.source.resolve_dsn()) as conn:
        for t in tables:
            if t in st.changefeeds:
                typer.echo(f"{t}: changefeed {st.changefeeds[t]} already recorded, skipping")
                continue
            jid = create(conn, cfg.source.database, cfg.source.schema, t, cfg.cdc, cursor,
                         diff=mapping.table(t).key_from_row)
            st.changefeeds[t] = jid
            typer.echo(f"{t}: changefeed job {jid}")
    st.advance(jd, "REPLICATING", cursor=cursor)


@cf_app.command("list")
def changefeed_list(config: Path = ConfigOpt):
    """Show changefeed jobs and their lag (from the high-water timestamp)."""
    from ..crdb import connect
    from ..crdb.changefeed import list_jobs

    cfg, jd, st = _ctx(config)
    ids = set(st.changefeeds.values())
    with connect(cfg.source.resolve_dsn()) as conn:
        for j in list_jobs(conn):
            mark = "*" if j.job_id in ids else " "
            lag = f"{j.lag_seconds:8.1f}s" if j.lag_seconds is not None else "       -"
            typer.echo(f"{mark} {j.job_id}  {j.status:<10} lag={lag}  {j.description[:90]}")


@cf_app.command("cancel")
def changefeed_cancel(config: Path = ConfigOpt,
                      table: Optional[list[str]] = typer.Option(None, "--table", "-t")):
    """Cancel this job's changefeeds (all, or the given tables)."""
    from ..crdb import connect
    from ..crdb.changefeed import cancel

    cfg, jd, st = _ctx(config)
    with connect(cfg.source.resolve_dsn()) as conn:
        for t, jid in list(st.changefeeds.items()):
            if table and t not in table:
                continue
            cancel(conn, jid)
            st.changefeeds.pop(t)
            typer.echo(f"{t}: cancelled {jid}")
    st.save(jd)


@app.command(context_settings=BEAM_CTX)
def replicate(ctx: typer.Context, config: Path = ConfigOpt,
              source: Optional[str] = typer.Option(
                  None, help="pubsub | files | gcs_notify (default: cdc.sink; gcs_notify = files in Cloud "
                             "Storage announced by bucket notifications, streaming)"),
              follow: bool = typer.Option(False, help="files source: keep watching for new files"),
              table: Optional[list[str]] = typer.Option(None, "--table", "-t")):
    """Dataflow/Beam CDC apply: changefeed -> Spanner."""
    from ..pipelines import cdc_apply

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    tables = _tables(cfg, mapping, table)
    cdc_apply.run(cfg, mapping, tables, list(ctx.args), source=source or cfg.cdc.sink, follow=follow)


@app.command()
def validate(config: Path = ConfigOpt,
             table: Optional[list[str]] = typer.Option(None, "--table", "-t"),
             as_of: Optional[str] = typer.Option(None, help="HLC to compare at (default: now)"),
             buckets: int = typer.Option(1024),
             counts_only: bool = typer.Option(False, "--counts-only",
                                              help="compare row counts only (fast; does not check values)")):
    """Compare source and target at one timestamp (counts + bucketed row hashes)."""
    from ..validate.compare import run as run_validate

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    results = run_validate(cfg, mapping, _tables(cfg, mapping, table), as_of, buckets, log=typer.echo,
                           counts_only=counts_only)
    (jd / "validation.json").write_text(json.dumps([r.__dict__ for r in results], indent=2))
    if all(r.ok for r in results):
        if counts_only:
            typer.secho("row counts match (values not compared: run validate without --counts-only for that)",
                        fg="green")
            return
        st.advance(jd, "VALIDATED", tables=len(results))
        typer.secho("validation passed", fg="green")
    else:
        typer.secho("validation FAILED", fg="red")
        raise typer.Exit(1)


@app.command()
def status(config: Path = ConfigOpt):
    """Job phase, T0, changefeeds."""
    cfg, jd, st = _ctx(config)
    typer.echo(f"job {st.job_id}: phase={st.phase} t0={st.t0}")
    for t, j in st.changefeeds.items():
        typer.echo(f"  changefeed {t}: {j}")
    typer.echo(f"  artefacts: {jd}")


@pubsub_app.command("create")
def pubsub_create(config: Path = ConfigOpt, table: Optional[list[str]] = typer.Option(None, "--table", "-t")):
    """Create one topic + subscription per table (existing ones are reused)."""
    from ..control import pubsub_admin

    cfg, jd, st = _ctx(config)
    _require_pubsub(cfg)
    failures = pubsub_admin.create(cfg.cdc, _tables(cfg, _mapping(jd), table), log=typer.echo)
    if failures:
        raise typer.Exit(1)


@pubsub_app.command("delete")
def pubsub_delete(config: Path = ConfigOpt, table: Optional[list[str]] = typer.Option(None, "--table", "-t"),
                  yes: bool = typer.Option(False, "--yes", help="actually delete (default: dry run)")):
    """Delete each table's subscription then topic. Dry run unless --yes."""
    from ..control import pubsub_admin

    cfg, jd, st = _ctx(config)
    _require_pubsub(cfg)
    tables = _tables(cfg, _mapping(jd), table)
    if not yes:
        for t in tables:
            typer.echo("would delete: " + "  ".join(pubsub_admin.names(cfg.cdc, t)))
        typer.echo("dry run - pass --yes to delete")
        return
    if pubsub_admin.delete(cfg.cdc, tables, log=typer.echo):
        raise typer.Exit(1)


@pubsub_app.command("list")
def pubsub_list(config: Path = ConfigOpt):
    """List this job's topics and their subscriptions."""
    from ..control import pubsub_admin

    cfg, jd, st = _ctx(config)
    _require_pubsub(cfg)
    pubsub_admin.list_all(cfg.cdc, log=typer.echo)


def _require_pubsub(cfg: JobConfig) -> None:
    if not cfg.cdc.pubsub_project:
        raise typer.BadParameter("cdc.pubsub_project is not set in the job config")


@app.command()
def count(config: Path = ConfigOpt, table: Optional[list[str]] = typer.Option(None, "--table", "-t"),
          estimate: bool = typer.Option(False, help="source: use table statistics instead of count(*)")):
    """Row counts per table: source vs target (quick check; `validate` compares contents)."""
    from ..crdb import connect
    from ..spanner.data import count_rows

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    tables = _tables(cfg, mapping, table)
    src: dict[str, object] = {}
    with connect(cfg.source.resolve_dsn()) as conn:
        cur = conn.cursor()
        for t in tables:
            try:
                if estimate:
                    cur.execute("SELECT estimated_row_count FROM crdb_internal.table_row_statistics "
                                "WHERE table_name = %s", (t,))
                    row = cur.fetchone()
                    src[t] = row[0] if row else "no stats"
                else:
                    cur.execute(f'SELECT count(*) FROM "{cfg.source.schema}"."{t}"')
                    src[t] = cur.fetchone()[0]
            except Exception as e:  # noqa: BLE001
                src[t] = f"error: {e}"
    tgt = count_rows(cfg.target, [mapping.table(t).target for t in tables])
    typer.echo(f"{'table':<30} {'source':>12} {'target':>12} {'diff':>10}")
    for t in tables:
        s, g = src[t], tgt[mapping.table(t).target]
        diff = (s - g) if isinstance(s, int) and isinstance(g, int) else ""
        typer.echo(f"{t:<30} {s!s:>12} {g!s:>12} {diff!s:>10}")


@app.command("truncate-target")
def truncate_target(config: Path = ConfigOpt, table: Optional[list[str]] = typer.Option(None, "--table", "-t"),
                    yes: bool = typer.Option(False, "--yes", help="required: confirms deleting target rows")):
    """Empty target tables (and their shadow tables) with partitioned DML - for re-running a test."""
    from ..spanner.data import truncate

    cfg, jd, st = _ctx(config)
    mapping = _mapping(jd)
    names = []
    for t in _tables(cfg, mapping, table):
        tm = mapping.table(t)
        names.append(tm.target)
        if tm.shadow_table:
            names.append(tm.shadow_table)
    if not yes:
        typer.echo("would empty: " + ", ".join(names) + "\ndry run - pass --yes to delete")
        return
    truncate(cfg.target, names, log=typer.echo)


@app.command()
def wave(template: Path = typer.Option(..., "--template", exists=True, dir_okay=False,
                                       help="job YAML with {db} placeholders"),
         db: Optional[list[str]] = typer.Option(None, "--db", help="database name (repeatable)"),
         databases_file: Optional[Path] = typer.Option(None, "--databases-file", exists=True,
                                                       help="one database name per line"),
         steps: str = typer.Option("assess,convert", help="comma-separated: assess,convert"),
         name: str = typer.Option("wave1", "--name", help="wave name (output folder)"),
         work_dir: Path = typer.Option(Path("./.local"), help="where waves/<name>/ is written")):
    """Run assess/convert for many databases from one template; writes a summary table."""
    from ..control.wave import run as run_wave

    dbs = list(db or [])
    if databases_file:
        dbs += [ln.strip() for ln in databases_file.read_text().splitlines()
                if ln.strip() and not ln.startswith("#")]
    if not dbs:
        raise typer.BadParameter("give --db (repeatable) or --databases-file")
    run_wave(template, dbs, [s.strip() for s in steps.split(",") if s.strip()], name, work_dir, log=typer.echo)


@app.command()
def init(directory: Path = typer.Argument(Path("."), help="workspace folder (created if missing)"),
         name: str = typer.Option("job.yaml", "--name", help="file name of the job YAML")):
    """Start a workspace: write a commented job YAML to fill in."""
    from importlib.resources import files

    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    if target.exists():
        raise typer.BadParameter(f"{target} already exists")
    target.write_bytes(files("crdb2spanner.resources").joinpath("job.yaml").read_bytes())
    typer.echo(f"wrote {target}\nnext: fill it in, then  crdb2spanner assess -c {target}")


@image_app.command("build")
def worker_image_build(
        project: str = typer.Option(..., envvar="GCP_PROJECT", help="GCP project (env GCP_PROJECT)"),
        region: str = typer.Option("europe-west2", envvar="REGION", help="Artifact Registry region (env REGION)"),
        repo: str = typer.Option("c2s", envvar="REPO", help="Artifact Registry repository"),
        image: Optional[str] = typer.Option(None, help="full image URI (default: <repo>/worker:<versions>)"),
        local_docker: bool = typer.Option(False, "--local-docker", envvar="LOCAL_DOCKER",
                                          help="build with local docker instead of Cloud Build")):
    """Build the Dataflow worker image from this installation and push it to Artifact Registry."""
    from ..packaging import build_worker_image

    uri = build_worker_image(project, region, repo, image=image, local_docker=local_docker, log=typer.echo)
    typer.echo(f"\nexport C2S_WORKER_IMAGE={uri}")


@app.command()
def version():
    """Show crdb2spanner, Python and Apache Beam versions (workers must match)."""
    import platform

    from ..packaging import version as pkg_version

    try:
        import apache_beam
        beam = apache_beam.__version__
    except ImportError:
        beam = "not installed"
    typer.echo(f"crdb2spanner {pkg_version()}  Python {platform.python_version()}  Beam {beam}")


@dev_app.command("init-emulator")
def dev_init_emulator(config: Path = ConfigOpt):
    """Create the emulator instance + PG-dialect database from the job config."""
    from ..spanner.admin import ensure_database, ensure_emulator_instance

    cfg = load_job_config(config)
    if not cfg.target.emulator_host:
        raise typer.BadParameter("target.emulator_host is not set - refusing to touch a real instance")
    ensure_emulator_instance(cfg.target)
    created = ensure_database(cfg.target)
    typer.echo(f"emulator instance {cfg.target.instance} ready; database {cfg.target.database} "
               f"{'created' if created else 'exists'} (PostgreSQL dialect)")


if __name__ == "__main__":
    app()
