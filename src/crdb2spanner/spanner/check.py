"""`crdb2spanner schema check`: is an existing Spanner schema ready for this job's data?

For the data-only path: the schema was applied beforehand (e.g. DDL generated in DEV and promoted
to UAT/PROD through a DBA pipeline). The job's mapping (from `convert`, run against *this*
environment's source) says what the load and CDC will write. This module compares it with the
live Spanner schema and produces:

* findings: blockers (the load would fail or lose data), warnings, info;
* ``ddl_delta.sql``: what to apply before loading - missing shadow tables (strict mode) and
  ``DROP CONSTRAINT`` for foreign keys (rows are written in parallel, so a child row can arrive
  before its parent);
* ``ddl_fk_readd.sql``: the foreign keys to add back after cutover.

Sequence skip ranges are reported here and fixed by `sequences sync`.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from ..schema.converter import q

# ---------------------------------------------------------------------------------------------
# live schema


@dataclass
class LiveColumn:
    name: str
    spanner_type: str
    nullable: bool = True
    default: str | None = None


@dataclass
class LiveTable:
    name: str
    columns: dict[str, LiveColumn] = field(default_factory=dict)  # lower-case name -> column
    primary_key: list[str] = field(default_factory=list)
    indexes: list[str] = field(default_factory=list)
    foreign_keys: list[str] = field(default_factory=list)


@dataclass
class LiveSchema:
    tables: dict[str, LiveTable] = field(default_factory=dict)  # lower-case name -> table
    sequences: dict[str, int | None] = field(default_factory=dict)  # name -> skip range upper bound

    def table(self, name: str) -> LiveTable | None:
        return self.tables.get(name.lower())


def read_live_schema(database) -> LiveSchema:
    """Read tables, columns, keys, indexes and FKs from INFORMATION_SCHEMA; sequences from the DDL."""
    from .sequences import live_sequences

    live = LiveSchema()

    def rows(sql: str):
        with database.snapshot() as snap:
            return list(snap.execute_sql(sql))

    try:
        cols = rows("SELECT table_name, column_name, spanner_type, is_nullable, column_default "
                    "FROM information_schema.columns WHERE table_schema = 'public' "
                    "ORDER BY table_name, ordinal_position")
    except Exception:  # noqa: BLE001 - spanner_type is Spanner-specific; fall back to the standard column
        cols = rows("SELECT table_name, column_name, data_type, is_nullable, column_default "
                    "FROM information_schema.columns WHERE table_schema = 'public' "
                    "ORDER BY table_name, ordinal_position")
    for t, c, ty, nullable, dflt in cols:
        lt = live.tables.setdefault(t.lower(), LiveTable(t))
        lt.columns[c.lower()] = LiveColumn(c, ty or "", str(nullable).upper() == "YES", dflt)
    for t, c in rows(
            "SELECT kcu.table_name, kcu.column_name FROM information_schema.table_constraints tc "
            "JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name "
            "AND tc.table_schema = kcu.table_schema "
            "WHERE tc.table_schema = 'public' AND tc.constraint_type = 'PRIMARY KEY' "
            "ORDER BY kcu.table_name, kcu.ordinal_position"):
        if t.lower() in live.tables:
            live.tables[t.lower()].primary_key.append(c)
    for t, name in rows("SELECT table_name, constraint_name FROM information_schema.table_constraints "
                        "WHERE table_schema = 'public' AND constraint_type = 'FOREIGN KEY'"):
        if t.lower() in live.tables:
            live.tables[t.lower()].foreign_keys.append(name)
    try:
        for t, name in rows("SELECT table_name, index_name FROM information_schema.indexes "
                            "WHERE table_schema = 'public' AND index_type = 'INDEX'"):
            if t.lower() in live.tables:
                live.tables[t.lower()].indexes.append(name)
    except Exception:  # noqa: BLE001 - index list is informational only
        pass
    from .admin import current_ddl

    live.sequences = live_sequences(current_ddl(database))
    return live


# ---------------------------------------------------------------------------------------------
# type comparison

_FAMILIES = {
    "varchar": "string", "character varying": "string", "text": "string", "string": "string",
    "bigint": "int64", "int8": "int64", "int64": "int64", "integer": "int64",
    "double precision": "float64", "float8": "float64", "float64": "float64",
    "real": "float32", "float4": "float32", "float32": "float32",
    "boolean": "bool", "bool": "bool",
    "numeric": "numeric", "decimal": "numeric",
    "timestamptz": "timestamp", "timestamp with time zone": "timestamp", "timestamp": "timestamp",
    "bytea": "bytes", "bytes": "bytes", "jsonb": "json", "json": "json", "date": "date", "uuid": "uuid",
}


def type_family(t: str) -> tuple[str, int | None]:
    """'varchar(36)' -> ('string', 36); 'character varying[]' -> ('string[]', None)."""
    t = (t or "").strip().lower()
    arr = t.endswith("[]")
    base = t[:-2].strip() if arr else t
    if base.startswith("array<") and base.endswith(">"):  # spanner_type spelling for arrays
        arr, base = True, base[6:-1].strip()
    m = re.search(r"\((\d+)\)", base)
    length = int(m.group(1)) if m else None
    base = re.sub(r"\(.*?\)", "", base).strip()
    fam = _FAMILIES.get(base, base)
    return fam + ("[]" if arr else ""), length


# ---------------------------------------------------------------------------------------------
# comparison


@dataclass
class Finding:
    severity: str  # blocker | warning | info
    table: str | None
    message: str


@dataclass
class CheckResult:
    findings: list[Finding] = field(default_factory=list)
    delta_ddl: list[str] = field(default_factory=list)
    fk_readd_ddl: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not any(f.severity == "blocker" for f in self.findings)

    def add(self, severity: str, table: str | None, message: str):
        self.findings.append(Finding(severity, table, message))


_CREATE_TABLE = re.compile(r'^\s*CREATE\s+TABLE\s+("(?:[^"]|"")+"|\w+)', re.IGNORECASE)
_ADD_FK = re.compile(r'^\s*ALTER\s+TABLE\s+("(?:[^"]|"")+"|\w+)\s+ADD\s+CONSTRAINT\s+("(?:[^"]|"")+"|\w+)\s+'
                     r'FOREIGN\s+KEY', re.IGNORECASE)


def _name(token: str) -> str:
    return token[1:-1].replace('""', '"') if token.startswith('"') else token


def check(mapping, live: LiveSchema, tables_ddl: list[str], post_ddl: list[str],
          strict: bool = True) -> CheckResult:
    """Compare the job's mapping (and its generated DDL) with the live Spanner schema."""
    res = CheckResult()
    created = {_name(m.group(1)).lower(): s for s in tables_ddl if (m := _CREATE_TABLE.match(s))}
    our_fks = {_name(m.group(2)).lower(): s for s in post_ddl if (m := _ADD_FK.match(s))}

    for tm in mapping.tables:
        lt = live.table(tm.target)
        if lt is None:
            res.add("blocker", tm.source, f"table {tm.target} does not exist on Spanner")
            continue
        # columns
        for c in tm.columns:
            lc = lt.columns.get(c.target.lower())
            if lc is None:
                res.add("blocker", tm.source, f"column {tm.target}.{c.target} (from {c.source}) does not exist")
                continue
            want, want_len = type_family(c.spanner_type)
            have, have_len = type_family(lc.spanner_type)
            if have == "array" and want.endswith("[]"):
                have = want  # data_type fallback only says ARRAY; element type not checked
            if want != have:
                hint = ""
                if {want, have} == {"uuid", "string"}:
                    hint = (" - set uuid_native: false in the job" if have == "string"
                            else " - set uuid_native: true in the job")
                res.add("blocker", tm.source, f"column {tm.target}.{c.target}: job writes {c.spanner_type}, "
                        f"Spanner has {lc.spanner_type}{hint}")
            elif have_len is not None and (want_len is None or want_len > have_len):
                res.add("warning", tm.source, f"column {tm.target}.{c.target}: Spanner allows {have_len} "
                        f"characters, the job maps {c.spanner_type}; longer values will be rejected")
            if not lc.nullable and c.nullable and c.source not in tm.primary_key:
                res.add("warning", tm.source, f"column {tm.target}.{c.target} is NOT NULL on Spanner but "
                        "nullable in the source; rows with NULL will be rejected")
        mapped = {c.target.lower() for c in tm.columns}
        for name, lc in lt.columns.items():
            if name not in mapped and not lc.nullable and not lc.default:
                res.add("blocker", tm.source, f"column {tm.target}.{lc.name} is NOT NULL without a default and "
                        "not written by the job; every insert would fail")
            elif name not in mapped:
                res.add("info", tm.source, f"column {tm.target}.{lc.name} is not written by the job")
        # key
        if [k.lower() for k in lt.primary_key] != [k.lower() for k in tm.target_pk]:
            res.add("blocker", tm.source, f"primary key on Spanner is ({', '.join(lt.primary_key)}), the job "
                    f"writes ({', '.join(tm.target_pk)}); updates and deletes would not find their rows")
        # load speed and ordering
        if lt.indexes:
            res.add("info", tm.source, f"{len(lt.indexes)} secondary index(es) present: the bulk load also "
                    "writes them (slower); otherwise fine")
        for fk in lt.foreign_keys:
            res.delta_ddl.append(f"ALTER TABLE {q(lt.name)} DROP CONSTRAINT {q(fk)}")
            if fk.lower() in our_fks:
                res.fk_readd_ddl.append(our_fks[fk.lower()])
                res.add("warning", tm.source, f"foreign key {fk} dropped before loading (ddl_delta.sql), "
                        "added back after cutover (ddl_fk_readd.sql)")
            else:
                res.add("warning", tm.source, f"foreign key {fk} dropped before loading (ddl_delta.sql); it is "
                        "not in this job's generated DDL, so add it back from your own DDL after cutover")
        # shadow table
        if strict and tm.shadow_table and live.table(tm.shadow_table) is None:
            stmt = created.get(tm.shadow_table.lower())
            if stmt:
                res.delta_ddl.insert(0, stmt)
                res.add("info", tm.source, f"shadow table {tm.shadow_table} missing: created by ddl_delta.sql")
            else:
                res.add("blocker", tm.source, f"shadow table {tm.shadow_table} missing and not in ddl_tables.sql")

    for e in mapping.sequences:
        if e["target"].lower() not in {n.lower() for n in live.sequences}:
            res.add("blocker", None, f"sequence {e['target']} does not exist on Spanner (column defaults use it)")
    return res
