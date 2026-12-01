"""Keep Spanner sequences clear of migrated key values (`crdb2spanner sequences sync`).

A Spanner ``BIT_REVERSED_POSITIVE`` sequence returns the bit-reversed value of an internal counter,
so it never continues from the source's last value the way ``setval`` would on PostgreSQL.
Collisions with migrated keys are avoided with ``SKIP RANGE 1 <n>``: the sequence never returns a
value in that range. ``convert`` sets the range from the source values at conversion time; this
module recomputes it from the *current* source values (at cutover, or in another environment)
and only ever widens it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from ..schema.converter import ROWID_SKIP_MAX, ConvertOptions, q

MAX_INT64 = (1 << 63) - 1
_SEQ_RE = re.compile(r'^\s*(?:CREATE|ALTER)\s+SEQUENCE\s+(?:IF\s+NOT\s+EXISTS\s+)?("(?:[^"]|"")+"|[\w.]+)',
                     re.IGNORECASE)
_SKIP_RE = re.compile(r"SKIP\s+RANGE\s+(\d+)\s+(\d+)", re.IGNORECASE)
# GoogleSQL-style rendering: OPTIONS (..., skip_range_max = 1000, ...)
_SKIP_OPT_RE = re.compile(r"skip_range_max\s*=\s*(\d+)", re.IGNORECASE)


def _unquote(name: str) -> str:
    return name[1:-1].replace('""', '"') if name.startswith('"') else name.lower()


def live_sequences(ddl_statements: list[str]) -> dict[str, int | None]:
    """Sequence name -> upper bound of its skip range (None: no skip range), from the database DDL."""
    out: dict[str, int | None] = {}
    for stmt in ddl_statements:
        m = _SEQ_RE.match(stmt)
        if not m:
            continue
        name = _unquote(m.group(1))
        skip = _SKIP_RE.search(stmt)
        opt = _SKIP_OPT_RE.search(stmt)
        if skip:
            out[name] = int(skip.group(2))
        elif opt:
            out[name] = int(opt.group(1))
        else:
            out.setdefault(name, None)
    return out


@dataclass
class SequencePlan:
    name: str
    kind: str
    current: int | None   # current skip range upper bound on Spanner (None: none / unknown)
    required: int | None  # what the source values need (None: nothing needed)
    note: str = ""

    @property
    def change(self) -> bool:
        return self.required is not None and (self.current is None or self.required > self.current)


def required_upper(entry: dict, src_conn, schema: str, opt: ConvertOptions | None = None) -> tuple[int | None, str]:
    """Skip-range upper bound the current source values need for one mapped sequence."""
    opt = opt or ConvertOptions()
    kind = entry.get("kind")
    cur = src_conn.cursor()
    if kind == "sequence":
        cur.execute(f'SELECT last_value FROM "{schema}"."{entry["source"]}"')
        last = int(cur.fetchone()[0] or 0)
        need = min(MAX_INT64, max(opt.sequence_skip_floor, last * opt.sequence_skip_factor))
        return need, f"source {entry['source']} last_value={last}"
    if kind == "unique_rowid":
        cur.execute(f'SELECT max("{entry["source_column"]}") FROM "{schema}"."{entry["source_table"]}"')
        top = cur.fetchone()[0]
        top = int(top) if top is not None else 0
        need = ROWID_SKIP_MAX if top <= ROWID_SKIP_MAX else min(MAX_INT64, top * 2)
        return need, f"source max({entry['source_table']}.{entry['source_column']})={top}"
    if kind == "rowid":
        # migrated keys are bit-reversed rowids (spread over the key space); new keys are
        # bit-reversed counter values. They can only meet if the counter reached a rowid value.
        return None, "hidden rowid: migrated keys are bit-reversed, no skip range needed"
    return None, f"unknown sequence kind {kind!r}"


def plan(mapping, live: dict[str, int | None], src_conn, schema: str,
         opt: ConvertOptions | None = None) -> list[SequencePlan]:
    out = []
    for e in mapping.sequences:
        name = e["target"]
        if name.lower() not in {n.lower() for n in live}:
            out.append(SequencePlan(name, e.get("kind", "?"), None, None, "missing on Spanner"))
            continue
        current = next(v for n, v in live.items() if n.lower() == name.lower())
        need, note = required_upper(e, src_conn, schema, opt)
        out.append(SequencePlan(name, e.get("kind", "?"), current, need, note))
    return out


def alter_statements(plans: list[SequencePlan]) -> list[str]:
    return [f"ALTER SEQUENCE {q(p.name)} SKIP RANGE 1 {p.required}" for p in plans if p.change]
