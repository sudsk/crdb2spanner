"""Spanner sink (native Python DoFn, works for PostgreSQL-dialect databases).

Input elements: ``(shard_key, Iterable[Op])`` from GroupIntoBatches.

Modes
  bulk    blind InsertOrUpdate (snapshot rows, no HLC)
  fast    in-batch dedupe by key (max HLC) + blind InsertOrUpdate/Delete
  strict  read-write txn: read shadow table HLCs for the batch keys, apply only newer ops,
          upsert the shadow rows. Correct across job restarts, replays and reordering.

Every batch is split so no commit exceeds ``max_mutations`` (Spanner caps a commit at 80,000
mutations, counting every column written and every secondary-index entry). Commits use
``max_commit_delay`` (throughput vs latency) and a per-commit timeout; aborted transactions
are retried by the client. A failing chunk is retried op by op so one bad row goes to the DLQ
instead of failing its neighbours.

Unique-index violations are usually transient in CDC: a row that takes over a unique value (a
primary-key change, or a delete then re-insert with the same email) arrives as a delete of the old
row and an insert of the new one, and the two can land in different shards. If the insert commits
first, Spanner rejects it until the delete commits. Such ops are not retried in place (a waiting
batch would hold up its shard, and two shards can each wait for the other): they go to the
``retry`` output, and ``ConstraintRetry`` (streaming: per-shard state + timers) or a retry after
all writes (batch) applies them again for up to ``constraint_retry_s`` before the DLQ.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from collections import defaultdict
from typing import Iterable

import apache_beam as beam
from apache_beam.coders import PickleCoder
from apache_beam.metrics import Metrics
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.transforms.userstate import BagStateSpec, ReadModifyWriteStateSpec, TimerSpec, on_timer
from apache_beam.utils.timestamp import Duration, Timestamp

from ...schema.mapping import MappingSpec
from ...schema.values import canonical, from_wire, wire
from .envelope import HLC, supersedes
from .ops import DLQ, Op, dlq_record

SHADOW_COLS = ["c2s_hlc_wall", "c2s_hlc_logical", "c2s_deleted"]
RETRY = "retry"  # ops rejected by a unique index / foreign key, to apply again later


def is_constraint_violation(e: BaseException) -> bool:
    """A unique-index or foreign-key violation: may clear once a related change commits."""
    try:
        from google.api_core import exceptions as gexc
    except ImportError:  # pragma: no cover
        return False
    if not isinstance(e, (gexc.AlreadyExists, gexc.FailedPrecondition)):
        return False
    msg = str(e).lower()
    return "unique" in msg or "foreign key" in msg


def dedupe(ops: Iterable[Op]) -> list[Op]:
    """Keep the newest op per key; bulk ops (hlc None) keep the last one seen."""
    best: dict[str, Op] = {}
    for op in ops:
        k = op.ident()
        cur = best.get(k)
        if cur is None or op.hlc is None or (cur.hlc is not None and supersedes(
                op.hlc, op.kind == "delete", cur.hlc, cur.kind == "delete")):
            best[k] = op
    return list(best.values())


def op_weight(op: Op, index_count: int, strict: bool) -> int:
    """Conservative estimate of the Spanner mutations one op costs."""
    if op.kind == "delete":
        w = 1 + index_count
    else:
        w = len(op.row or {}) * (1 + index_count)
    if strict and op.hlc is not None:
        w += len(op.key) + 3  # shadow-table row
    return max(w, 1)


def chunk_by_mutations(ops: list[Op], weights: dict[str, int], strict: bool, max_mutations: int) -> list[list[Op]]:
    """Greedy split of ops into chunks whose estimated mutation count stays under the limit."""
    chunks, cur, total = [], [], 0
    for op in ops:
        w = op_weight(op, weights.get(op.target_table, 0), strict)
        if cur and total + w > max_mutations:
            chunks.append(cur)
            cur, total = [], 0
        cur.append(op)
        total += w
    if cur:
        chunks.append(cur)
    return chunks


def _wire_row(values) -> list:
    return [wire(v) for v in values]


def _group_mutations(ops: list[Op]):
    upserts: dict[tuple[str, tuple[str, ...]], list[list]] = defaultdict(list)
    deletes: dict[str, list[list]] = defaultdict(list)
    for op in ops:
        if op.kind == "delete":
            deletes[op.target_table].append(_wire_row(op.key))
        else:
            cols = tuple(op.row.keys())
            upserts[(op.target_table, cols)].append(_wire_row(op.row[c] for c in cols))
    return upserts, deletes


class SpannerApply(beam.DoFn):
    def __init__(self, project: str, instance: str, database: str, mapping_json: str,
                 mode: str = "strict", emulator_host: str | None = None, *,
                 max_commit_delay_ms: int = 100, commit_timeout_s: int = 60,
                 max_mutations: int = 60000, transaction_tag: str = "crdb2spanner",
                 constraint_retry_s: float = 600, defer_constraint: bool = False):
        assert mode in ("bulk", "fast", "strict")
        assert 0 <= max_commit_delay_ms <= 500, "Spanner allows a max_commit_delay of 0-500 ms"
        self.project, self.instance_id, self.database_id = project, instance, database
        self.mapping_json, self.mode, self.emulator_host = mapping_json, mode, emulator_host
        self.max_commit_delay_ms, self.commit_timeout_s = max_commit_delay_ms, commit_timeout_s
        self.max_mutations, self.transaction_tag = max_mutations, transaction_tag
        self.constraint_retry_s = constraint_retry_s
        self.defer_constraint = defer_constraint  # True: emit to RETRY instead of waiting here
        self.constraint_waits = Metrics.counter("spanner", "ops_constraint_retried")
        self.constraint_cleared = Metrics.counter("spanner", "ops_constraint_cleared")
        self.stale_txn_flag = Metrics.counter("spanner", "stale_transaction_flag_cleared")
        self.applied = Metrics.counter("spanner", "ops_applied")
        self.skipped = Metrics.counter("spanner", "ops_skipped_stale")
        self.failed = Metrics.counter("spanner", "ops_failed")
        self.batches = Metrics.counter("spanner", "batches")
        self.commits = Metrics.counter("spanner", "commits")

    def setup(self):
        if self.emulator_host:
            os.environ["SPANNER_EMULATOR_HOST"] = self.emulator_host
        from google.cloud import spanner

        self._spanner = spanner
        self.client = spanner.Client(project=self.project)
        self.db = self.client.instance(self.instance_id).database(self.database_id)
        mapping = MappingSpec.from_dict(json.loads(self.mapping_json))
        self.shadow = {t.target: (t.shadow_table, t.target_pk) for t in mapping.tables}
        self.index_count = {t.target: t.index_count for t in mapping.tables}
        self._commit_kw = {"timeout_secs": self.commit_timeout_s}
        if self.max_commit_delay_ms and not self.emulator_host:  # emulator ignores/rejects it
            self._commit_kw["max_commit_delay"] = dt.timedelta(milliseconds=self.max_commit_delay_ms)

    def teardown(self):
        try:
            self.client.close()
        except Exception:  # noqa: BLE001
            pass

    # ------------------------------------------------------------------------------
    def process(self, element):
        _, ops = element
        ops = dedupe(ops)
        if not ops:
            return
        self.batches.inc()
        strict = self.mode == "strict"
        for chunk in chunk_by_mutations(ops, self.index_count, strict, self.max_mutations):
            yield from self._write_chunk(chunk)

    def _write_chunk(self, ops: list[Op]):
        try:
            self._write(ops)
            self.applied.inc(len(ops))
        except Exception:  # noqa: BLE001 - isolate the poison op(s)
            waiting: list[tuple[Op, Exception]] = []
            for op in ops:
                try:
                    self._write([op])
                    self.applied.inc()
                except Exception as e:  # noqa: BLE001
                    if self.constraint_retry_s > 0 and is_constraint_violation(e):
                        if self.defer_constraint:
                            self.constraint_waits.inc()
                            yield beam.pvalue.TaggedOutput(RETRY, op)
                        else:
                            waiting.append((op, e))
                    else:
                        yield self._dead_letter(op, e)
            if waiting:
                yield from self._retry_constraint_violations(waiting)

    def _retry_constraint_violations(self, waiting: list[tuple[Op, Exception]]):
        """Wait in place and retry (batch retry stage, after every other write has finished)."""
        self.constraint_waits.inc(len(waiting))
        deadline = time.monotonic() + self.constraint_retry_s
        delay = 1.0
        while waiting:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(delay, remaining))
            delay = min(delay * 2, 30.0)
            still: list[tuple[Op, Exception]] = []
            for op, _ in waiting:
                try:
                    self._write([op])  # strict mode re-reads the shadow row: a newer change still wins
                    self.applied.inc()
                    self.constraint_cleared.inc()
                except Exception as e:  # noqa: BLE001
                    if is_constraint_violation(e):
                        still.append((op, e))
                    else:
                        yield self._dead_letter(op, e)
            waiting = still
        for op, e in waiting:
            yield self._dead_letter(op, e)

    def _dead_letter(self, op: Op, e: Exception):
        self.failed.inc()
        return beam.pvalue.TaggedOutput(DLQ, dlq_record("spanner_write", {
            "table": op.target_table, "kind": op.kind, "key": list(op.key),
            "row": op.row, "hlc": str(op.hlc) if op.hlc else None}, e))

    def _write(self, ops: list[Op]) -> None:
        self.commits.inc()
        if self.mode == "strict" and any(o.hlc is not None for o in ops):
            # The client marks a thread as "in a transaction" before it checks out a session and
            # clears the mark only if the checkout succeeded, so one failed checkout makes every
            # later transaction on that thread fail with "nested transactions". We never nest.
            local = getattr(self.db, "_local", None)
            if local is not None and getattr(local, "transaction_running", False):
                local.transaction_running = False
                self.stale_txn_flag.inc()
            self.db.run_in_transaction(self._strict_txn, ops, transaction_tag=self.transaction_tag,
                                       **self._commit_kw)
            return
        upserts, deletes = _group_mutations(ops)
        with self.db.batch(**self._commit_kw) as b:
            for (table, cols), values in upserts.items():
                b.insert_or_update(table=table, columns=list(cols), values=values)
            for table, keys in deletes.items():
                b.delete(table=table, keyset=self._spanner.KeySet(keys=keys))

    def _strict_txn(self, txn, ops: list[Op]) -> None:
        by_table: dict[str, list[Op]] = defaultdict(list)
        for op in ops:
            by_table[op.target_table].append(op)

        winners: list[Op] = []
        shadow_rows: dict[str, list[list]] = defaultdict(list)
        for table, tops in by_table.items():
            shadow_table, pk_cols = self.shadow.get(table, (None, None))
            if not shadow_table:
                winners.extend(tops)
                continue
            seen: dict[str, tuple[HLC, bool]] = {}
            rs = txn.read(table=shadow_table, columns=pk_cols + SHADOW_COLS,
                          keyset=self._spanner.KeySet(keys=[_wire_row(o.key) for o in tops]))
            for row in rs:
                k = table + "|" + "|".join(canonical(from_wire(v)) for v in row[: len(pk_cols)])
                seen[k] = (HLC(int(row[-3]), int(row[-2])), bool(row[-1]))
            for op in tops:
                prev = seen.get(op.ident())
                if op.hlc is not None and prev is not None and not supersedes(
                        op.hlc, op.kind == "delete", prev[0], prev[1]):
                    self.skipped.inc()
                    continue
                winners.append(op)
                if op.hlc is not None:
                    shadow_rows[shadow_table].append(
                        _wire_row(op.key) + [op.hlc.wall, op.hlc.logical, op.kind == "delete"])

        upserts, deletes = _group_mutations(winners)
        for (table, cols), values in upserts.items():
            txn.insert_or_update(table=table, columns=list(cols), values=values)
        for table, keys in deletes.items():
            txn.delete(table=table, keyset=self._spanner.KeySet(keys=keys))
        for shadow_table, values in shadow_rows.items():
            pk_cols = next(pk for st, pk in self.shadow.values() if st == shadow_table)
            txn.insert_or_update(table=shadow_table, columns=pk_cols + SHADOW_COLS, values=values)


class ConstraintRetry(SpannerApply):
    """Streaming retry for ops rejected by a unique index / foreign key.

    Input: ``(shard_key, op)``. Ops wait in per-shard state and are re-applied on a processing-time
    timer with backoff (1 s, 2 s, 4 s ... 30 s) until they succeed or ``constraint_retry_s`` has
    passed since they first arrived here, then go to the DLQ. Nothing blocks: the main apply
    stage keeps committing, so the delete an insert is waiting for can land.
    """

    PENDING = BagStateSpec("pending", PickleCoder())
    DELAY = ReadModifyWriteStateSpec("delay", PickleCoder())  # current backoff; None = no timer set
    TIMER = TimerSpec("retry", TimeDomain.REAL_TIME)

    def process(self, element, pending=beam.DoFn.StateParam(PENDING),
                delay=beam.DoFn.StateParam(DELAY), timer=beam.DoFn.TimerParam(TIMER)):
        _, op = element
        pending.add((op, time.time()))
        if delay.read() is None:
            delay.write(1.0)
            timer.set(Timestamp.now() + Duration(seconds=1))

    @on_timer(TIMER)
    def retry(self, pending=beam.DoFn.StateParam(PENDING), delay=beam.DoFn.StateParam(DELAY),
              timer=beam.DoFn.TimerParam(TIMER)):
        items = list(pending.read())
        pending.clear()
        still = []
        for op, first in items:
            try:
                self._write([op])  # strict mode re-reads the shadow row: a newer change still wins
                self.applied.inc()
                self.constraint_cleared.inc()
            except Exception as e:  # noqa: BLE001
                if is_constraint_violation(e) and time.time() - first < self.constraint_retry_s:
                    still.append((op, first))
                else:
                    yield self._dead_letter(op, e)
        if still:
            for item in still:
                pending.add(item)
            d = min((delay.read() or 1.0) * 2, 30.0)
            delay.write(d)
            timer.set(Timestamp.now() + Duration(seconds=d))
        else:
            delay.clear()
